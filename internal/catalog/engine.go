package catalog

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"time"

	"github.com/kxj/gos3/internal/metrics"
)

// Config 是 Catalog 引擎的配置。
type Config struct {
	Dir               string        // 目录（本地，节点私有）
	Gen               uint64        // 初始 gen（无 manifest 时使用）
	Wal               WalConfig     // WAL 持久化策略（Dir 字段忽略，用 Config.Dir）
	Index             IndexConfig   // 建索引策略
	SnapDocs          int           // 累计 WAL 记录数达到则触发快照（<=0 不自动快照）
	ReconcileInterval time.Duration // 周期性从共享 sidecar 全量对账（<=0 使用默认间隔）

	// Engine 选择存储引擎实现（引擎级对照实验的切换开关）。
	// "" 或 "lsm" = LSM（跳表 memtable + 多层 SSTable + compaction + 布隆过滤器）；
	// "pg" / "postgres" = PostgreSQL（真实 B+ 树索引，外部服务）；
	// "btree" = 内置手写 B+ 树（保留给历史单测/对照）。
	Engine string
	// PGDSN 是 PostgreSQL 后端的连接串（Engine 为 pg 时必填）。
	// compose 环境使用共享 /var/run/postgresql 的 Unix socket，避免 TCP 网络开销。
	PGDSN string

	// NoBloom 关闭 SSTable 的布隆过滤器（仅用于**消融实验**）。
	NoBloom bool

	// Src 是底层 store（通常是 *catalog.Indexed 包装前的原始 store）。
	//
	// 增量对账用它：① 读变更日志定位「哪些对象变了」；
	// ② 回查单个对象的权威元数据。
	// 为 nil 时增量对账不可用，退化为扫描式对账。
	Src any

	// Logger 是引擎日志器；为 nil 时使用 slog.Default()。
	Logger *slog.Logger
}

// Status 是引擎/装饰器的运行状态摘要。
type Status struct {
	Docs       int    `json:"docs"`
	AppliedSeq uint64 `json:"appliedSeq"`
	// Seq 是已分配的最大事件号；Lag = Seq - AppliedSeq 表示尚未 apply 的事件数。
	Seq      uint64 `json:"seq"`
	Lag      uint64 `json:"lag"`
	Gen      uint64 `json:"gen"`
	Dropped  uint64 `json:"dropped"`
	Queued   int    `json:"queued"`
	Capacity int    `json:"capacity"`
	State    string `json:"state"`
	// 以下字段服务引擎级对照实验的空间与访问模式维度。
	DiskBytes   int64  `json:"diskBytes"`   // 索引目录（WAL + 快照 + 后端文件）总字节
	SnapBytes   int64  `json:"snapBytes"`   // 当前快照文件字节
	Snapshots   uint64 `json:"snapshots"`   // 快照轮转次数
	HeapBytes   uint64 `json:"heapBytes"`   // 采样到的堆内存（runtime.MemStats.HeapAlloc）
	Engine      string `json:"engine"`      // lsm / btree
	PendingWal  int    `json:"pendingWal"`  // 尚未 fsync 的 WAL 记录数
	SinceSnapUp int    `json:"sinceSnapUp"` // 距上次快照积累的 WAL 记录数

	// 引擎级对照实验维度（来自 kvStore 后端）。
	Levels       int    `json:"levels"`       // LSM 层数（B+ 树恒为 1）
	Files        int    `json:"files"`        // 后端文件数（SSTable / 页文件）
	Compactions  uint64 `json:"compactions"`  // 累计 compaction 次数
	Pages        uint64 `json:"pages"`        // B+ 树页数
	Checkpoints  uint64 `json:"checkpoints"`  // B+ 树 checkpoint 次数
	CacheHits    uint64 `json:"cacheHits"`    // B+ 树 buffer pool 命中
	CacheMisses  uint64 `json:"cacheMisses"`  // B+ 树 buffer pool 未命中
	BloomChecked uint64 `json:"bloomChecked"` // 布隆过滤器判定次数
	BloomSkipped uint64 `json:"bloomSkipped"` // 布隆过滤器跳过次数
}

// RebuildFunc 是全量重建的数据源：从 sidecar 元数据逐个 emit 事件。
type RebuildFunc func(emit func(Event) error) error

// Engine 是元数据存储引擎：后端（LSM / B+ 树）+ WAL + 快照 + manifest 的编排。
//
// 写路径为同步（seq 分配 + WAL 追加 + 索引 apply）；非阻塞投递由上层装饰器负责。
type Engine struct {
	dir     string
	cfg     Config
	wal     *Wal
	ix      *memoryIndex
	store   kvStore // 物理后端：LSM 或 B+ 树
	gen     uint64
	seq     uint64 // 下一个要分配的 seq（= 已 apply 的最大 seq）
	rebuild RebuildFunc
	// src 是底层 store（增量对账时用它回查权威元数据）。
	src any
	// reconState 是增量对账状态（游标 + 上次全量校验时间）。
	reconState reconcileState
	// files 是后端最近一次 Flush 产出的文件清单（写进 MANIFEST 用于恢复）。
	files   []string
	walDocs int    // 自上次快照以来的 WAL 记录数
	engine  string // lsm | btree，仅用于状态展示与指标 tag 一致性
	snaps   uint64 // 快照轮转次数（只增计数）

	// mu 保护 ix/gen/wal：apply 持写锁，查询/Status 拿读锁。
	// Append 不再拿这把锁，避免索引侧的长耗时操作（快照/compaction/flush）
	// 阻塞 PUT 写路径；seq 与 WAL 追加由 seqMu/writeGate 串行化。
	mu sync.RWMutex
	// seqMu 保护 seq 的分配与 WAL 追加顺序（Append 与 drainApply/AppendSync）。
	seqMu sync.Mutex
	// writeGate 是写路径闸门（二值信号量）：Append 持它完成「分配 seq →
	// 写 WAL 缓冲 → 入队」，但不覆盖之后的 fsync 等待，否则并发写无法组提交。
	// fullRebuild/Close 持它来原子地关闭写路径。
	writeGate sync.Mutex
	// appendWG 统计已写完 WAL 缓冲、正在等 fsync 的写请求。
	// fullRebuild/Close 在替换或关闭 WAL 前必须等它归零。
	appendWG sync.WaitGroup
	// log 是引擎日志器（对账降级、索引异常等关键事件必须留痕）。
	log *slog.Logger
	// syncLoop 负责把「没有写请求在等、因而没有 leader 去 fsync」的尾部记录
	// 按 SyncTimeout 主动 fsync（主要覆盖扫描对账的 wal.Append 路径），
	// 避免它们无限期留在缓冲区里。
	stopSync  chan struct{}
	syncDone  chan struct{}
	syncEvery time.Duration

	// compaction 调度与执行分离：写路径/flush 只在阈值触发时向 compactCh
	// 投递非阻塞信号；compactLoop 在后台拿锁执行 compactOnce。
	compactCh   chan struct{}
	stopCompact chan struct{}
	compactDone chan struct{}

	// 索引状态与 WAL 顺序一致（恢复重放才能得到相同结果）。
	applyQ    chan Event
	applyStop chan struct{}
	applyDone chan struct{}
	// applyErr 记录最近一次 apply 失败（异步路径无法把错误返回给 PUT）。
	applyErr error
	// appliedSeq 是已 apply 的最大 seq（applier 线程独占写，Status 读时加锁）。
	appliedSeq uint64
}

func NewEngine(cfg Config, rebuild RebuildFunc) (*Engine, error) {
	if cfg.Dir == "" {
		return nil, errors.New("catalog: dir required")
	}
	if err := os.MkdirAll(cfg.Dir, 0o755); err != nil {
		return nil, err
	}
	engine := cfg.Engine
	if engine == "" {
		engine = "lsm"
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	e := &Engine{
		dir:       cfg.Dir,
		cfg:       cfg,
		gen:       cfg.Gen,
		rebuild:   rebuild,
		src:       cfg.Src,
		engine:    engine,
		log:       logger,
		syncEvery: cfg.Wal.withDefaults().SyncTimeout,
		stopSync:  make(chan struct{}),
		syncDone:  make(chan struct{}),
		applyQ:    make(chan Event, applyQueueSize),
		applyStop: make(chan struct{}),
		applyDone: make(chan struct{}),

		compactCh:   make(chan struct{}, 1),
		stopCompact: make(chan struct{}),
		compactDone: make(chan struct{}),
	}
	if err := e.recover(); err != nil {
		return nil, err
	}
	// 声明 changelog 消费游标：段数上限裁剪只能删除已消费的段，
	// 否则高写入速率下会删掉未对账记录，导致游标 gap 反复触发全量扫描。
	e.protectChangeLog(e.reconState.ChangeSeq)
	go e.syncLoop()
	go e.applyLoop()
	go e.compactLoop()
	return e, nil
}

const applyQueueSize = 64 * 1024

// applyLoop 是 applier 线程：串行消费事件，按 seq 顺序更新内存索引。
// 单线程保证 apply 顺序 = WAL 顺序，这是恢复重放能复现同一索引状态的前提。
func (e *Engine) applyLoop() {
	defer close(e.applyDone)
	for {
		select {
		case ev := <-e.applyQ:
			e.applyEvents(e.collectApplyBatch(ev))
		case <-e.applyStop:
			// 停机时把队列排空，保证 Close 之后索引状态是完整的。
			for {
				select {
				case ev := <-e.applyQ:
					e.applyEvents(e.collectApplyBatch(ev))
				default:
					return
				}
			}
		}
	}
}

const applyBatchMax = 256

// applyBatchLinger 是事务型后端在攒批时的短 linger 窗口：从收到第一条事件起
// 最多再等这么久，尽量把随后到达的事件并进同一批，摊薄事务 commit/fsync 成本。
// 窗口很短，避免明显增加 apply 延迟；调大能提高批量但会拉长单批等待。
const applyBatchLinger = 2 * time.Millisecond

// collectApplyBatch 把队列里的事件攒成一批；只有事务型后端才攒批，
// 进程内后端保持逐条 apply 的原有行为。
//
// 事务型后端先非阻塞排空队列已有事件，队列暂时为空时在 applyBatchLinger
// 窗口内等待下一条事件到达；攒满 applyBatchMax 或窗口到期即返回。
func (e *Engine) collectApplyBatch(first Event) []Event {
	evs := make([]Event, 1, applyBatchMax)
	evs[0] = first
	if _, ok := e.store.(batchStore); !ok {
		return evs
	}
	linger := time.NewTimer(applyBatchLinger)
	defer linger.Stop()
	for len(evs) < applyBatchMax {
		// 先尽量不等待地把队列里已有事件并入当前批。
		select {
		case ev := <-e.applyQ:
			evs = append(evs, ev)
			continue
		default:
		}
		// 队列暂空：在剩余 linger 窗口里等下一批事件，窗口到期即提交本批。
		select {
		case ev := <-e.applyQ:
			evs = append(evs, ev)
		case <-linger.C:
			return evs
		case <-e.applyStop:
			return evs
		}
	}
	return evs
}

// applyEvents 在写锁内按顺序应用一批事件；事务型后端共用一个事务提交。
func (e *Engine) applyEvents(evs []Event) {
	if len(evs) == 0 {
		return
	}
	batchStart := time.Now()
	e.mu.Lock()
	defer e.mu.Unlock()
	b, _ := e.store.(batchStore)
	started := false
	commit := func() {
		if started {
			if err := b.CommitBatch(); err != nil && e.applyErr == nil {
				e.applyErr = err
			}
			started = false
		}
	}
	defer func() {
		commit()
		// apply_batch 覆盖「整批 apply + 事务提交」：PG 的 CommitBatch（含 WAL fsync）
		// 之前不计入任何 apply/upsert 指标；配合 events 计数可算每事件的真实写成本。
		tags := map[string]string{"op": "apply_batch"}
		metrics.Observe("gos3_catalog", tags, time.Since(batchStart))
		metrics.Add("gos3_catalog", tags, "events", uint64(len(evs)))
	}()
	for _, ev := range evs {
		needSnap := e.cfg.SnapDocs > 0 && e.walDocs+1 >= e.cfg.SnapDocs
		if needSnap {
			commit()
		}
		if b != nil && !started && !needSnap {
			if err := b.BeginBatch(); err == nil {
				started = true
			} else if e.applyErr == nil {
				e.applyErr = err
			}
		}
		e.applyEventLocked(ev)
	}
}

// applyEvent 把一条事件应用到内存索引。applier 线程独占调用。
func (e *Engine) applyEvent(ev Event) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.applyEventLocked(ev)
}

func (e *Engine) applyEventLocked(ev Event) {
	applyStart := time.Now()
	e.ix.apply(ev)
	e.appliedSeq = e.ix.appliedSeq
	if ss, ok := e.store.(appliedSeqStore); ok {
		ss.SetAppliedSeq(e.appliedSeq)
	}
	metrics.Observe("gos3_catalog", map[string]string{"op": "apply"}, time.Since(applyStart))
	e.walDocs++
	if e.cfg.SnapDocs > 0 && e.walDocs >= e.cfg.SnapDocs {
		// 快照在 applier 线程内触发：此时索引状态与 WAL 顺序一致，
		// 截断 WAL 才安全。
		if err := e.snapshotLocked(); err != nil && e.applyErr == nil {
			e.applyErr = err
		}
	}
}

// syncLoop 周期性把 WAL 缓冲刷到磁盘。Append 只在写请求发生时检查超时，
// 若写入流突然停止，尾部记录会一直留在 bufio 缓冲里；这里补上定时兜底。
func (e *Engine) syncLoop() {
	defer close(e.syncDone)
	t := time.NewTicker(e.syncEvery)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			e.mu.Lock()
			if e.wal != nil {
				_ = e.wal.SyncIfPending()
			}
			e.mu.Unlock()
		case <-e.stopSync:
			return
		}
	}
}

// compactCheckInterval 是后台主动检查 compaction 的兜底周期。
// 主路径由写路径/flush 的事件信号驱动，定时器只用于兜底（例如恢复后
// 已存在超阈值的层、或信号被合并后仍有残留工作）。
const compactCheckInterval = 30 * time.Second

// compactLoop 是 compaction 的后台执行器：只负责消费调度信号/定时检查，
// 真正合并前通过 e.mu 与读写路径串行化。
func (e *Engine) compactLoop() {
	defer close(e.compactDone)
	t := time.NewTicker(compactCheckInterval)
	defer t.Stop()
	for {
		select {
		case <-e.compactCh:
			e.runCompaction()
		case <-t.C:
			e.runCompaction()
		case <-e.stopCompact:
			return
		}
	}
}

// wireCompaction 把异步执行器的唤醒回调注入后端。
// 回调只做非阻塞信号投递，可以在持有 e.mu 的写路径中安全调用。
func (e *Engine) wireCompaction(st kvStore) {
	cb, ok := st.(compactionBackend)
	if !ok {
		return
	}
	cb.setCompactNotify(func() {
		select {
		case e.compactCh <- struct{}{}:
		default:
		}
	})
}

// runCompaction 在写锁内执行后端合并，并刷新 MANIFEST 中的文件清单。
func (e *Engine) runCompaction() {
	e.mu.Lock()
	defer e.mu.Unlock()
	cb, ok := e.store.(compactionBackend)
	if !ok || !cb.needsCompaction() {
		return
	}
	compacted := false
	for cb.needsCompaction() {
		did, err := cb.compactOnce()
		if err != nil {
			e.log.Warn("catalog: compaction failed", "err", err)
			return
		}
		if !did {
			break
		}
		compacted = true
	}
	if !compacted {
		return
	}
	e.files = cb.files()
	if err := e.writeManifestLocked(); err != nil {
		e.log.Warn("catalog: write manifest after compaction", "err", err)
	}
}

// recover 启动恢复：manifest -> 后端持久化结构 -> WAL 尾巴重放。任何不一致走全量重建。
func (e *Engine) recover() error {
	m, err := readManifest(e.dir)
	if err != nil {
		return e.fullRebuild()
	}
	if m == nil {
		// 无 manifest：全新启动。有 rebuild 源则从 sidecar 重建，
		// 覆盖「索引丢失但数据还在」的场景（空 store 重建出 0 条，无副作用）。
		if e.rebuild != nil {
			return e.fullRebuild()
		}
		wal, err := NewWal(e.dir, e.gen, e.cfg.Wal)
		if err != nil {
			return err
		}
		e.wal = wal
		if err := e.initStore(); err != nil {
			return err
		}
		if err := e.replayWAL(0); err != nil {
			return e.fullRebuild()
		}
		e.seq = e.ix.appliedSeq
		return nil
	}

	// 有 manifest：正常恢复（后端持久化结构 + WAL 尾巴）
	e.gen = m.Gen
	if m.Reconcile != nil {
		e.reconState = *m.Reconcile
	}
	wal, err := NewWal(e.dir, e.gen, e.cfg.Wal)
	if err != nil {
		return err
	}
	e.wal = wal

	// 后端类型与 manifest 记录不一致 → 目录被另一种引擎写过，全量重建。
	if m.Engine != "" && m.Engine != e.engine {
		return e.fullRebuild()
	}

	if err := e.initStoreGen(m.Gen); err != nil {
		return e.fullRebuild()
	}

	e.files = m.Files

	appliedSeq := uint64(0)
	snapPath := ""
	if m.SnapshotFile != "" {
		snapPath = filepath.Join(e.dir, m.SnapshotFile)
		if _, seq, err := snapFooterOf(snapPath); err == nil {
			appliedSeq = seq
		}
	}
	// 事务型后端（PostgreSQL）每次 apply 都直接落库，后端自身记录的
	// applied_seq 以及 MANIFEST 的 AppliedSeq 均可信；取最大值跳过已落库的
	// WAL，避免启动时把全部历史记录重新写一遍。
	if ss, ok := e.store.(appliedSeqStore); ok {
		if seq, err := ss.LoadAppliedSeq(); err == nil && seq > appliedSeq {
			appliedSeq = seq
		}
		// MANIFEST 的 AppliedSeq 只有在后端确实已有数据时才可信；
		// 若 PG 数据目录被清空而本地 .catalog 尚在，必须从 WAL 重建。
		if m.AppliedSeq > appliedSeq {
			if has, err := ss.HasData(); err == nil && has {
				appliedSeq = m.AppliedSeq
			}
		}
	}

	//是否存在文件破坏性修改
	needSnapshot := m.SnapshotDocs > 0 && len(m.Files) == 0
	if !needSnapshot {
		if err := e.store.Recover(m.Files); err != nil {
			needSnapshot = true
		}
	}
	if needSnapshot {
		if snapPath == "" {
			return e.fullRebuild()
		}
		// 先把后端恢复到干净状态（丢掉已加载的层/页），再灌快照，
		// 否则索引会同时看到坏文件里的残留与快照物化出来的内容。
		if err := e.store.Reset(e.gen); err != nil {
			return e.fullRebuild()
		}
		// 用快照修复
		if _, _, err := readSnapshotInto(snapPath, e.ix); err != nil {
			return e.fullRebuild()
		}
	}
	e.ix.appliedSeq = appliedSeq
	if err := e.replayWAL(appliedSeq); err != nil {
		return e.fullRebuild()
	}
	e.seq = e.ix.appliedSeq

	if err := pruneSnapshots(e.dir, m.SnapshotFile); err != nil {
		e.log.Warn("catalog: prune orphan snapshots", "err", err)
	}
	return nil
}

// initStore 创建后端并把逻辑索引层挂上去。
// 注意：这里**不**调用 Recover —— 后端恢复需要 MANIFEST 里的文件清单，
// 由 recover() 在读到 manifest 后统一调用。
func (e *Engine) initStore() error {
	return e.initStoreGen(e.cfg.Gen)
}

// initStoreGen 以指定代创建后端（恢复时用 MANIFEST 的 gen）。
//
// 后端必须用 manifest 里的代创建：后端写出的文件名带 gen，
// 用配置里的旧代会写出与上一代同名的文件。
func (e *Engine) initStoreGen(gen uint64) error {
	cfg := e.cfg
	cfg.Gen = gen
	st, err := newStore(cfg)
	if err != nil {
		return err
	}
	e.store = st
	e.ix = newMemoryIndex(st, e.cfg.Index)
	e.wireCompaction(st)
	return nil
}

// replayWAL 以 appliedSeq 为起点重放 WAL，检测断号；seq <= appliedSeq 的记录跳过。
//
// 事务型后端（PostgreSQL）按批提交，避免每条 WAL 记录触发一次 fsync——
// 否则数万条记录的启动重放会耗时数分钟。
func (e *Engine) replayWAL(appliedSeq uint64) error {
	expected := appliedSeq + 1
	bs, _ := e.store.(batchStore)
	batchStarted := false
	var replayed int
	flushBatch := func() error {
		if bs != nil && batchStarted {
			batchStarted = false
			return bs.CommitBatch()
		}
		return nil
	}
	err := e.wal.Replay(func(seq uint64, op Op, doc *Doc) error {
		doc.Seq = seq
		if seq <= appliedSeq {
			return nil // 快照已包含（截断前残留的旧段）
		}
		if seq != expected {
			return fmt.Errorf("catalog: wal gap at seq %d, want %d", seq, expected)
		}
		expected++
		if bs != nil && !batchStarted {
			if err := bs.BeginBatch(); err != nil {
				return err
			}
			batchStarted = true
		}
		e.ix.apply(Event{Op: op, Doc: *doc})
		if ss, ok := e.store.(appliedSeqStore); ok {
			ss.SetAppliedSeq(e.ix.appliedSeq)
		}
		replayed++
		if bs != nil && replayed%512 == 0 {
			return flushBatch()
		}
		return nil
	})
	if err != nil {
		return err
	}
	if err := flushBatch(); err != nil {
		return err
	}
	// 重放的是「上次快照之后」的 WAL 记录；计入 walDocs 才能让后续
	// 自动快照及时把快照推进到最新 seq 并回收旧段，而不是继续停留在旧快照。
	e.walDocs = replayed
	return nil
}

// fullRebuild 以 sidecar 为唯一真相全量重建：新 gen 快照 + 清旧段 + 换新 WAL。
// 本方法**自行加锁**：它会整体替换索引后端、WAL 与 gen，
// 期间必须与写路径（Append）互斥。调用方不要预先持锁。
func (e *Engine) fullRebuild() error {
	if e.rebuild == nil {
		return errors.New("catalog: full rebuild required but no rebuild source")
	}
	// 关闭入队，
	e.writeGate.Lock()
	defer e.writeGate.Unlock()

	// 等已进入 WaitDurable 的写请求完成：它们还挂在旧 WAL 上等 fsync，
	// 提前替换/关闭旧 WAL 会让它们拿到 errWalClosed。
	e.appendWG.Wait()

	// 重建前排空 apply 队列：否则队列里残留的事件会在重建完成后
	e.drainApply()
	e.mu.Lock()
	defer e.mu.Unlock()

	newGen := e.gen + 1

	// 重建在**全新后端**上进行，避免旧后端的残留结构污染。
	st, err := newStore(e.cfg)
	if err != nil {
		return err
	}
	e.wireCompaction(st)

	if err := st.Reset(newGen); err != nil {
		return err
	}
	ix := newMemoryIndex(st, e.cfg.Index)
	bs, _ := st.(batchStore)
	batchStarted := false
	flushBatch := func() error {
		if bs != nil && batchStarted {
			batchStarted = false
			return bs.CommitBatch()
		}
		return nil
	}
	var maxSeq uint64
	rebuildErr := e.rebuild(func(ev Event) error {
		maxSeq++
		d := ev.Doc
		d.Seq = maxSeq
		if bs != nil && !batchStarted {
			if err := bs.BeginBatch(); err != nil {
				return err
			}
			batchStarted = true
		}
		ix.load(&d)
		if bs != nil && maxSeq%512 == 0 {
			if err := flushBatch(); err != nil {
				return err
			}
		}
		return nil
	})
	if err := flushBatch(); err != nil {
		return err
	}
	if rebuildErr != nil {
		return rebuildErr
	}
	ix.appliedSeq = maxSeq
	if ss, ok := st.(appliedSeqStore); ok {
		ss.SetAppliedSeq(maxSeq)
		if bs != nil {
			if err := bs.BeginBatch(); err != nil {
				return err
			}
			if err := bs.CommitBatch(); err != nil {
				return err
			}
		}
	}

	if e.wal != nil {
		if err := e.wal.Close(); err != nil {
			return err
		}
	}
	if err := removeSegmentFiles(e.dir, e.gen); err != nil {
		return err
	}

	// 重建的数据必须落到后端的持久化结构里。
	files, err := st.Flush()
	if err != nil {
		return err
	}
	e.files = files
	// 重建后校准增量对账游标：对齐到变更日志当前末尾。
	//
	// 重建时 sidecar 已经是全部真相，游标之前的变更都已被覆盖；
	// 若游标还停在 0，下一轮增量对账会把全部历史变更重放一遍
	// （O(历史变更数) 而不是 O(增量变更数)），白做功。
	reconState := e.reconState
	reconState.ChangeSeq = e.changeLogSeq()
	if _, _, err := writeSnapshotAtomic(e.dir, newGen, ix); err != nil {
		return err
	}
	if err := writeManifest(e.dir, &manifest{
		Gen:            newGen,
		AppliedSeq:     maxSeq,
		SnapshotFile:   fmt.Sprintf("snap-%d.sst", newGen),
		SnapshotDocs:   ix.Len(),
		SnapshotMaxSeq: maxSeq,
		Engine:         e.engine,
		Files:          files,
		Reconcile:      &reconState,
	}); err != nil {
		return err
	}
	// 全量重建以 sidecar 为真相，游标已校准到日志末尾：回收已消费的变更日志段。
	e.protectChangeLog(reconState.ChangeSeq)
	e.truncateChangeLog(reconState.ChangeSeq)
	// MANIFEST 已切到新代：旧快照不再被任何路径引用，可以回收。
	// 必须在新 MANIFEST 原子切换之后删，否则崩溃窗口里旧 MANIFEST 会指向已删文件。
	if err := pruneSnapshots(e.dir, fmt.Sprintf("snap-%d.sst", newGen)); err != nil {
		e.log.Warn("catalog: prune old snapshots", "gen", newGen, "err", err)
	}

	wal, err := NewWal(e.dir, newGen, e.cfg.Wal)
	if err != nil {
		return err
	}
	if e.store != nil {
		_ = e.store.Close()
	}
	// 旧代 sst 在旧 store 关闭（句柄释放）之后才能删干净：
	// 文件被占用时 os.Remove 会失败（Windows 上必然失败），残留会污染下一代。
	if p, ok := st.(genPurger); ok {
		p.purgeOldFiles()
	}
	e.wal = wal
	e.store = st
	e.ix = ix
	e.gen = newGen
	e.seqMu.Lock()
	e.seq = maxSeq
	e.seqMu.Unlock()
	e.walDocs = 0
	e.reconState = reconState
	return nil
}

// changeLogSeq 返回变更日志当前的末尾序号（无变更日志时返回 0）。
// 用于校准增量对账游标：重建后 sidecar 已是全部真相，
// 游标应直接对齐到日志末尾，避免重放历史变更。
func (e *Engine) changeLogSeq() uint64 {
	src, ok := e.src.(ReconcileSource)
	if !ok {
		return 0
	}
	cl := src.Changes()
	if cl == nil {
		return 0
	}
	return cl.Seq()
}

// protectChangeLog 告知变更日志当前已消费到的游标，防止自动裁剪删除未消费段。
func (e *Engine) protectChangeLog(seq uint64) {
	src, ok := e.src.(ReconcileSource)
	if !ok {
		return
	}
	cl := src.Changes()
	if cl == nil {
		return
	}
	cl.RetainFrom(seq)
}

// truncateChangeLog 回收 Catalog 已消费的变更日志段（派生数据，失败只告警）。
func (e *Engine) truncateChangeLog(seq uint64) {
	if seq == 0 {
		return
	}
	src, ok := e.src.(ReconcileSource)
	if !ok {
		return
	}
	cl := src.Changes()
	if cl == nil {
		return
	}
	if err := cl.TruncateBefore(seq); err != nil {
		e.log.Warn("catalog: truncate changelog", "seq", seq, "err", err)
	}
}

func (e *Engine) Append(ev Event) error {
	// 写路径闸门：覆盖「分配 seq → 写 WAL 缓冲 → 入队」整段，
	// 使 fullRebuild 能原子地关闭写路径（见 writeGate 注释）。
	// fsync 等待放在闸门之外，让并发写请求能在 WAL 层合并成一次 fsync。
	e.writeGate.Lock()

	e.seqMu.Lock()
	e.seq++
	ev.Doc.Seq = e.seq
	seq := e.seq
	// 只写 WAL 缓冲，不在这里等 fsync；持久化屏障在锁外由 WaitDurable 完成。
	if err := e.wal.Append(seq, ev); err != nil {
		e.seqMu.Unlock()
		e.writeGate.Unlock()
		return err
	}
	wal := e.wal
	e.appendWG.Add(1)
	e.seqMu.Unlock()

	// 入队必须仍在闸门内：保证 apply 顺序 = seq 顺序。
	// 不能放进 e.mu 里 —— applyQ 满时 applier 还要拿 e.mu，会互相等待。
	e.applyQ <- ev
	e.writeGate.Unlock()

	// 持久化屏障：并发调用在这里排队，由 WaitDurable 的 leader/follower
	// 共享同一次 fsync。返回时本条记录已落盘。
	err := wal.WaitDurable(seq)
	e.appendWG.Done()
	return err
}

// AppendSync 仅供测试
func (e *Engine) AppendSync(ev Event) error {
	if err := e.Append(ev); err != nil {
		return err
	}
	e.seqMu.Lock()
	seq := e.seq
	e.seqMu.Unlock()
	e.WaitApplied(seq)
	return nil
}

// WaitApplied 阻塞直到索引已 apply 到 seq 为止。
func (e *Engine) WaitApplied(seq uint64) {
	for {
		e.mu.RLock()
		cur := e.ix.appliedSeq
		e.mu.RUnlock()
		if cur >= seq {
			return
		}
		time.Sleep(time.Millisecond)
	}
}

// Snapshot 仅测试使用
func (e *Engine) Snapshot() error {
	// 先排空 apply 队列，让索引追上 WAL。
	e.drainApply()
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.snapshotLocked()
}

// writeManifestLocked 把当前引擎状态写进 MANIFEST（含增量对账游标）。
// 调用方必须持有 e.mu。
func (e *Engine) writeManifestLocked() error {
	return writeManifest(e.dir, &manifest{
		Gen:            e.gen,
		AppliedSeq:     e.ix.appliedSeq,
		SnapshotFile:   fmt.Sprintf("snap-%d.sst", e.gen),
		SnapshotDocs:   e.ix.Len(),
		SnapshotMaxSeq: e.ix.appliedSeq,
		Engine:         e.engine,
		Files:          e.files,
		Reconcile:      &e.reconState,
	})
}

func (e *Engine) snapshotLocked() error {
	// 先封口当前段，让所有已写记录进入 sealed，才能被截断回收
	if err := e.wal.seal(); err != nil {
		return err
	}
	// 后端刷盘：LSM 刷 memtable 成 SSTable；B+ 树刷脏页 + checkpoint。
	files, err := e.store.Flush()
	if err != nil {
		return err
	}
	e.files = files
	docs, maxSeq, err := writeSnapshotAtomic(e.dir, e.gen, e.ix)
	if err != nil {
		return err
	}
	// 回收快照点之前的 WAL 段。
	//
	// 按**内容**（段的 lastSeq）判定而不是段号：异步 apply 下，
	// 可能存在「已落 WAL、还没 apply 进索引」的记录，
	// 按段号回收会误删它们（记录既没进快照、也不在 WAL 里了）。
	// 调用 Snapshot 前已 drain，索引已追上 WAL，
	// 此时 lastSeq <= 快照 maxSeq 的段必然已被快照完整覆盖。
	if err := e.wal.TruncateThrough(maxSeq); err != nil {
		return err
	}
	if err := writeManifest(e.dir, &manifest{
		Gen:            e.gen,
		AppliedSeq:     e.ix.appliedSeq,
		SnapshotFile:   fmt.Sprintf("snap-%d.sst", e.gen),
		SnapshotDocs:   docs,
		SnapshotMaxSeq: maxSeq,
		Engine:         e.engine,
		Files:          files,
	}); err != nil {
		return err
	}
	e.walDocs = 0
	e.snaps++
	return nil
}

// Close 停止定时 fsync，排空 apply 队列，封口 WAL，关闭后端。
func (e *Engine) Close() error {
	// 先关写路径闸门并等在途 fsync，避免还有人用 WAL 时把它关掉。
	e.writeGate.Lock()
	defer e.writeGate.Unlock()
	e.appendWG.Wait()

	close(e.stopSync)
	<-e.syncDone
	// 停 applier：它会把队列里剩余的事件排空后再退出，
	// 保证关闭时索引状态是完整的（且 WAL 与索引一致）。
	close(e.applyStop)
	<-e.applyDone
	// 停后台 compaction：等它释放锁并退出后再关闭后端，
	// 避免后台线程在 store.Close 之后还操作 SSTable。
	close(e.stopCompact)
	<-e.compactDone
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.store != nil {
		if err := e.store.Close(); err != nil {
			return err
		}
	}
	return e.wal.Close()
}

// Rebuild 接口重载
func (e *Engine) Rebuild() error {
	// fullRebuild 内部自行关闸门 + 加锁（它替换整个索引后端）。
	return e.fullRebuild()
}

// drainApply 阻塞直到 apply 队列被处理完，且已 apply 的 seq 追平已分配的 seq。
//
// 用于「重建 / 全量对账」这类需要索引与 WAL 严格对齐的操作之前。
//
// 启动恢复路径（recover）里索引尚未建立，ix 为 nil —— 此时没有任何
// 待 apply 的事件，直接返回。
func (e *Engine) drainApply() {
	for {
		e.seqMu.Lock()
		allocated := e.seq
		e.seqMu.Unlock()
		e.mu.RLock()
		applied := uint64(0)
		if e.ix != nil {
			applied = e.ix.appliedSeq
		}
		e.mu.RUnlock()
		if len(e.applyQ) == 0 && applied >= allocated {
			return
		}
		time.Sleep(time.Millisecond)
	}
}

// ApplyStatus 是轻量级的 apply 队列状态（不计算 Docs/Len，避免 PG 上触发 count(*)）。
type ApplyStatus struct {
	AppliedSeq uint64 `json:"appliedSeq"`
	Seq        uint64 `json:"seq"`
	Lag        uint64 `json:"lag"`
	Queued     int    `json:"queued"`
	Capacity   int    `json:"capacity"`
}

// ApplyStatus 返回当前已 apply 进度与队列积压（不依赖后端 Len）。
func (e *Engine) ApplyStatus() ApplyStatus {
	e.seqMu.Lock()
	allocated := e.seq
	e.seqMu.Unlock()
	e.mu.RLock()
	applied := uint64(0)
	if e.ix != nil {
		applied = e.ix.appliedSeq
	}
	e.mu.RUnlock()
	lag := uint64(0)
	if allocated > applied {
		lag = allocated - applied
	}
	return ApplyStatus{
		AppliedSeq: applied,
		Seq:        allocated,
		Lag:        lag,
		Queued:     len(e.applyQ),
		Capacity:   cap(e.applyQ),
	}
}

// View 返回内存索引。仅供同包测试/诊断使用：返回后引擎仍可能并发写，
// 调用方不能在无锁状态下访问；线上查询请走 Search/Stats。
func (e *Engine) View() *memoryIndex { return e.ix }

// Status 返回运行状态摘要（含写放大 / 空间占用字段，供对照实验采集）。
func (e *Engine) Status() Status {
	e.mu.RLock()
	defer e.mu.RUnlock()
	diskBytes, snapBytes := indexDirUsage(e.dir, e.gen)
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	pending := 0
	if e.wal != nil {
		pending = e.wal.Pending()
	}
	e.seqMu.Lock()
	allocated := e.seq
	e.seqMu.Unlock()
	lag := uint64(0)
	if allocated > e.ix.appliedSeq {
		lag = allocated - e.ix.appliedSeq
	}
	st := Status{
		Docs:        e.ix.Len(),
		AppliedSeq:  e.ix.appliedSeq,
		Seq:         allocated,
		Lag:         lag,
		Gen:         e.gen,
		Queued:      len(e.applyQ),
		Capacity:    cap(e.applyQ),
		State:       "ready",
		DiskBytes:   diskBytes,
		SnapBytes:   snapBytes,
		Snapshots:   e.snaps,
		HeapBytes:   mem.HeapAlloc,
		Engine:      e.engine,
		PendingWal:  pending,
		SinceSnapUp: e.walDocs,
	}
	if e.store != nil {
		bs := e.store.Stats()
		st.Levels = bs.Levels
		st.Files = bs.Files
		st.Compactions = bs.Compactions
		st.Pages = bs.Pages
		st.Checkpoints = bs.Checkpoints
		st.CacheHits = bs.CacheHits
		st.CacheMisses = bs.CacheMisses
		st.BloomChecked = bs.BloomChecked
		st.BloomSkipped = bs.BloomSkipped
	}
	return st
}

// indexDirUsage 统计索引目录（WAL 段 + 快照 + MANIFEST + 后端文件）的总字节与当前快照字节。
func indexDirUsage(dir string, gen uint64) (total, snapBytes int64) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0, 0
	}
	snapName := fmt.Sprintf("snap-%d.sst", gen)
	for _, ent := range entries {
		if ent.IsDir() {
			continue
		}
		info, err := ent.Info()
		if err != nil {
			continue
		}
		total += info.Size()
		if ent.Name() == snapName {
			snapBytes = info.Size()
		}
	}
	return total, snapBytes
}

// dirSize 统计目录下所有文件的总字节。
func dirSize(dir string) int64 {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0
	}
	var total int64
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		if info, err := e.Info(); err == nil {
			total += info.Size()
		}
	}
	return total
}

// Search 在只读锁内执行一次元数据查询。
func (e *Engine) Search(f Filter) (SearchResult, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	start := time.Now()
	res, err := e.ix.search(f, e.gen)
	tags := map[string]string{"op": "search", "scan_mode": res.Scan}
	metrics.Observe("gos3_catalog", tags, time.Since(start))
	metrics.Add("gos3_catalog", tags, "scanned", uint64(res.Scanned))
	metrics.Add("gos3_catalog", tags, "returned", uint64(len(res.Docs)))
	return res, err
}

// Stats 在只读锁内执行一次聚合查询。
func (e *Engine) Stats(opts StatsOptions) (StatsResult, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.ix.stats(opts, e.gen)
}

// removeSegmentFiles 删除指定 gen 的全部 WAL 段文件。
func removeSegmentFiles(dir string, gen uint64) error {
	nums, err := listSegmentNums(dir, gen)
	if err != nil {
		return err
	}
	for _, num := range nums {
		p := filepath.Join(dir, fmt.Sprintf("wal-%d-%06d.wal", gen, num))
		if err := os.Remove(p); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	return nil
}
