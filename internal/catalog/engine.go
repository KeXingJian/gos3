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
	// "btree" = B+ 树（页式磁盘树 + buffer pool + checkpoint）。
	Engine string

	// NoBloom 关闭 SSTable 的布隆过滤器（仅用于**消融实验**）。
	//
	// 默认 false：每个 SSTable 带一份布隆过滤器，负查询可跳过整个文件。
	// 置 true 后 SSTable 不写布隆段，点查必须逐文件做块内二分，
	// 用于在**同一套 LSM 引擎内部**测量布隆过滤器的净收益：
	// 其余结构（WAL、块索引、compaction、查询规划）完全不变，
	// 因此性能差异可归因到布隆过滤器这一个变量。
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
	Gen        uint64 `json:"gen"`
	Dropped    uint64 `json:"dropped"`
	Queued     int    `json:"queued"`
	Capacity   int    `json:"capacity"`
	State      string `json:"state"`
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

	// mu 保护 ix/gen/seq/wal：写路径（Append/Rebuild）拿写锁，查询/Status 拿读锁。
	mu sync.RWMutex
	// log 是引擎日志器（对账降级、索引异常等关键事件必须留痕）。
	log *slog.Logger
	// syncLoop 负责把「低写入速率下未达到 SyncEvery 的尾部记录」按 SyncTimeout
	// 主动 fsync，避免它们无限期留在缓冲区里。
	stopSync  chan struct{}
	syncDone  chan struct{}
	syncEvery time.Duration

	// ---- 异步 apply 通道 ----
	//
	// 写路径的分工是「**WAL 同步、索引异步**」：
	//   - 同步部分：写 WAL 并等 fsync —— 保证「对象已落盘 ⟺ 变更已持久化」，
	//     这是对象存储与索引一致性的**唯一保证**；
	//   - 异步部分：把事件投递给 applier 构建内存索引 —— 纯内存操作，
	//     不该挡在 PUT 的关键路径上（挡住会显著抬高写延迟，
	//     而它对一致性毫无贡献，因为恢复时总是从 WAL 重放）。
	//
	// applier 是**单 goroutine**，因此 apply 严格按 seq 顺序进行，
	// 索引状态与 WAL 顺序一致（恢复重放才能得到相同结果）。
	applyQ    chan Event
	applyStop chan struct{}
	applyDone chan struct{}
	// applyErr 记录最近一次 apply 失败（异步路径无法把错误返回给 PUT）。
	applyErr error
	// appliedSeq 是已 apply 的最大 seq（applier 线程独占写，Status 读时加锁）。
	appliedSeq uint64
}

// NewEngine 创建或恢复引擎。rebuild 提供全量重建数据源（可能为 nil，
// 此时若需重建会报错）。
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
	}
	if err := e.recover(); err != nil {
		return nil, err
	}
	go e.syncLoop()
	go e.applyLoop()
	return e, nil
}

// applyQueueSize 是异步 apply 队列的容量。
//
// 队列满时**不丢事件**：写路径会阻塞等待（背压），而不是像原来的
// 「非阻塞投递 + 丢事件 + 靠全量重建补齐」。丢事件会让一致性依赖于
// 对账的及时性，而对账本身可能失败；背压只是让写慢一点。
const applyQueueSize = 64 * 1024

// applyLoop 是 applier 线程：串行消费事件，按 seq 顺序更新内存索引。
//
// 单线程保证 apply 顺序 = WAL 顺序，这是恢复重放能复现同一索引状态的前提。
func (e *Engine) applyLoop() {
	defer close(e.applyDone)
	for {
		select {
		case ev := <-e.applyQ:
			e.applyEvent(ev)
		case <-e.applyStop:
			// 停机时把队列排空，保证 Close 之后索引状态是完整的。
			for {
				select {
				case ev := <-e.applyQ:
					e.applyEvent(ev)
				default:
					return
				}
			}
		}
	}
}

// applyEvent 把一条事件应用到内存索引。applier 线程独占调用。
func (e *Engine) applyEvent(ev Event) {
	e.mu.Lock()
	defer e.mu.Unlock()
	applyStart := time.Now()
	e.ix.apply(ev)
	e.appliedSeq = e.ix.appliedSeq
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

// recover 启动恢复：manifest -> 快照 -> WAL 重放。任何不一致走全量重建。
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

	// 有 manifest：正常恢复（快照 + WAL 重放）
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

	var appliedSeq uint64
	if m.SnapshotFile != "" {
		ix, snapMaxSeq, err := readSnapshot(filepath.Join(e.dir, m.SnapshotFile), e.cfg.Index, e.storeFactory())
		if err != nil {
			return e.fullRebuild()
		}
		e.ix = ix
		appliedSeq = snapMaxSeq
	} else {
		if err := e.initStore(); err != nil {
			return err
		}
	}
	// 后端静态结构恢复（LSM 加载 SSTable 集合；B+ 树加载页文件与 checkpoint）。
	if e.store == nil {
		if err := e.initStore(); err != nil {
			return err
		}
	}
	if err := e.store.Recover(m.Files); err != nil {
		return e.fullRebuild()
	}
	if err := e.replayWAL(appliedSeq); err != nil {
		return e.fullRebuild()
	}
	e.seq = e.ix.appliedSeq
	return nil
}

// initStore 创建后端并把逻辑索引层挂上去。
//
// 注意：这里**不**调用 Recover —— 后端恢复需要 MANIFEST 里的文件清单，
// 由 recover() 在读到 manifest 后统一调用。
func (e *Engine) initStore() error {
	st, err := newStore(e.cfg)
	if err != nil {
		return err
	}
	e.store = st
	e.ix = newMemoryIndex(st, e.cfg.Index)
	return nil
}

// storeFactory 返回后端工厂（供快照恢复时构建同样的后端）。
func (e *Engine) storeFactory() func() (kvStore, error) {
	return func() (kvStore, error) { return newStore(e.cfg) }
}

// replayWAL 以 appliedSeq 为起点重放 WAL，检测断号；seq <= appliedSeq 的记录跳过。
func (e *Engine) replayWAL(appliedSeq uint64) error {
	expected := appliedSeq + 1
	return e.wal.Replay(func(seq uint64, op Op, doc *Doc) error {
		doc.Seq = seq
		if seq <= appliedSeq {
			return nil // 快照已包含（截断前残留的旧段）
		}
		if seq != expected {
			return fmt.Errorf("catalog: wal gap at seq %d, want %d", seq, expected)
		}
		expected++
		e.ix.apply(Event{Op: op, Doc: *doc})
		return nil
	})
}

// fullRebuild 以 sidecar 为唯一真相全量重建：新 gen 快照 + 清旧段 + 换新 WAL。
//
// 本方法**自行加锁**：它会整体替换索引后端、WAL 与 gen，
// 期间必须与写路径（Append）互斥。调用方不要预先持锁。
func (e *Engine) fullRebuild() error {
	if e.rebuild == nil {
		return errors.New("catalog: full rebuild required but no rebuild source")
	}
	// 重建前排空 apply 队列：否则队列里残留的事件会在重建完成后
	// 被 apply 到新索引上，把重建结果覆盖掉（新旧 gen 混在一起）。
	e.drainApply()
	e.mu.Lock()
	defer e.mu.Unlock()

	newGen := e.gen + 1

	// 重建在**全新后端**上进行，避免旧后端的残留结构污染。
	st, err := newStore(e.cfg)
	if err != nil {
		return err
	}
	// 先清理磁盘上上一代的残留文件（后端刚建好，内存态本来就是空的）。
	if err := st.Reset(newGen); err != nil {
		return err
	}
	ix := newMemoryIndex(st, e.cfg.Index)
	var maxSeq uint64
	if err := e.rebuild(func(ev Event) error {
		maxSeq++
		d := ev.Doc
		d.Seq = maxSeq
		ix.load(&d)
		return nil
	}); err != nil {
		return err
	}
	ix.appliedSeq = maxSeq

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

	wal, err := NewWal(e.dir, newGen, e.cfg.Wal)
	if err != nil {
		return err
	}
	if e.store != nil {
		_ = e.store.Close()
	}
	e.wal = wal
	e.store = st
	e.ix = ix
	e.gen = newGen
	e.seq = maxSeq
	e.walDocs = 0
	e.reconState = reconState
	return nil
}

// changeLogSeq 返回变更日志当前的末尾序号（无变更日志时返回 0）。
//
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

// Append 分配 seq、**同步写 WAL 并等 fsync**、再异步投递索引构建。
//
// 这是写路径的核心语义，职责划分是：
//
//	对象落盘 sidecar  →  Append（同步落 WAL）  →  异步 apply 到索引
//	                     ↑ 一致性的保证点           ↑ 只影响可见性
//
// 为什么「同步落 WAL」就够保证一致性：
// WAL 是对象存储与索引之间的**耐久交接点**。PUT 返回时，该次变更已持久化
// 在 WAL 里；索引可以晚一点建（甚至崩溃后重建），但**变更不会丢** ——
// 重启时从 WAL 重放即可得到同样的索引状态。
//
// 反过来，如果 WAL 也是异步的，那么「对象已落盘但变更还没进 WAL」时崩溃，
// 这次变更就彻底丢了（没有任何地方记着它），索引与对象永久分叉。
//
// 所以：WAL 必须同步，索引可以异步。
func (e *Engine) Append(ev Event) error {
	e.mu.Lock()
	e.seq++
	ev.Doc.Seq = e.seq
	seq := e.seq
	// 同步落 WAL：等 fsync 返回后才继续。这是写路径上唯一的持久化屏障。
	if err := e.wal.AppendDurable(seq, ev); err != nil {
		e.mu.Unlock()
		return err
	}
	e.mu.Unlock()

	// 异步投递索引构建。队列满时阻塞（背压），不丢事件。
	e.applyQ <- ev
	return nil
}

// AppendSync 是 Append 的同步索引版本：等索引真正建好才返回。
//
// 仅供测试与需要「读己之写」严格可见性的场景使用；线上写路径用 Append。
func (e *Engine) AppendSync(ev Event) error {
	if err := e.Append(ev); err != nil {
		return err
	}
	e.WaitApplied(e.seq)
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

// Snapshot 把当前索引落快照、截断 WAL、更新 manifest。
//
// **必须先排空 apply 队列**：快照的内容是「已 apply 的索引」，
// 而 WAL 截断会删掉「已落盘的记录」。如果两者之间有 gap
// （WAL 里有、索引里还没有的记录），截断就会把那些记录永久删掉 ——
// 它们从未进入快照，也不再存在于 WAL，重启后数据丢失。
//
// 所以顺序是：drain（索引追上 WAL）→ 写快照 → 截断 WAL。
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
	if err := e.wal.Seal(); err != nil {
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
	close(e.stopSync)
	<-e.syncDone
	// 停 applier：它会把队列里剩余的事件排空后再退出，
	// 保证关闭时索引状态是完整的（且 WAL 与索引一致）。
	close(e.applyStop)
	<-e.applyDone
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.store != nil {
		if err := e.store.Close(); err != nil {
			return err
		}
	}
	return e.wal.Close()
}

// Rebuild 以 sidecar 为唯一真相重建全量索引（管理端 reindex 使用）。
//
// 重建前必须**排空 apply 队列**：否则队列里残留的事件会在重建完成后
// 被 apply 到新索引上，把重建结果覆盖掉（新旧 gen 混在一起）。
func (e *Engine) Rebuild() error {
	e.drainApply()
	// fullRebuild 内部自行加锁（它替换整个索引后端）。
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
		e.mu.RLock()
		allocated := e.seq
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
	st := Status{
		Docs:        e.ix.Len(),
		AppliedSeq:  e.ix.appliedSeq,
		Gen:         e.gen,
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
