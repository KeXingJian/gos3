package catalog

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// WalConfig 是 WAL 的持久化策略。
type WalConfig struct {
	Dir         string        // 段文件目录
	SyncEvery   int           // 组提交条数（<=0 用默认）
	SyncTimeout time.Duration // 组提交间隔（<=0 用默认）
	SegBytes    int64         // 段封口字节（<=0 用默认）
	SegDocs     int           // 段封口条数（<=0 用默认）
	// NoSync 关闭「记录 fsync 后才返回」的持久化屏障。
	//
	// 默认 false：Append + WaitDurable 让调用方拿到「已落盘」的确认，
	// 崩溃后已确认的写入不丢。置 true 仅用于基准测试（单独度量索引自身的成本）。
	NoSync bool
}

func (c WalConfig) withDefaults() WalConfig {
	if c.SyncEvery <= 0 {
		c.SyncEvery = 256
	}
	if c.SyncTimeout <= 0 {
		c.SyncTimeout = 20 * time.Millisecond
	}
	if c.SegBytes <= 0 {
		c.SegBytes = 64 << 20
	}
	if c.SegDocs <= 0 {
		c.SegDocs = 100000
	}
	return c
}

// walSegment 描述一个已封口段的持久化状态。
type walSegment struct {
	num      int
	file     string
	firstSeq uint64
	lastSeq  uint64
	docs     int
}

var (
	// errWalClosed 表示 WAL 已关闭。
	errWalClosed = errors.New("wal: closed")
	// errWalSealing 表示 WAL 正在封口/关闭，不再接受新的持久化请求。
	errWalSealing = errors.New("wal: sealing")
)

// Wal 是段式预写日志：组提交 fsync，段封口 + 轮转。
//
// 并发模型：mu 保护缓冲与同步状态机，允许多个写者并发 Append。
//
// WaitDurable(seq) 是「该 seq 已持久化」的屏障，采用 leader/follower 组提交：
// 第一个等待者当 leader 执行 flush+fsync，其余等待者被唤醒后共享同一次 fsync。
// 于是并发写请求摊薄 fsync 成本，同时每个请求都能拿到「已落盘」的确认。
type Wal struct {
	dir string
	gen uint64
	cfg WalConfig

	mu      sync.Mutex
	cond    *sync.Cond
	f       *os.File // 当前段文件（nil = 已关闭）
	curNum  int      // 当前段编号
	nextNum int      // 下一个新段编号
	w       *bufio.Writer

	pending   int       // 已写入缓冲、尚未 fsync 的记录数
	lastSync  time.Time // 上次 fsync 时刻
	syncedSeq uint64    // 已 fsync 覆盖的最大 seq（<= 它的记录都已落盘）
	syncing   bool      // 是否有 leader 正在 fsync
	syncErr   error     // 上次 fsync 的错误（粘性：后续等待者直接收到）
	syncs     uint64    // 累计成功的 fsync 次数（用于观察组提交效果）
	sealing   bool      // 正在封口，阻止新的持久化请求
	closed    bool      // 已关闭

	firstSeq uint64 // 当前段第一条 seq（0 = 空段）
	lastSeq  uint64 // 当前段已写最后一条 seq
	docs     int
	bytes    int64

	sealed []walSegment // 本进程内已封口的段（按 num 升序）
}

// NewWal 打开（或创建）目录下的 WAL。已存在段会被扫描以决定下一个段号；
// 追加总是写新段，不续写可能带 torn tail 的旧段。
func NewWal(dir string, gen uint64, cfg WalConfig) (*Wal, error) {
	cfg = cfg.withDefaults()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	w := &Wal{dir: dir, gen: gen, cfg: cfg, lastSync: time.Now()}
	w.cond = sync.NewCond(&w.mu)
	nums, err := listSegmentNums(dir, gen)
	if err != nil {
		return nil, err
	}
	if len(nums) > 0 {
		w.nextNum = nums[len(nums)-1] + 1
	}
	// 清理上次进程异常退出留下的空段：空段没有任何可重放记录，
	// 但 TruncateThrough 按 lastSeq 判定时无法覆盖它们，会在目录里永久堆积。
	for _, n := range nums {
		if info, err := os.Stat(w.segFileName(n)); err == nil && info.Size() == 0 {
			_ = os.Remove(w.segFileName(n))
		}
	}
	if err := w.openSegmentLocked(); err != nil {
		return nil, err
	}
	return w, nil
}

func (w *Wal) segFileName(num int) string {
	return filepath.Join(w.dir, fmt.Sprintf("wal-%d-%06d.wal", w.gen, num))
}

// listSegmentNums 扫描目录下属于该 gen 的段，返回按编号升序的段号列表。
func listSegmentNums(dir string, gen uint64) ([]int, error) {
	prefix := fmt.Sprintf("wal-%d-", gen)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	nums := make([]int, 0, len(entries))
	for _, e := range entries {
		name := e.Name()
		if !strings.HasPrefix(name, prefix) || !strings.HasSuffix(name, ".wal") {
			continue
		}
		mid := strings.TrimSuffix(strings.TrimPrefix(name, prefix), ".wal")
		n, err := strconv.Atoi(mid)
		if err != nil {
			continue
		}
		nums = append(nums, n)
	}
	sort.Ints(nums)
	return nums, nil
}

// openSegmentLocked 打开新段。调用方必须持有 w.mu。
func (w *Wal) openSegmentLocked() error {
	name := w.segFileName(w.nextNum)
	f, err := os.OpenFile(name, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	w.f = f
	w.w = bufio.NewWriter(f)
	w.curNum = w.nextNum
	w.nextNum++
	w.firstSeq, w.lastSeq, w.docs, w.bytes, w.pending = 0, 0, 0, 0, 0
	return nil
}

// CurNum 返回当前段编号。快照后用它算出「可回收段」的下界。
func (w *Wal) CurNum() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.curNum
}

// Append 追加一条记录到当前段缓冲，**不保证落盘**。
func (w *Wal) Append(seq uint64, ev Event) error {
	w.mu.Lock()
	// 封口期间 syncLocked 可能在等正在进行的 fsync，会临时释放 w.mu；
	// 此时 Append 不能直接失败（PUT 写路径已与 e.mu 解耦，快照封口与写入
	// 并发是常态），应等封口切到新段后继续写入。
	for w.sealing && !w.closed {
		w.cond.Wait()
	}
	if w.f == nil || w.closed {
		w.mu.Unlock()
		return errWalClosed
	}
	rec := appendWALRecord(nil, seq, ev.Op, &ev.Doc)
	if _, err := w.w.Write(rec); err != nil {
		w.mu.Unlock()
		return err
	}
	w.pending++
	w.docs++
	w.bytes += int64(len(rec))
	if w.firstSeq == 0 {
		w.firstSeq = seq
	}
	w.lastSeq = seq
	w.mu.Unlock()
	return nil
}

// AppendDurable 追加一条记录并**等待它 fsync 落盘**后返回。
//
// 这是写路径使用的接口：返回时该记录已持久化，崩溃不丢。
// 落盘走组提交（leader/follower），并发写请求共享同一次 fsync，
// 因此「每条都持久化」的成本远低于「每条各 fsync 一次」。
//
// 段封口（滚动到新段）也在这里处理：封口必须先 fsync 当前段，
// 否则新段的序号会与旧段交错，恢复时顺序检查会失败。
func (w *Wal) AppendDurable(seq uint64, ev Event) error {
	if err := w.Append(seq, ev); err != nil {
		return err
	}
	// 段封口：达到字节或条数阈值就滚动到新段。
	needSeal := false
	w.mu.Lock()
	if w.bytes >= w.cfg.SegBytes || w.docs >= w.cfg.SegDocs {
		needSeal = true
	}
	w.mu.Unlock()
	if needSeal {
		return w.seal()
	}
	return w.WaitDurable(seq)
}

// WaitDurable 阻塞直到 seq 对应的记录已 fsync 落盘。
//
// 组提交（leader/follower）：
//   - 没有 leader 时，第一个到达的调用者成为 leader，负责 flush+fsync；
//   - 其余调用者等待 leader 完成，被唤醒后若自己的 seq 已被覆盖则直接返回，
//     否则其中之一接任 leader 执行下一次 fsync。
//
// 于是 N 条并发写入通常只产生 1~2 次 fsync，而不是 N 次。
func (w *Wal) WaitDurable(seq uint64) error {
	if w.cfg.NoSync {
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()

	for w.syncedSeq < seq {
		if w.syncErr != nil {
			return w.syncErr
		}
		if w.closed {
			return errWalClosed
		}
		if w.sealing || w.syncing {
			// 封口正在刷盘，或另一个 leader 正在 fsync：等这一轮完成。
			// 不能在这里自旋等锁 —— seal 同样需要 w.mu 才能推进。
			w.cond.Wait()
			continue
		}
		// 当 leader：把缓冲刷到文件，然后做 fsync。
		// 注意 flush 必须在持锁时做（bufio.Writer 不是并发安全的），
		// 而 fsync 期间释放锁，让后续 Append 能继续攒批。
		w.syncing = true
		target := w.lastSeq
		if err := w.w.Flush(); err != nil {
			w.syncing = false
			w.syncErr = err
			w.cond.Broadcast()
			return err
		}
		w.mu.Unlock()
		err := w.f.Sync()
		w.mu.Lock()
		w.syncing = false
		if err != nil {
			w.syncErr = err
		} else {
			w.syncs++
			w.syncedSeq = target
			w.lastSync = time.Now()
			w.pending = 0
		}
		w.cond.Broadcast()
	}
	return nil
}

// Pending 返回尚未 fsync 的记录数。
func (w *Wal) Pending() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.pending
}

// Sync 把缓冲 flush 到文件并 fsync（显式持久化屏障）。
func (w *Wal) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.syncLocked()
}

// SyncIfPending 仅在有未落盘记录时执行 fsync（后台兜底用）。
func (w *Wal) SyncIfPending() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	// leader 正在 sync 时无需重复 fsync：它完成后会把 pending 归零；
	// 封口同样会刷盘。这里直接跳过，避免和 leader 并发操作同一文件。
	if w.pending == 0 || w.syncing || w.sealing {
		return nil
	}
	return w.syncLocked()
}

// syncLocked 执行 flush+fsync。调用方必须持有 w.mu。
func (w *Wal) syncLocked() error {
	if w.w == nil || w.closed {
		return errWalClosed
	}
	// 已有 leader 在 fsync：等它完成，避免两个 goroutine 同时 sync 同一文件。
	for w.syncing {
		w.cond.Wait()
	}
	if err := w.w.Flush(); err != nil {
		return err
	}
	if err := w.f.Sync(); err != nil {
		return err
	}
	w.syncs++
	w.syncedSeq = w.lastSeq
	w.pending = 0
	w.lastSync = time.Now()
	return nil
}

// SyncCount 返回累计成功的 fsync 次数（用于观测组提交效果）。
func (w *Wal) SyncCount() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.syncs
}

// finishSegmentLocked 同步并关闭当前段，记入 sealed。调用方必须持有 w.mu。
func (w *Wal) finishSegmentLocked() error {
	if w.f == nil {
		return nil
	}
	// 等正在进行的一次 fsync 结束，避免关闭文件时还有 goroutine 在用它。
	// 非 leader 的等待者只挂在 cond 上，并不持有文件，无需在这里等待。
	for w.syncing {
		w.cond.Wait()
	}
	if err := w.syncLocked(); err != nil {
		return err
	}
	name := w.segFileName(w.curNum)
	if err := w.f.Close(); err != nil {
		return err
	}
	w.f, w.w = nil, nil
	if w.docs > 0 {
		w.sealed = append(w.sealed, walSegment{num: w.curNum, file: name, firstSeq: w.firstSeq, lastSeq: w.lastSeq, docs: w.docs})
	} else if err := os.Remove(name); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

// sealLocked 封口当前段并打开新段（用于轮转）。调用方必须持有 w.mu。
func (w *Wal) sealLocked() error {
	if w.closed {
		return errWalClosed
	}
	w.sealing = true
	defer func() {
		w.sealing = false
		w.cond.Broadcast() // 唤醒等待封口完成的 WaitDurable
	}()

	if err := w.finishSegmentLocked(); err != nil {
		return err
	}
	return w.openSegmentLocked()
}

// seal 封口当前段并打开新段（用于轮转）。
func (w *Wal) seal() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.sealLocked()
}

// Close 封口当前段并关闭（不打开新段）。
func (w *Wal) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	w.sealing = true
	defer func() {
		w.sealing = false
		w.cond.Broadcast()
	}()
	if err := w.finishSegmentLocked(); err != nil {
		return err
	}
	w.closed = true
	w.cond.Broadcast()
	return nil
}

// TruncateThrough 删除 lastSeq <= maxSeq 的段文件（快照后回收）。
//
// 判定依据是**段内容**（lastSeq），不是段号。原因是异步 apply：
// 快照时可能有「已落 WAL、还没 apply 到索引」的记录，它们所在段的 lastSeq
// 大于快照的 maxSeq。按段号回收会误删这些段 —— 记录既没进快照、
// 也不在 WAL 里了，重启后数据丢失。
//
// 用 lastSeq 判定则天然安全：lastSeq <= maxSeq 的段，其全部记录
// 都已被快照覆盖。
//
// 跨进程重启同样成立：重启后扫描目录，逐段读出 lastSeq 即可判定。
func (w *Wal) TruncateThrough(maxSeq uint64) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	// 逐段判定：读出每段的 lastSeq，<= maxSeq 才删。
	nums, err := listSegmentNums(w.dir, w.gen)
	if err != nil {
		return err
	}
	for _, n := range nums {
		// 当前段仍被打开写；即使内容都 <= maxSeq 也不能删除，
		// 否则后续 Append 会写进已 unlink 的文件，重启后数据丢失。
		if n == w.curNum {
			continue
		}
		last, ok, err := w.segmentLastSeq(n)
		if err != nil {
			return err
		}
		if !ok || last > maxSeq {
			continue
		}
		p := w.segFileName(n)
		if err := os.Remove(p); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	kept := w.sealed[:0]
	for _, s := range w.sealed {
		if s.lastSeq <= maxSeq {
			continue
		}
		kept = append(kept, s)
	}
	w.sealed = kept
	return nil
}

// segmentLastSeq 读出指定段的最后一条 seq。
//
// ok=true 表示可回收（空段，或成功解析出最后一条记录）；
// ok=false 表示该段不存在或内容不完整（无法判定），此时不应删除。
func (w *Wal) segmentLastSeq(num int) (lastSeq uint64, ok bool, err error) {
	data, err := os.ReadFile(w.segFileName(num))
	if err != nil {
		if os.IsNotExist(err) {
			return 0, false, nil
		}
		return 0, false, err
	}
	if len(data) == 0 {
		// 空段：不含任何记录，可安全回收。
		return 0, true, nil
	}
	rest := data
	for len(rest) > 0 {
		seq, _, _, n, err := decodeWALRecord(rest)
		if err != nil {
			// 尾部残缺：已解析出的部分仍可用于判定。
			break
		}
		lastSeq = seq
		rest = rest[n:]
	}
	if lastSeq == 0 {
		// 空段或完全无法解析：不判定，保守起见不删。
		return 0, false, nil
	}
	return lastSeq, true, nil
}

// TruncateBelow 删除段号小于 num 的段文件。
//
// 保留用于「按段号强制回收」的场景；正常快照回收请用 TruncateThrough
// （按内容判定，对异步 apply 更安全）。
func (w *Wal) TruncateBelow(num int) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	nums, err := listSegmentNums(w.dir, w.gen)
	if err != nil {
		return err
	}
	for _, n := range nums {
		if n >= num {
			continue
		}
		p := w.segFileName(n)
		if err := os.Remove(p); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	kept := w.sealed[:0]
	for _, s := range w.sealed {
		if s.num < num {
			continue
		}
		kept = append(kept, s)
	}
	w.sealed = kept
	return nil
}

// Segments 返回已封口段清单（不含当前未封口段）。
func (w *Wal) Segments() []walSegment {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make([]walSegment, len(w.sealed))
	copy(out, w.sealed)
	return out
}

// Replay 顺序重放目录下所有段（含当前段），对每条记录调用 fn。
// 先 flush 当前缓冲保证读全；遇 crc 损坏返回 ErrCRC，遇 torn tail 则静默停止。
func (w *Wal) Replay(fn func(seq uint64, op Op, doc *Doc) error) error {
	w.mu.Lock()
	if w.w != nil {
		if err := w.w.Flush(); err != nil {
			w.mu.Unlock()
			return err
		}
	}
	w.mu.Unlock()

	nums, err := listSegmentNums(w.dir, w.gen)
	if err != nil {
		return err
	}
	for _, num := range nums {
		data, err := os.ReadFile(w.segFileName(num))
		if err != nil {
			return err
		}
		rest := data
		for len(rest) > 0 {
			seq, op, doc, n, err := decodeWALRecord(rest)
			if err != nil {
				if errors.Is(err, ErrCRC) {
					return err
				}
				break // torn tail：尾部不完整，忽略
			}
			if err := fn(seq, op, doc); err != nil {
				return err
			}
			rest = rest[n:]
		}
	}
	return nil
}
