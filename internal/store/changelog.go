package store

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

// 变更日志（changelog）：记录对象元数据每次变更的**摘要**，供 Catalog 增量对账。
//
// 背景：Catalog 需要知道「sidecar 里有哪些对象是索引还没有的」。
// 朴素做法是每次对账都全量遍历 sidecar（walkMetas），代价 O(对象总数)，
// 千万级对象下每轮对账都是分钟级扫描，且随对象数线性劣化。
//
// 变更日志把「对账」变成「读增量」：store 在每次元数据变更时追加一条摘要记录，
// Catalog 只需从上次对账的游标往后读新增量，代价 O(变更数)。
//
// 记录格式（每行一条 JSON，便于跨实现读取与调试）：
//
//	{"seq":123,"op":"put","bucket":"b","key":"k","versionId":"v","modTime":"..."}
//
// 设计取舍：
//   - **append-only**：只追加，不修改；崩溃最多丢尾部。
//   - **摘要而非全量**：只记定位与时间，不记全部元数据字段。对账时对
//     「疑似变更」的对象回查 sidecar 拿权威值，避免日志体积随字段数膨胀。
//   - **本地文件**：随节点本地数据目录存放，不进纠删码布局（与 Catalog
//     索引目录同理：可重建，冗余成本不划算）。
//   - **有界**：超过 maxRecords 时滚动切分，保留最近若干段。

// ChangeOp 是变更日志的操作类型。
type ChangeOp string

const (
	// ChangePut 表示新增或更新了一个版本。
	ChangePut ChangeOp = "put"
	// ChangeDel 表示删除（硬删或写删除标记）。
	ChangeDel ChangeOp = "del"
)

// ChangeRecord 是一条元数据变更摘要。
type ChangeRecord struct {
	// Seq 是变更日志内的单调序号，从 1 开始。
	Seq uint64 `json:"seq"`
	// Op 是操作类型。
	Op ChangeOp `json:"op"`
	// Bucket / Key 定位对象。
	Bucket string `json:"bucket"`
	Key    string `json:"key"`
	// VersionID 是被变更的版本号（删除时为目标版本或删除标记版本）。
	VersionID string `json:"versionId,omitempty"`
	// ModTime 是该版本的修改时间（Unix 纳秒），对账时用来判断是否真的变了。
	ModTime int64 `json:"modTime,omitempty"`
	// Size 是对象大小（字节）。
	Size int64 `json:"size,omitempty"`
	// ETag 是内容摘要，可用于判断内容是否变化。
	ETag string `json:"etag,omitempty"`
}

// ChangeLog 是对象元数据的变更日志（append-only）。
type ChangeLog struct {
	dir         string
	mu          sync.Mutex
	f           *os.File
	w           *bufio.Writer
	seq         uint64
	seg         int
	maxRecords  int
	maxSegments int
	records     int
	// segLast 记录已封口段的最大 seq，用于按游标回收与段数上限裁剪。
	segLast map[int]uint64
	// retainSeq/retainSet：消费者已确认消费到的 seq；设置后自动裁剪只删除
	// 完全被消费（lastSeq <= retainSeq）的段，避免删掉尚未对账的变更造成游标断裂。
	retainSeq uint64
	retainSet bool
	log       slogLogger
}

// slogLogger 是本包内的最小日志接口（避免为 changelog 单独引入依赖）。
type slogLogger interface {
	Info(msg string, args ...any)
	Warn(msg string, args ...any)
}

// ChangeLogConfig 是变更日志的配置。
type ChangeLogConfig struct {
	// Dir 是变更日志目录（默认 <数据目录>/.changelog）。
	Dir string
	// MaxRecords 是单个段保留的最大记录数，超过后滚动到新段（默认 10000）。
	MaxRecords int
	// MaxSegments 是保留的最近段数上限，超过后裁剪最旧的段（默认 4）。
	// 0 或负数使用默认值。
	MaxSegments int
	// Logger 可选日志。
	Logger slogLogger
}

// defaultChangeLogMaxRecords 是单段记录数默认上限（每条摘要约 150-220 字节，
// 10000 条约 2MB），避免单段随写入持续膨胀。
const defaultChangeLogMaxRecords = 10000

// defaultChangeLogMaxSegments 是保留段数的默认上限（约 8MB 封顶）。
const defaultChangeLogMaxSegments = 4

// changeLogSeqFile 保存已分配的最大 seq，用于段被全部回收后仍能续号。
const changeLogSeqFile = "chg.seq"

// NewChangeLog 打开或创建变更日志。
func NewChangeLog(cfg ChangeLogConfig) (*ChangeLog, error) {
	if cfg.Dir == "" {
		return nil, errors.New("changelog: dir required")
	}
	if cfg.MaxRecords <= 0 {
		cfg.MaxRecords = defaultChangeLogMaxRecords
	}
	if cfg.MaxSegments <= 0 {
		cfg.MaxSegments = defaultChangeLogMaxSegments
	}
	if err := os.MkdirAll(cfg.Dir, 0o755); err != nil {
		return nil, err
	}
	cl := &ChangeLog{
		dir:         cfg.Dir,
		maxRecords:  cfg.MaxRecords,
		maxSegments: cfg.MaxSegments,
		log:         cfg.Logger,
		segLast:     map[int]uint64{},
	}

	// 扫描已有段，恢复 seq 游标与当前段号。
	segs, lastSeq, lastRecords, segLast, err := cl.scanSegments()
	if err != nil {
		return nil, err
	}
	cl.seq = lastSeq
	if segLast != nil {
		cl.segLast = segLast
	}
	if len(segs) > 0 {
		cl.seg = segs[len(segs)-1]
		cl.records = lastRecords
	}
	if err := cl.openSegment(); err != nil {
		return nil, err
	}
	// 不在打开时裁剪：消费者尚未声明推进到的游标，裁剪可能删掉未消费段。
	// 裁剪在 Append 轮转或 TruncateBefore 时执行。
	return cl, nil
}

func (c *ChangeLog) segFileName(num int) string {
	return filepath.Join(c.dir, fmt.Sprintf("chg-%06d.log", num))
}

// listSegments 返回目录中的段号（升序）。
func (c *ChangeLog) listSegments() ([]int, error) {
	entries, err := os.ReadDir(c.dir)
	if err != nil {
		return nil, err
	}
	nums := make([]int, 0, len(entries))
	for _, e := range entries {
		name := e.Name()
		if len(name) != len("chg-000000.log") || name[:4] != "chg-" || name[len(name)-4:] != ".log" {
			continue
		}
		var n int
		if _, err := fmt.Sscanf(name[4:len(name)-4], "%d", &n); err != nil {
			continue
		}
		nums = append(nums, n)
	}
	sort.Ints(nums)
	return nums, nil
}

// scanSegments 扫描已有段目录，返回段号列表、最大 seq、最后段的记录数与各段最大 seq。
func (c *ChangeLog) scanSegments() ([]int, uint64, int, map[int]uint64, error) {
	nums, err := c.listSegments()
	if err != nil {
		return nil, 0, 0, nil, err
	}
	if len(nums) == 0 {
		return nil, 0, 0, nil, nil
	}
	segLast := make(map[int]uint64, len(nums))
	var lastSeq uint64
	// 段被全部回收后（只剩空活动段）仍需从元数据恢复最大 seq。
	if b, err := os.ReadFile(filepath.Join(c.dir, changeLogSeqFile)); err == nil {
		var saved uint64
		if _, err := fmt.Sscanf(string(b), "%d", &saved); err == nil {
			lastSeq = saved
		}
	}
	var lastRecords int
	for si, n := range nums {
		f, err := os.Open(c.segFileName(n))
		if err != nil {
			continue
		}
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
		var count int
		var segMax uint64
		for sc.Scan() {
			line := sc.Bytes()
			if len(line) == 0 {
				continue
			}
			var rec ChangeRecord
			if err := json.Unmarshal(line, &rec); err != nil {
				// 尾部残缺（崩溃）时停止：后面的记录不可信。
				break
			}
			count++
			if rec.Seq > segMax {
				segMax = rec.Seq
			}
		}
		f.Close()
		segLast[n] = segMax
		if segMax > lastSeq {
			lastSeq = segMax
		}
		if si == len(nums)-1 {
			lastRecords = count
		}
	}
	return nums, lastSeq, lastRecords, segLast, nil
}

// openSegment 打开当前段（追加模式）。调用方必须持有 c.mu。
func (c *ChangeLog) openSegment() error {
	name := c.segFileName(c.seg)
	f, err := os.OpenFile(name, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	c.f = f
	c.w = bufio.NewWriter(f)
	return nil
}

// Append 追加一条变更记录。当前段写满 maxRecords 后滚动到新段并裁剪最旧段。
func (c *ChangeLog) Append(rec ChangeRecord) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.f == nil {
		return errors.New("changelog: closed")
	}
	if c.records >= c.maxRecords {
		if err := c.rotateLocked(); err != nil {
			return err
		}
	}
	c.seq++
	rec.Seq = c.seq
	data, err := json.Marshal(rec)
	if err != nil {
		c.seq--
		return err
	}
	if _, err := c.w.Write(append(data, '\n')); err != nil {
		return err
	}
	c.records++
	return nil
}

// rotateLocked 封口当前段并切到新段。调用方必须持有 c.mu。
func (c *ChangeLog) rotateLocked() error {
	if err := c.w.Flush(); err != nil {
		return err
	}
	if err := c.f.Sync(); err != nil {
		return err
	}
	newSeg := c.seg + 1
	f, err := os.OpenFile(c.segFileName(newSeg), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	c.segLast[c.seg] = c.seq
	_ = c.writeSeqMetaLocked()
	_ = c.f.Close()
	c.seg = newSeg
	c.f = f
	c.w = bufio.NewWriter(f)
	c.records = 0
	c.pruneLocked()
	return nil
}

// writeSeqMetaLocked 原子落盘当前最大 seq（元数据文件不属于日志段）。
func (c *ChangeLog) writeSeqMetaLocked() error {
	path := filepath.Join(c.dir, changeLogSeqFile)
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, []byte(fmt.Sprintf("%d\n", c.seq)), 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// RetainFrom 声明消费者已处理到 seq：此后的自动段数裁剪不得删除
// lastSeq > seq 的段（那些记录尚未被消费者读取）。
func (c *ChangeLog) RetainFrom(seq uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.retainSet = true
	if seq > c.retainSeq {
		c.retainSeq = seq
	}
}

// pruneLocked 只保留最近 maxSegments 个段，删除最旧的已封口段。
//
// 若消费者声明过消费游标（RetainFrom），只删除 lastSeq <= retainSeq
// 的已消费段：未消费的段即使超过段数上限也保留，否则消费者下次读日志
// 会看到 seq 断裂（游标 gap），被迫退回昂贵的全量扫描。
func (c *ChangeLog) pruneLocked() {
	if c.maxSegments <= 0 {
		return
	}
	nums, err := c.listSegments()
	if err != nil {
		return
	}
	for len(nums) > c.maxSegments {
		n := nums[0]
		if n == c.seg {
			// 永不删除当前还在写的段。
			break
		}
		if c.retainSet {
			last, ok := c.segLast[n]
			if !ok {
				last = 0
			}
			if last > c.retainSeq {
				// 最旧段仍有未消费记录，后面的段更不可能已消费，停止裁剪。
				break
			}
		}
		nums = nums[1:]
		_ = os.Remove(c.segFileName(n))
		delete(c.segLast, n)
	}
}

// TruncateBefore 回收 max seq <= seq 的已封口段。
//
// Catalog 对账推进游标后调用：已经消费过的变更不再需要保留。
// 当前段若已全部被消费则先滚动到新段，再回收旧段，
// 从而空闲期也能把日志压到接近空文件。
func (c *ChangeLog) TruncateBefore(seq uint64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.f == nil || seq == 0 {
		return nil
	}
	if c.records > 0 && c.seq <= seq {
		if err := c.rotateLocked(); err != nil {
			return err
		}
	}
	nums, err := c.listSegments()
	if err != nil {
		return err
	}
	for _, n := range nums {
		if n == c.seg {
			continue
		}
		last, ok := c.segLast[n]
		if !ok || last > seq {
			continue
		}
		_ = os.Remove(c.segFileName(n))
		delete(c.segLast, n)
	}
	return nil
}

// Sync 把缓冲刷到磁盘（调用方可在关键点显式持久化）。
func (c *ChangeLog) Sync() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.w == nil {
		return nil
	}
	if err := c.w.Flush(); err != nil {
		return err
	}
	return c.f.Sync()
}

// Seq 返回当前已分配的最大 seq。
func (c *ChangeLog) Seq() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.seq
}

// Close 关闭变更日志。
func (c *ChangeLog) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.f == nil {
		return nil
	}
	if err := c.w.Flush(); err != nil {
		c.f.Close()
		c.f, c.w = nil, nil
		return err
	}
	err := c.f.Close()
	c.f, c.w = nil, nil
	return err
}

// ReadSince 读取 seq > since 的全部变更记录，按 seq 升序。
func (c *ChangeLog) ReadSince(since uint64) ([]ChangeRecord, error) {
	// 持锁读取，保证与滚动/裁剪互斥，且先刷缓冲拿到刚写入的记录。
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.w != nil {
		if err := c.w.Flush(); err != nil {
			return nil, err
		}
	}

	nums, err := c.listSegments()
	if err != nil {
		return nil, err
	}
	out := make([]ChangeRecord, 0, len(nums)*16)
	for _, n := range nums {
		f, err := os.Open(c.segFileName(n))
		if err != nil {
			continue
		}
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
		for sc.Scan() {
			line := sc.Bytes()
			if len(line) == 0 {
				continue
			}
			var rec ChangeRecord
			if err := json.Unmarshal(line, &rec); err != nil {
				break // 尾部残缺
			}
			if rec.Seq <= since {
				continue
			}
			out = append(out, rec)
		}
		f.Close()
	}
	return out, nil
}

// nowNano 返回当前时间的 Unix 纳秒。
func nowNano() int64 { return time.Now().UTC().UnixNano() }
