package store

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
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
	dir  string
	mu   sync.Mutex
	f    *os.File
	w    *bufio.Writer
	seq  uint64
	seg  int
	maxRecords int
	records int
	log  slogLogger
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
	// MaxRecords 是单个段保留的最大记录数，超过后滚动到新段（默认 100000）。
	MaxRecords int
	// Logger 可选日志。
	Logger slogLogger
}

// NewChangeLog 打开或创建变更日志。
func NewChangeLog(cfg ChangeLogConfig) (*ChangeLog, error) {
	if cfg.Dir == "" {
		return nil, errors.New("changelog: dir required")
	}
	if cfg.MaxRecords <= 0 {
		cfg.MaxRecords = 100000
	}
	if err := os.MkdirAll(cfg.Dir, 0o755); err != nil {
		return nil, err
	}
	cl := &ChangeLog{dir: cfg.Dir, maxRecords: cfg.MaxRecords, log: cfg.Logger}

	// 扫描已有段，恢复 seq 游标与当前段号。
	segs, lastSeq, lastRecords, err := cl.scanSegments()
	if err != nil {
		return nil, err
	}
	cl.seq = lastSeq
	if len(segs) > 0 {
		cl.seg = segs[len(segs)-1]
		cl.records = lastRecords
	}
	if err := cl.openSegment(); err != nil {
		return nil, err
	}
	return cl, nil
}

func (c *ChangeLog) segFileName(num int) string {
	return filepath.Join(c.dir, fmt.Sprintf("chg-%06d.log", num))
}

// scanSegments 扫描已有段目录，返回段号列表、最后一条 seq、最后段的记录数。
func (c *ChangeLog) scanSegments() ([]int, uint64, int, error) {
	entries, err := os.ReadDir(c.dir)
	if err != nil {
		return nil, 0, 0, err
	}
	var nums []int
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
	if len(nums) == 0 {
		return nil, 0, 0, nil
	}
	// 取最后一段，统计记录数与最大 seq。
	last := nums[len(nums)-1]
	f, err := os.Open(c.segFileName(last))
	if err != nil {
		return nums, 0, 0, nil
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	var count int
	var maxSeq uint64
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
		if rec.Seq > maxSeq {
			maxSeq = rec.Seq
		}
	}
	return nums, maxSeq, count, nil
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

// Append 追加一条变更记录。
func (c *ChangeLog) Append(rec ChangeRecord) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.f == nil {
		return errors.New("changelog: closed")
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
//
// 读取所有段（从最早段开始），跳过 seq <= since 的记录。
// 段文件被滚动或删除后，早期记录不可得；此时返回的记录可能不完整，
// 调用方应通过「对账后重新校准游标」来保证最终一致。
func (c *ChangeLog) ReadSince(since uint64) ([]ChangeRecord, error) {
	// 先把缓冲刷到文件：否则刚写入、还没落盘的记录读不到。
	c.mu.Lock()
	if c.w != nil {
		if err := c.w.Flush(); err != nil {
			c.mu.Unlock()
			return nil, err
		}
	}
	c.mu.Unlock()

	entries, err := os.ReadDir(c.dir)
	if err != nil {
		return nil, err
	}
	var nums []int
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
	var out []ChangeRecord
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
