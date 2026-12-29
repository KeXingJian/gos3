package catalog

import (
	"fmt"
	"strings"
)

// Keyspace 标识索引键空间：主键 + 5 个二级索引各占一个键空间。
//
// 键空间是「逻辑索引层」与「物理存储层」的边界：
//   - 逻辑层（memoryIndex）决定一个 Doc 落到哪些键空间、每个键空间的键如何编码；
//   - 物理层（kvStore）决定这些键空间如何存储、如何查询、如何持久化。
//
// 引擎级对照实验的自变量就在 kvStore：LSM 后端 vs B+ 树后端。
// WAL、查询规划、API、记录编码全部共用，差异只来自后端实现。
type Keyspace uint8

const (
	// KeyPrimary 是主键键空间：bucket+NUL+key+NUL+versionID。
	KeyPrimary Keyspace = iota
	// KeyCT 是 contentType 二级索引键空间。
	KeyCT
	// KeyTime 是修改时间二级索引键空间。
	KeyTime
	// KeySize 是大小分档二级索引键空间。
	KeySize
	// KeyTag 是 tag 多值二级索引键空间。
	KeyTag
	// KeyMeta 是 user-meta 多值二级索引键空间（白名单限定）。
	KeyMeta
	// numKeyspaces 是键空间总数。
	numKeyspaces
)

// String 返回键空间名，用于日志与指标 tag。
func (k Keyspace) String() string {
	switch k {
	case KeyPrimary:
		return "primary"
	case KeyCT:
		return "ct"
	case KeyTime:
		return "time"
	case KeySize:
		return "size"
	case KeyTag:
		return "tag"
	case KeyMeta:
		return "meta"
	}
	return fmt.Sprintf("ks%d", uint8(k))
}

// internalKey 编码物理键：键空间字节 + 逻辑键。
//
// 之所以加键空间前缀，是因为两个后端都把 6 个键空间放进**同一个**物理有序结构：
//   - LSM：共用同一批 SSTable；
//   - B+ 树：共用同一棵树。
//
// 前缀放在最前面，使得「某键空间的全部键」在物理序上是一段**连续区间**
// （ks 字节是首字节，同 ks 的键必然相邻），于是按键空间的范围扫描可以
// 二分定位起点、并在离开区间时立即停止，无需逐条比对键空间。
func internalKey(ks Keyspace, key []byte) []byte {
	out := make([]byte, 0, len(key)+1)
	out = append(out, byte(ks))
	out = append(out, key...)
	return out
}

// splitInternalKey 拆分物理键，返回键空间与逻辑键。
func splitInternalKey(in []byte) (Keyspace, []byte) {
	if len(in) == 0 {
		return KeyPrimary, nil
	}
	return Keyspace(in[0]), in[1:]
}

// ksHandle 是单个键空间的操作句柄。
//
// 键本身不含键空间前缀：前缀由后端实现内部管理（物理键带前缀，迭代器返回的
// Key 已剥掉）。因此逻辑层可以像操作一个普通有序表那样操作任一键空间。
type ksHandle interface {
	// Get 返回键对应的文档；不存在返回 (nil, false)。
	Get(key []byte) (*Doc, bool)
	// Upsert 写入键；返回被覆盖的旧值与旧值是否存在。
	Upsert(key []byte, doc *Doc) (*Doc, bool)
	// Delete 删除键。后端自行决定是物理删除（B+ 树）还是写墓碑（LSM）。
	Delete(key []byte) (*Doc, bool)
	// Len 返回该键空间的条目数。
	Len() int
	// Seek 返回第一个 >= start 的条目的迭代器；返回的 Key 已剥掉键空间前缀。
	Seek(start []byte) iterator
}

// kvStore 是索引键空间的物理存储后端。
//
// 这是引擎级对照实验的**唯一自变量**：
//
//	LSM 后端  ：跳表 memtable + 段式 WAL + 多层 SSTable + compaction + 布隆过滤器
//	B+ 树后端 ：页式磁盘树 + buffer pool + checkpoint
//
// 两者共用同一份 WAL 格式、同一套查询规划、同一套管理 API，因此对比结果
// 可以直接归因到「存储引擎结构」这一个变量上。
type kvStore interface {
	// ks 返回指定键空间的操作句柄。
	ks(ks Keyspace) ksHandle
	// Flush 把内存态持久化，返回已持久化的文件清单（相对目录名）。
	// LSM：memtable 刷成 SSTable；B+ 树：脏页回写 + checkpoint。
	Flush() (files []string, err error)
	// Recover 从磁盘恢复后端已持久化的静态结构。
	// files 是 MANIFEST 记录的清单（可能为空，表示后端无可恢复文件）。
	// WAL 重放由 Engine 负责，之后调用 Flush 把重放结果刷回磁盘。
	Recover(files []string) error
	// Reset 把后端切到新一代（gen）并清空内存态，用于全量重建。
	Reset(gen uint64) error
	// Close 关闭后端并释放资源。
	Close() error
	// Stats 返回后端状态摘要。
	Stats() StoreStats
}

// genPurger 由需要在换代收尾时清理上一代磁盘文件的后端实现（当前仅 LSM）。
//
// 必须在旧后端关闭（文件句柄释放）之后调用：被打开的文件删不掉
// （Windows 上 os.Remove 必然失败），残留的旧代文件会污染下一代。
type genPurger interface {
	// purgeOldFiles 删除本代之外的磁盘文件。
	purgeOldFiles()
}

// compactionBackend 由需要后台整理 SSTable 的后端实现（当前仅 LSM）。
//
// 调度与执行分离：写路径/flush 只调用 needsCompaction 判定并通过
// setCompactNotify 唤醒执行器；真正的合并由 compactOnce 在后台执行。
type compactionBackend interface {
	// needsCompaction 报告是否存在超阈值的层/键空间（只读判定）。
	needsCompaction() bool
	// compactOnce 执行一次合并，返回是否实际做了工作。
	compactOnce() (bool, error)
	// files 返回当前后端持久化文件清单（用于刷新 MANIFEST）。
	files() []string
	// setCompactNotify 注入调度唤醒回调（后台执行器收到通知后执行合并）。
	setCompactNotify(func())
}

// batchStore 由支持事务批提交的后端实现（PostgreSQL）：
// engine 会攒一批 apply 事件，在一个事务里写完再统一 commit，
// 避免每条 kv 写入都 fsync 一次。进程内后端（LSM/B+ 树）不需要实现。
type batchStore interface {
	BeginBatch() error
	CommitBatch() error
}

// appliedSeqStore 由能持久化「已 apply 到的 seq」的后端实现（PostgreSQL）。
// 启动恢复时据此跳过已落库的 WAL 记录，避免重放整个历史。
type appliedSeqStore interface {
	LoadAppliedSeq() (uint64, error)
	SetAppliedSeq(seq uint64)
	// HasData 报告后端是否已有持久化数据，用于判断恢复时能否信任 MANIFEST 的 AppliedSeq。
	HasData() (bool, error)
}

// StoreStats 是 kvStore 的状态摘要，供 /catalog/status 与实验指标使用。
type StoreStats struct {
	// Keys 是主键键空间的条目数。
	Keys int `json:"keys"`
	// DiskBytes 是后端目录的总字节数。
	DiskBytes int64 `json:"diskBytes"`
	// Files 是后端文件数（SSTable 数 / 页文件数）。
	Files int `json:"files"`
	// Levels 是 LSM 层数；B+ 树后端恒为 1。
	Levels int `json:"levels"`
	// Compactions 是累计 compaction 次数（B+ 树后端恒为 0）。
	Compactions uint64 `json:"compactions"`
	// BloomChecked 是布隆过滤器判定次数；BloomSkipped 是其中判定为「不存在」
	// 从而跳过磁盘查找的次数。
	BloomChecked uint64 `json:"bloomChecked"`
	BloomSkipped uint64 `json:"bloomSkipped"`
	// Checkpoints 是累计 checkpoint 次数（B+ 树后端使用）。
	Checkpoints uint64 `json:"checkpoints"`
	// Pages 是 B+ 树后端的页数；LSM 后端恒为 0。
	Pages uint64 `json:"pages"`
	// CacheHits / CacheMisses 是 B+ 树后端 buffer pool 的命中统计。
	CacheHits   uint64 `json:"cacheHits"`
	CacheMisses uint64 `json:"cacheMisses"`
}

// newStore 按配置创建 kvStore 后端。
func newStore(cfg Config) (kvStore, error) {
	switch strings.ToLower(strings.TrimSpace(cfg.Engine)) {
	case "", "lsm":
		return newLSMStore(cfg)
	case "pg", "postgres":
		return newPGStore(cfg)
	case "btree":
		return newBTreeStore(cfg)
	default:
		return nil, fmt.Errorf("catalog: unknown store engine %q", cfg.Engine)
	}
}
