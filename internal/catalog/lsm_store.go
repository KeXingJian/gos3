package catalog

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// LSM 后端：跳表 memtable + 多层 SSTable + compaction + 布隆过滤器。
//
// 这是标准 LSM 的完整骨架：
//
//	memtable（跳表，按键空间各一个） --flush--> L0 SSTable
//	L0 --size-tiered compaction--> L1..Ln
//	每个 SSTable：有序记录流 + 块索引 + 尾部布隆过滤器
//
// 与「退化 LSM」（单层全量快照）的本质区别：
//   - 退化版每次快照重写全部数据 → 写放大 O(N)；
//   - 本实现按阈值刷出增量 SSTable，只合并同层文件 → 写放大摊薄。
//
// 记录编码与 WAL 格式全仓共用（codec.go），保证与既有恢复逻辑一致。

// lsmLevelSizes 是各层可容纳的文件数上限，超出则向下一层合并。
var lsmLevelSizes = []int{4, 8, 16, 32, 64, 128, 256}

// lsmMemtableMax 是单个键空间 memtable 达到该条目数后触发 flush。
const lsmMemtableMax = 4096

// lsmBlockSize 是 SSTable 记录区的块大小（字节）。块索引常驻内存，
// 取值时按块读盘，模拟真实 LSM 的「块缓存」访问模式。
const lsmBlockSize = 4096

// sstMagic 是 sstable 文件尾部的魔数。
var sstMagic = []byte{'S', 'S', 'T', '1'}

// sst 记录标志。
const (
	// sstFlagTombstone 标记该记录是墓碑（删除标记）。
	// LSM 必须用墓碑而不是物理删除：被删的键可能仍存在于更旧的 SSTable 里，
	// 不写墓碑就会「复活」。墓碑在 compaction 时被淘汰。
	sstFlagTombstone = 1 << 0
)

// sstBlock 是 SSTable 的块索引项。
type sstBlock struct {
	firstKey []byte // 块内第一个键（用于二分定位）
	offset   int64  // 块在文件中的偏移
	length   int64  // 块长度
}

// sstable 是一个不可变的磁盘有序表。
//
// 文件布局：
//
//	[block 0][block 1]...[block n]   记录区
//	[bloom section]                   布隆过滤器（覆盖所有块首键）
//	[index section]                   块索引
//	[footer]                          magic + entries + ks + 各段偏移 + crc32
//
// 记录格式：[ks u8][flags u8][keyLen uvarint][key][docLen uvarint][doc]
type sstable struct {
	path     string
	level    int
	ks       Keyspace
	minKey   []byte
	maxKey   []byte
	entries  int
	blocks   []sstBlock
	bloomOff int64
	bloomLen int64
	indexOff int64
	indexLen int64
	records  int64
}

// sstReader 是 sstable 的读取器：常驻块索引与布隆过滤器，数据按需读盘。
type sstReader struct {
	st    *sstable
	file  *os.File
	bloom *bloomFilter
}

// sstWriter 是 sstable 的写入器：按块写出，记录块索引。
type sstWriter struct {
	path    string
	file    *os.File
	level   int
	ks      Keyspace
	buf     []byte
	blocks  []sstBlock
	offset  int64
	entries int
	lastKey []byte
	minKey  []byte
	maxKey  []byte
	crc     uint32
	// allKeys 收集全部键，用于构造布隆过滤器。
	//
	// 注意：布隆过滤器必须覆盖**全部**键，不能只放块首键——
	// 只放块首键会让同一块内的其他键被误判为「不存在」，
	// 造成点查静默丢数据（布隆过滤器只能假阳性，假阴性是 bug）。
	allKeys [][]byte
	// noBloom 关闭布隆过滤器（消融实验用）。
	noBloom bool
}

// newSSTWriterOpt 创建 sstable 写入器，可选择不写布隆过滤器（消融实验用）。
func newSSTWriterOpt(path string, level int, ks Keyspace, noBloom bool) (*sstWriter, error) {
	// O_EXCL：文件名由 gen/层级/键空间/sstSeq 唯一确定，已存在说明 sstSeq
	// 恢复有误或发生命名冲突；绝不允许覆盖已加载的旧 SSTable（会读出截断记录）。
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	return &sstWriter{path: path, file: f, level: level, ks: ks, noBloom: noBloom, buf: make([]byte, 0, lsmBlockSize)}, nil
}

// add 追加一条记录（键必须严格递增）。
//
// tombstone 为 true 时 doc 可以为 nil（墓碑只承载「键被删」这一事实）。
func (w *sstWriter) add(key []byte, doc *Doc, tombstone bool) error {
	if w.lastKey != nil && compareBytes(w.lastKey, key) >= 0 {
		return errors.New("catalog: sstable keys must be strictly increasing")
	}
	var seq uint64
	if doc != nil {
		seq = doc.Seq
	}
	rec := make([]byte, 0, len(key)+64)
	rec = append(rec, byte(w.ks))
	flags := byte(0)
	if tombstone {
		flags |= sstFlagTombstone
	}
	rec = append(rec, flags)
	rec = appendUvarint(rec, seq)
	rec = appendUvarint(rec, uint64(len(key)))
	rec = append(rec, key...)
	var docBytes []byte
	if tombstone {
		// 墓碑也要写出完整 Doc（字段为空但 Seq 保留），
		// 这样记录长度与内容自洽，解码不会错位。
		td := &Doc{}
		if doc != nil {
			td.Seq = doc.Seq
		}
		docBytes = encodeDoc(td)
	} else {
		docBytes = encodeDoc(doc)
	}
	rec = appendUvarint(rec, uint64(len(docBytes)))
	rec = append(rec, docBytes...)

	if len(w.buf) > 0 && len(w.buf)+len(rec) > lsmBlockSize {
		w.flushBlock()
	}
	if len(w.buf) == 0 {
		w.blocks = append(w.blocks, sstBlock{firstKey: append([]byte(nil), key...)})
	}
	w.buf = append(w.buf, rec...)
	w.entries++
	w.allKeys = append(w.allKeys, append([]byte(nil), key...))
	if w.minKey == nil {
		w.minKey = append([]byte(nil), key...)
	}
	w.maxKey = append([]byte(nil), key...)
	w.lastKey = append([]byte(nil), key...)
	return nil
}

// flushBlock 把当前块写入文件并记录索引。
func (w *sstWriter) flushBlock() {
	if len(w.buf) == 0 {
		return
	}
	if _, err := w.file.Write(w.buf); err != nil {
		return
	}
	last := &w.blocks[len(w.blocks)-1]
	last.length = int64(len(w.buf))
	last.offset = w.offset
	w.offset += int64(len(w.buf))
	w.crc = crc32.Update(w.crc, castagnoli, w.buf)
	w.buf = w.buf[:0]
}

// finish 封口：写布隆过滤器、块索引与 footer，fsync 后关闭。
func (w *sstWriter) finish() (*sstable, error) {
	if len(w.buf) > 0 {
		if len(w.blocks) == 0 {
			w.blocks = append(w.blocks, sstBlock{})
		}
		w.flushBlock()
	}
	// 布隆过滤器覆盖**全部**键（布隆只能假阳性，假阴性会丢数据）。
	//
	// 消融实验（noBloom）下整段不写，bloomLen=0，
	// 读路径由 openSSTable 判定「无布隆段」而直接跳过过滤。
	var bloomBytes []byte
	if !w.noBloom {
		bf := newBloomFilter(w.entries)
		for _, k := range w.allKeys {
			bf.add(k)
		}
		bloomBytes = bf.serialize()
	}
	recordsLen := w.offset
	if len(bloomBytes) > 0 {
		if _, err := w.file.Write(bloomBytes); err != nil {
			w.file.Close()
			return nil, err
		}
	}
	bloomOff := recordsLen
	bloomLen := int64(len(bloomBytes))

	indexBytes := encodeSSTIndex(w.blocks)
	indexOff := recordsLen + bloomLen
	indexLen := int64(len(indexBytes))
	if _, err := w.file.Write(indexBytes); err != nil {
		w.file.Close()
		return nil, err
	}

	// footer：magic(4) entries(u64) ks(u8) bloomOff(u64) bloomLen(u64)
	//         indexOff(u64) indexLen(u64) crc(u32)
	var footer [4 + 8 + 1 + 8 + 8 + 8 + 8 + 4]byte
	copy(footer[0:4], sstMagic)
	binary.LittleEndian.PutUint64(footer[4:12], uint64(w.entries))
	footer[12] = byte(w.ks)
	binary.LittleEndian.PutUint64(footer[13:21], uint64(bloomOff))
	binary.LittleEndian.PutUint64(footer[21:29], uint64(bloomLen))
	binary.LittleEndian.PutUint64(footer[29:37], uint64(indexOff))
	binary.LittleEndian.PutUint64(footer[37:45], uint64(indexLen))
	binary.LittleEndian.PutUint32(footer[45:49], w.crc)
	if _, err := w.file.Write(footer[:]); err != nil {
		w.file.Close()
		return nil, err
	}
	if err := w.file.Sync(); err != nil {
		w.file.Close()
		return nil, err
	}
	if err := w.file.Close(); err != nil {
		return nil, err
	}
	return &sstable{
		path:     w.path,
		level:    w.level,
		ks:       w.ks,
		minKey:   w.minKey,
		maxKey:   w.maxKey,
		entries:  w.entries,
		blocks:   w.blocks,
		bloomOff: bloomOff,
		bloomLen: bloomLen,
		indexOff: indexOff,
		indexLen: indexLen,
		records:  recordsLen,
	}, nil
}

// abort 丢弃未完成的 sstable（写失败时清理）。
func (w *sstWriter) abort() {
	w.file.Close()
	_ = os.Remove(w.path)
}

// encodeSSTIndex 序列化块索引。
func encodeSSTIndex(blocks []sstBlock) []byte {
	buf := make([]byte, 0, 16+len(blocks)*48)
	var n [4]byte
	binary.LittleEndian.PutUint32(n[:], uint32(len(blocks)))
	buf = append(buf, n[:]...)
	for _, b := range blocks {
		var kl [2]byte
		binary.LittleEndian.PutUint16(kl[:], uint16(len(b.firstKey)))
		buf = append(buf, kl[:]...)
		buf = append(buf, b.firstKey...)
		var off [8]byte
		binary.LittleEndian.PutUint64(off[:], uint64(b.offset))
		buf = append(buf, off[:]...)
		var ln [8]byte
		binary.LittleEndian.PutUint64(ln[:], uint64(b.length))
		buf = append(buf, ln[:]...)
	}
	return buf
}

// decodeSSTIndex 反序列化块索引。
func decodeSSTIndex(data []byte) ([]sstBlock, error) {
	if len(data) < 4 {
		return nil, errors.New("catalog: sstable index truncated")
	}
	count := int(binary.LittleEndian.Uint32(data[0:4]))
	rest := data[4:]
	blocks := make([]sstBlock, 0, count)
	for i := 0; i < count; i++ {
		if len(rest) < 2 {
			return nil, errors.New("catalog: sstable index truncated")
		}
		kl := int(binary.LittleEndian.Uint16(rest[0:2]))
		rest = rest[2:]
		if len(rest) < kl+16 {
			return nil, errors.New("catalog: sstable index truncated")
		}
		key := append([]byte(nil), rest[:kl]...)
		rest = rest[kl:]
		off := int64(binary.LittleEndian.Uint64(rest[0:8]))
		rest = rest[8:]
		ln := int64(binary.LittleEndian.Uint64(rest[0:8]))
		rest = rest[8:]
		blocks = append(blocks, sstBlock{firstKey: key, offset: off, length: ln})
	}
	return blocks, nil
}

// openSSTable 打开一个 sstable，解析 footer、块索引与布隆过滤器。
//
// 启动恢复只按需读取 footer / index / bloom 和最后一个数据块，
// 不再 os.ReadFile 整文件 + 全量扫描记录求 maxKey：海量数据下后者会让
// 每次重启的耗时与索引总字节数线性增长。
func openSSTable(path string, level int) (*sstReader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	fail := func(err error) (*sstReader, error) {
		f.Close()
		return nil, err
	}
	info, err := f.Stat()
	if err != nil {
		return fail(err)
	}
	const footerLen = 4 + 8 + 1 + 8 + 8 + 8 + 8 + 4
	if info.Size() < footerLen {
		return fail(fmt.Errorf("catalog: sstable %s too short", path))
	}
	var foot [footerLen]byte
	if _, err := f.ReadAt(foot[:], info.Size()-footerLen); err != nil {
		return fail(err)
	}
	if !bytes.Equal(foot[0:4], sstMagic) {
		return fail(fmt.Errorf("catalog: sstable %s magic mismatch", path))
	}
	entries := int(binary.LittleEndian.Uint64(foot[4:12]))
	ks := Keyspace(foot[12])
	bloomOff := int64(binary.LittleEndian.Uint64(foot[13:21]))
	bloomLen := int64(binary.LittleEndian.Uint64(foot[21:29]))
	indexOff := int64(binary.LittleEndian.Uint64(foot[29:37]))
	indexLen := int64(binary.LittleEndian.Uint64(foot[37:45]))
	recordsLen := info.Size() - footerLen
	if bloomOff < 0 || bloomLen < 0 || indexOff < 0 || indexLen < 0 ||
		bloomOff > recordsLen || indexOff > recordsLen ||
		bloomLen > recordsLen-bloomOff || indexLen > recordsLen-indexOff {
		return fail(fmt.Errorf("catalog: sstable %s sections out of range", path))
	}
	indexBuf := make([]byte, indexLen)
	if _, err := f.ReadAt(indexBuf, indexOff); err != nil {
		return fail(err)
	}
	blocks, err := decodeSSTIndex(indexBuf)
	if err != nil {
		return fail(err)
	}
	var bf *bloomFilter
	if bloomLen > 0 {
		bloomBuf := make([]byte, bloomLen)
		if _, err := f.ReadAt(bloomBuf, bloomOff); err != nil {
			return fail(err)
		}
		bf, err = deserializeBloomFilter(bloomBuf)
		if err != nil {
			return fail(err)
		}
	}
	st := &sstable{path: path, level: level, ks: ks, entries: entries, blocks: blocks,
		bloomOff: bloomOff, bloomLen: bloomLen, indexOff: indexOff, indexLen: indexLen,
		// records 是**记录区**的长度（不含布隆段与索引段）。
		// 读盘定位只允许落在记录区内，否则会把布隆/索引字节当成记录解析。
		records: bloomOff}
	if len(blocks) > 0 {
		st.minKey = append([]byte(nil), blocks[0].firstKey...)
		// maxKey 只读最后一个数据块即可得到，无需扫描全部记录。
		lb := blocks[len(blocks)-1]
		if lb.length > 0 && lb.offset >= 0 && lb.offset <= bloomOff && lb.length <= bloomOff-lb.offset {
			buf := make([]byte, lb.length)
			if _, err := f.ReadAt(buf, lb.offset); err == nil {
				st.maxKey = lastKeyFromBlock(buf)
			}
		}
		if st.maxKey == nil {
			st.maxKey = append([]byte(nil), st.minKey...)
		}
	}
	return &sstReader{st: st, file: f, bloom: bf}, nil
}

// lastKeyFromBlock 从单个数据块中解析最后一条记录的 key（只扫描块内字节）。
func lastKeyFromBlock(buf []byte) []byte {
	var last []byte
	rest := buf
	for len(rest) > 0 {
		if len(rest) < 2 {
			break
		}
		rest = rest[2:]
		var err error
		if _, rest, err = consumeUvarint(rest); err != nil {
			break
		}
		var keyLen uint64
		if keyLen, rest, err = consumeUvarint(rest); err != nil {
			break
		}
		if uint64(len(rest)) < keyLen {
			break
		}
		last = rest[:keyLen]
		rest = rest[keyLen:]
		var docLen uint64
		if docLen, rest, err = consumeUvarint(rest); err != nil {
			break
		}
		if uint64(len(rest)) < docLen {
			break
		}
		rest = rest[docLen:]
	}
	return append([]byte(nil), last...)
}

// decodeSSTRecord 解码一条 sstable 记录。
// 返回键空间、键、文档、是否墓碑与消费字节数。
func decodeSSTRecord(data []byte) (ks Keyspace, key []byte, doc *Doc, tomb bool, n int, err error) {
	if len(data) < 2 {
		return 0, nil, nil, false, 0, errors.New("catalog: sstable record truncated")
	}
	ks = Keyspace(data[0])
	flags := data[1]
	tomb = flags&sstFlagTombstone != 0
	rest := data[2:]
	seq, rest, err := consumeUvarint(rest)
	if err != nil {
		return 0, nil, nil, false, 0, err
	}
	keyLen, rest, err := consumeUvarint(rest)
	if err != nil {
		return 0, nil, nil, false, 0, err
	}
	if uint64(len(rest)) < keyLen {
		return 0, nil, nil, false, 0, errors.New("catalog: sstable key truncated")
	}
	key = rest[:keyLen]
	rest = rest[keyLen:]
	docLen, rest, err := consumeUvarint(rest)
	if err != nil {
		return 0, nil, nil, false, 0, err
	}
	if uint64(len(rest)) < docLen {
		return 0, nil, nil, false, 0, errors.New("catalog: sstable doc truncated")
	}
	if tomb {
		doc, err = decodeTombstoneDoc(rest[:docLen])
	} else {
		doc, err = decodeDoc(rest[:docLen])
	}
	if err != nil {
		return 0, nil, nil, false, 0, err
	}
	// Seq 是记录的一部分（不在 Doc 编码里），恢复时必须还原：
	// promoteLatest 依赖它判断「哪个版本最后写入」。
	doc.Seq = seq
	// 消费长度 = 已解析的头部 + key + doc。
	n = 2 + uvarintLen(seq) + uvarintLen(keyLen) + int(keyLen) + uvarintLen(docLen) + int(docLen)
	return ks, key, doc, tomb, n, nil
}

// frozenTable 是一份已冻结、等待后台写盘的 memtable + 墓碑表快照。
//
// 冻结后不再写入：后台 flusher 只读它写 SSTable，写路径立即切到新 memtable，
// 读路径在 SSTable 发布前仍能通过 frozen 列表看到它。
type frozenTable struct {
	ks      Keyspace
	mem     *omap
	tomb    *omap
	name    string
	entries int
	done    chan struct{}
	err     error
}

// lsmStore 是 LSM 后端实现。
//
// 并发模型：mu 保护 memtable/frozen/levels 等结构状态；写路径（Upsert/Delete）
// 只在内存跳表和边界切换上持写锁；SSTable 编码 + fsync（flushKeyspace 的
// 磁盘部分）和 compaction 的文件读写都在锁外执行，只有发布结果时短暂持锁。
type lsmStore struct {
	dir             string
	cfg             Config
	gen             uint64
	mems            map[Keyspace]*omap          // 每个键空间一个活跃 memtable（跳表）
	tombs           map[Keyspace]*omap          // 每个键空间一个活跃墓碑表（跳表）
	frozen          map[Keyspace][]*frozenTable // 已冻结、尚未发布为 SST 的表（按冻结顺序，旧的在前）
	levels          [][]*sstReader              // 每层的 sstable 列表（按创建顺序，先老后新）
	compactionCount uint64
	bloomChecked    uint64
	bloomSkipped    uint64
	sstSeq          int

	// mu 保护上面所有结构字段；文件 I/O 不在锁内做。
	mu sync.RWMutex

	// 后台 flusher：单个 goroutine 按全局 FIFO 写冻结表，保证同键空间 L0 顺序。
	flushQueue     []*frozenTable
	flushInflight  *frozenTable
	flushCond      *sync.Cond
	flushStop      bool
	flusherStarted bool
	flushDone      chan struct{}
	flushErr       error

	// compactMu 串行化 compaction，避免 Engine 后台执行器与独立后端 fallback 并发合并。
	compactMu sync.Mutex

	// compactNotify 是异步执行器的唤醒回调（由 Engine 注入）。
	// 为 nil 时表示独立使用后端（测试/bench），调度会退化为同步执行。
	compactNotify func()
}

// newLSMStore 创建 LSM 后端。
func newLSMStore(cfg Config) (kvStore, error) {
	if cfg.Dir == "" {
		return nil, errors.New("catalog: dir required")
	}
	if err := os.MkdirAll(cfg.Dir, 0o755); err != nil {
		return nil, err
	}
	s := &lsmStore{dir: cfg.Dir, cfg: cfg, gen: cfg.Gen,
		mems:   map[Keyspace]*omap{},
		tombs:  map[Keyspace]*omap{},
		frozen: map[Keyspace][]*frozenTable{},
		levels: make([][]*sstReader, len(lsmLevelSizes))}
	s.flushCond = sync.NewCond(&s.mu)
	return s, nil
}

// ks 返回键空间句柄。
func (s *lsmStore) ks(k Keyspace) ksHandle { return &lsmKS{store: s, ks: k} }

// lsmKS 是单个键空间在 LSM 后端的句柄。
type lsmKS struct {
	store *lsmStore
	ks    Keyspace
}

// mem 返回该键空间的 memtable（不存在则创建）。
func (s *lsmStore) mem(k Keyspace) *omap {
	m, ok := s.mems[k]
	if !ok {
		m = newOmap()
		s.mems[k] = m
	}
	return m
}

// tomb 返回该键空间的墓碑表（不存在则创建）。
func (s *lsmStore) tomb(k Keyspace) *omap {
	m, ok := s.tombs[k]
	if !ok {
		m = newOmap()
		s.tombs[k] = m
	}
	return m
}

// writeMemTableSST 把一份 memtable + 墓碑表写成指定路径的 L0 SSTable。
// 只读不可变表，不访问 lsmStore 的结构字段，因此可以在不持锁时调用。
func writeMemTableSST(path string, ks Keyspace, m, tb *omap, noBloom bool) (*sstReader, error) {
	w, err := newSSTWriterOpt(path, 0, ks, noBloom)
	if err != nil {
		return nil, err
	}
	w.allKeys = make([][]byte, 0, m.Len()+tb.Len())
	// 墓碑与普通键都是有序跳表，直接双指针归并成一条严格递增的流。
	// 同一个键墓碑优先，避免被同键的普通值覆盖。
	mi := m.Seek(nil)
	ti := tb.Seek(nil)
	defer func() {
		mi.Release()
		ti.Release()
	}()
	for mi.Valid() || ti.Valid() {
		cmp := 0
		switch {
		case !mi.Valid():
			cmp = 1
		case !ti.Valid():
			cmp = -1
		default:
			cmp = compareBytes(mi.Key(), ti.Key())
		}
		switch {
		case cmp > 0:
			// 墓碑：带上 Seq，便于与更旧的值比较。
			// 墓碑的 Doc 内容为空，但它必须仍然是一个**可解码的完整 Doc**，
			// 否则记录长度与内容对不上，解码时会报 "doc truncated"。
			if err := w.add(ti.Key(), ti.Doc(), true); err != nil {
				w.abort()
				return nil, err
			}
			ti.Next()
		case cmp < 0:
			if err := w.add(mi.Key(), mi.Doc(), false); err != nil {
				w.abort()
				return nil, err
			}
			mi.Next()
		default:
			// 同一个键：墓碑优先，两条一起前进。
			if err := w.add(ti.Key(), ti.Doc(), true); err != nil {
				w.abort()
				return nil, err
			}
			mi.Next()
			ti.Next()
		}
	}
	st, err := w.finish()
	if err != nil {
		w.abort()
		return nil, err
	}
	r, err := openSSTable(st.path, 0)
	if err != nil {
		_ = os.Remove(st.path)
		return nil, err
	}
	return r, nil
}

// flushKeyspaceLocked 在持有 s.mu 写锁时把活跃 memtable 同步刷成 L0。
// 显式 Flush（快照/重建）与测试走这里；自动阈值路径走 freezeKeyspaceLocked。
func (s *lsmStore) flushKeyspaceLocked(k Keyspace) error {
	m, ok := s.mems[k]
	if !ok {
		return nil
	}
	tb := s.tombs[k]
	if m.Len() == 0 && tb.Len() == 0 {
		return nil
	}
	entries := m.Len() + tb.Len()
	flushStart := time.Now()
	defer func() {
		observeBackend("flush", k.String(), time.Since(flushStart))
		addBackendCount("flush", k.String(), "writes", uint64(entries))
	}()
	name := fmt.Sprintf("sst-%d-l0-%s-%06d.sst", s.gen, k.String(), s.sstSeq)
	s.sstSeq++
	r, err := writeMemTableSST(filepath.Join(s.dir, name), k, m, tb, s.cfg.NoBloom)
	if err != nil {
		return err
	}
	s.levels[0] = append(s.levels[0], r)
	s.mems[k] = newOmap()
	s.tombs[k] = newOmap()
	return nil
}

// flushAllLocked 把全部活跃键空间同步刷盘（调用方持有 s.mu 写锁）。
func (s *lsmStore) flushAllLocked() error {
	for k := range s.mems {
		if err := s.flushKeyspaceLocked(k); err != nil {
			return err
		}
	}
	for k := range s.tombs {
		if err := s.flushKeyspaceLocked(k); err != nil {
			return err
		}
	}
	return nil
}

// freezeKeyspaceLocked 把活跃 memtable/墓碑表切换为冻结表并交给后台 flusher。
// 写路径只做内存指针切换，不等待磁盘编码与 fsync。
func (s *lsmStore) freezeKeyspaceLocked(k Keyspace) {
	m := s.mem(k)
	tb := s.tomb(k)
	if m.Len() == 0 && tb.Len() == 0 {
		return
	}
	name := fmt.Sprintf("sst-%d-l0-%s-%06d.sst", s.gen, k.String(), s.sstSeq)
	s.sstSeq++
	ft := &frozenTable{
		ks: k, mem: m, tomb: tb, name: name,
		entries: m.Len() + tb.Len(),
		done:    make(chan struct{}),
	}
	s.frozen[k] = append(s.frozen[k], ft)
	s.mems[k] = newOmap()
	s.tombs[k] = newOmap()
	s.flushQueue = append(s.flushQueue, ft)
	s.startFlusherLocked()
	s.flushCond.Signal()
}

// startFlusherLocked 惰性启动后台 flusher（调用方持有 s.mu 写锁）。
func (s *lsmStore) startFlusherLocked() {
	if s.flusherStarted {
		return
	}
	s.flusherStarted = true
	s.flushDone = make(chan struct{})
	go s.flushLoop()
}

// removeFrozenLocked 从可见冻结列表中摘除已发布的表（调用方持有写锁）。
func (s *lsmStore) removeFrozenLocked(ft *frozenTable) {
	list := s.frozen[ft.ks]
	for i, f := range list {
		if f == ft {
			list = append(list[:i], list[i+1:]...)
			break
		}
	}
	if len(list) == 0 {
		delete(s.frozen, ft.ks)
	} else {
		s.frozen[ft.ks] = list
	}
}

// flushLoop 是后台 flusher：单线程按 FIFO 把冻结表编码为 L0 SSTable。
// 编码 + fsync 在锁外完成，发布时短暂持锁；这样同一键空间的 L0 文件顺序
// 与冻结顺序一致，同时不会阻塞前台写路径。
func (s *lsmStore) flushLoop() {
	defer close(s.flushDone)
	for {
		s.mu.Lock()
		for len(s.flushQueue) == 0 && !s.flushStop {
			s.flushCond.Wait()
		}
		if s.flushStop {
			s.mu.Unlock()
			return
		}
		job := s.flushQueue[0]
		s.flushQueue = s.flushQueue[1:]
		s.flushInflight = job
		s.mu.Unlock()

		flushStart := time.Now()
		r, err := writeMemTableSST(filepath.Join(s.dir, job.name), job.ks, job.mem, job.tomb, s.cfg.NoBloom)
		observeBackend("flush", job.ks.String(), time.Since(flushStart))
		addBackendCount("flush", job.ks.String(), "writes", uint64(job.entries))

		s.mu.Lock()
		if err == nil {
			// 同一把锁内发布 SST 并摘除冻结表：读路径要么看到冻结表、
			// 要么看到 SSTable，不会同时看到两份或都看不到。
			s.levels[0] = append(s.levels[0], r)
			s.removeFrozenLocked(job)
		} else {
			job.err = err
			if s.flushErr == nil {
				s.flushErr = err
			}
		}
		s.flushInflight = nil
		close(job.done)
		s.flushCond.Broadcast()
		s.mu.Unlock()

		if err == nil {
			if cerr := s.scheduleCompaction(); cerr != nil {
				s.mu.Lock()
				if s.flushErr == nil {
					s.flushErr = cerr
				}
				s.mu.Unlock()
			}
		}
	}
}

// waitFrozenFlushes 等待后台 flusher 处理完所有已排队冻结表。
func (s *lsmStore) waitFrozenFlushes() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for len(s.flushQueue) > 0 || s.flushInflight != nil {
		s.flushCond.Wait()
	}
	return s.flushErr
}

// needsCompaction 检查是否有「层 × 键空间」的 SSTable 数超过阈值。
//
// 只做判定、不修改状态；与 compactOnce 共同构成「调度判定 / 执行」的分离。
// 注意必须按键空间分别计数：不同键空间共用一个层，若只看层文件总数，
// 多个键空间各自未超阈值时会被误判为需要合并，合并却无事可做。
func (s *lsmStore) needsCompaction() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.needsCompactionLocked()
}

func (s *lsmStore) needsCompactionLocked() bool {
	for li := 0; li < len(lsmLevelSizes)-1 && li < len(s.levels); li++ {
		limit := lsmLevelSizes[li]
		if len(s.levels[li]) <= limit {
			continue
		}
		counts := map[Keyspace]int{}
		for _, r := range s.levels[li] {
			counts[r.st.ks]++
			if counts[r.st.ks] > limit {
				return true
			}
		}
	}
	return false
}

// compactOnce 执行一次合并：找到第一组超阈值的（层，键空间），
// 把该键空间多出的文件合并到下一层。返回是否实际执行了合并。
//
// 合并语义与真实 LSM 一致：同键取**较新**的一份（层号小的优先），
// 因此合并不会丢数据；被合并的旧文件删除。
func (s *lsmStore) compactOnce() (bool, error) {
	s.compactMu.Lock()
	defer s.compactMu.Unlock()

	// 选文件 + 预留文件名序号只需短暂持锁；读旧文件、合并编码、写新文件
	// 都在锁外进行，避免 compaction 阻塞前台 memtable 写入。
	s.mu.Lock()
	li, ks, merge, ok := s.pickCompactionLocked()
	if !ok {
		s.mu.Unlock()
		return false, nil
	}
	name := fmt.Sprintf("sst-%d-l%d-%s-%06d.sst", s.gen, li+1, ks.String(), s.sstSeq)
	s.sstSeq++
	s.mu.Unlock()

	r, err := s.mergeSSTs(li, ks, name, merge)
	if err != nil {
		return false, err
	}

	s.mu.Lock()
	keep := make(map[*sstReader]bool, len(merge))
	for _, old := range merge {
		keep[old] = true
	}
	rest := make([]*sstReader, 0, len(s.levels[li]))
	for _, old := range s.levels[li] {
		if !keep[old] {
			rest = append(rest, old)
		}
	}
	s.levels[li] = rest
	for len(s.levels) <= li+1 {
		s.levels = append(s.levels, nil)
	}
	s.levels[li+1] = append(s.levels[li+1], r)
	for _, old := range merge {
		old.file.Close()
		_ = os.Remove(old.st.path)
	}
	s.compactionCount++
	s.mu.Unlock()
	return true, nil
}

// pickCompactionLocked 选择第一组超阈值的（层，键空间）及其待合并文件。
// 调用方持有 s.mu 写锁。
func (s *lsmStore) pickCompactionLocked() (li int, ks Keyspace, merge []*sstReader, ok bool) {
	for li = 0; li < len(lsmLevelSizes)-1 && li < len(s.levels); li++ {
		limit := lsmLevelSizes[li]
		if len(s.levels[li]) <= limit {
			continue
		}
		counts := map[Keyspace]int{}
		for _, r := range s.levels[li] {
			counts[r.st.ks]++
		}
		// 只合并**同一键空间**的文件：不同键空间共用一层，按键空间分组。
		// 合并该键空间在该层的全部文件，才能真正减少文件数；
		// 若只把超出阈值的那几个文件搬到下一层，文件总数不会下降，
		// 每次点查都要扫描的文件数会随写入量线性增长，apply 延迟持续上升。
		for _, ks := range s.keyspacesInLevel(li) {
			if counts[ks] <= lsmLevelSizes[li] {
				continue
			}
			picked := make([]*sstReader, 0, counts[ks])
			for _, r := range s.levels[li] {
				if r.st.ks == ks {
					picked = append(picked, r)
				}
			}
			return li, ks, picked, true
		}
	}
	return 0, 0, nil, false
}

// drainCompaction 连续执行合并，直到所有层都回到阈值内。
func (s *lsmStore) drainCompaction() error {
	for s.needsCompaction() {
		did, err := s.compactOnce()
		if err != nil {
			return err
		}
		if !did {
			return nil
		}
	}
	return nil
}

// scheduleCompaction 是 compaction 的调度入口：只检查阈值并投递请求。
//
// 有异步执行器（Engine 的 compactLoop）时只发信号后立即返回，真正合并
// 在后台线程拿锁执行；独立使用后端（测试/bench）没有执行器时退化为同步
// 执行，保持既有调用语义。
func (s *lsmStore) scheduleCompaction() error {
	if !s.needsCompaction() {
		return nil
	}
	if s.compactNotify != nil {
		s.compactNotify()
		return nil
	}
	return s.drainCompaction()
}

// setCompactNotify 注入异步执行器的唤醒回调。
func (s *lsmStore) setCompactNotify(fn func()) { s.compactNotify = fn }

// files 返回当前各层 SSTable 的相对文件名清单。
func (s *lsmStore) files() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.filesLocked()
}

func (s *lsmStore) filesLocked() []string {
	total := 0
	for li := range s.levels {
		total += len(s.levels[li])
	}
	files := make([]string, 0, total)
	for li := range s.levels {
		for _, r := range s.levels[li] {
			files = append(files, filepath.Base(r.st.path))
		}
	}
	return files
}

// keyspacesInLevel 返回某层里出现的所有键空间（调用方持有 s.mu）。
func (s *lsmStore) keyspacesInLevel(li int) []Keyspace {
	seen := map[Keyspace]bool{}
	out := make([]Keyspace, 0, len(s.levels[li]))
	for _, r := range s.levels[li] {
		if !seen[r.st.ks] {
			seen[r.st.ks] = true
			out = append(out, r.st.ks)
		}
	}
	return out
}

// mergeSSTs 把同键空间的一组 SSTable 合并写成下一层的新文件。
// 只读不可变文件，不修改 s 的结构，可在不持锁时调用。
func (s *lsmStore) mergeSSTs(li int, ks Keyspace, name string, merge []*sstReader) (*sstReader, error) {
	type kv struct {
		key  []byte
		doc  *Doc
		tomb bool
	}
	totalEntries := 0
	for _, r := range merge {
		totalEntries += r.st.entries
	}
	all := make([]kv, 0, totalEntries)
	// 倒序收集（新文件在后 → 同键时新文件先出现 → 去重保留新的）。
	for fi := len(merge) - 1; fi >= 0; fi-- {
		r := merge[fi]
		data, err := os.ReadFile(r.st.path)
		if err != nil {
			return nil, err
		}
		rest := data[:r.st.records]
		for len(rest) > 0 {
			_, k, doc, tomb, n, err := decodeSSTRecord(rest)
			if err != nil {
				return nil, fmt.Errorf("catalog: decode %s for compaction: %w", r.st.path, err)
			}
			all = append(all, kv{key: k, doc: doc, tomb: tomb})
			rest = rest[n:]
		}
	}
	// 按键排序（稳定）：同键保持收集顺序（新 → 旧）。
	sort.SliceStable(all, func(i, j int) bool {
		return compareBytes(all[i].key, all[j].key) < 0
	})
	// 去重：同键保留第一个（新）。
	dedup := make([]kv, 0, len(all))
	for i, e := range all {
		if i > 0 && compareBytes(all[i-1].key, e.key) == 0 {
			continue
		}
		dedup = append(dedup, e)
	}
	w, err := newSSTWriterOpt(filepath.Join(s.dir, name), li+1, ks, s.cfg.NoBloom)
	if err != nil {
		return nil, err
	}
	w.allKeys = make([][]byte, 0, len(dedup))
	for _, e := range dedup {
		if err := w.add(e.key, e.doc, e.tomb); err != nil {
			w.abort()
			return nil, err
		}
	}
	st, err := w.finish()
	if err != nil {
		w.abort()
		return nil, err
	}
	r, err := openSSTable(st.path, li+1)
	if err != nil {
		_ = os.Remove(st.path)
		return nil, err
	}
	return r, nil
}

// Flush 把所有 memtable 刷盘，返回已持久化的文件清单。
// 先等待后台 flusher 处理完已冻结的表，再把活跃 memtable 同步刷盘，
// 最后触发一次 compaction 调度（有后台执行器时只发信号）。
func (s *lsmStore) Flush() ([]string, error) {
	if err := s.waitFrozenFlushes(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	if err := s.flushAllLocked(); err != nil {
		s.mu.Unlock()
		return nil, err
	}
	s.mu.Unlock()
	if err := s.scheduleCompaction(); err != nil {
		return nil, err
	}
	s.mu.RLock()
	files := s.filesLocked()
	s.mu.RUnlock()
	return files, nil
}

// Recover 从磁盘恢复：按 MANIFEST 给出的文件清单加载 sstable。
func (s *lsmStore) Recover(files []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	maxSSTSeq := -1
	seen := map[string]struct{}{}
	for _, name := range files {
		if !strings.HasPrefix(name, "sst-") || !strings.HasSuffix(name, ".sst") {
			continue
		}
		// 旧 MANIFEST 可能重复列出同一文件；去重避免重复加载与清单膨胀。
		if _, ok := seen[name]; ok {
			continue
		}
		seen[name] = struct{}{}
		// 文件名：sst-<gen>-l<level>-<ks>-<seq>.sst
		parts := strings.Split(name, "-")
		if len(parts) < 5 || !strings.HasPrefix(parts[2], "l") {
			return fmt.Errorf("catalog: invalid sst filename %q", name)
		}
		level, err := strconv.Atoi(parts[2][1:])
		if err != nil {
			return err
		}
		// 恢复 sstSeq：新进程必须从已存在文件名最大序号之后继续编号，
		// 否则首次 flush/compaction 会覆盖恢复出来的旧 SSTable 文件。
		if seqStr := strings.TrimSuffix(parts[len(parts)-1], ".sst"); seqStr != "" {
			if seq, err := strconv.Atoi(seqStr); err == nil && seq > maxSSTSeq {
				maxSSTSeq = seq
			}
		}
		r, err := openSSTable(filepath.Join(s.dir, name), level)
		if err != nil {
			return err
		}
		for len(s.levels) <= level {
			s.levels = append(s.levels, nil)
		}
		s.levels[level] = append(s.levels[level], r)
	}
	if maxSSTSeq+1 > s.sstSeq {
		s.sstSeq = maxSSTSeq + 1
	}
	return nil
}

// purgeOldFiles 删除目录里**非本代**的 sstable 文件。
//
// 只能在句柄全部释放后调用（换代收尾）：被占用的文件删不掉，
// 残留的旧代文件会污染下一代。
func (s *lsmStore) purgeOldFiles() {
	s.mu.Lock()
	defer s.mu.Unlock()
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return
	}
	prefix := fmt.Sprintf("sst-%d-", s.gen)
	for _, e := range entries {
		name := e.Name()
		if !strings.HasPrefix(name, "sst-") || !strings.HasSuffix(name, ".sst") {
			continue
		}
		if strings.HasPrefix(name, prefix) {
			continue // 本代文件保留
		}
		_ = os.Remove(filepath.Join(s.dir, name))
	}
}

// Reset 清空后端内存态并切换到新代（gen）。
func (s *lsmStore) Reset(gen uint64) error {
	for li := range s.levels {
		for _, r := range s.levels[li] {
			_ = r.file.Close()
		}
		s.levels[li] = nil
	}
	s.gen = gen
	s.mems = map[Keyspace]*omap{}
	s.tombs = map[Keyspace]*omap{}
	s.compactionCount = 0
	s.sstSeq = 0
	return nil
}

// Close 关闭后端。
func (s *lsmStore) Close() error {
	for li := range s.levels {
		for _, r := range s.levels[li] {
			r.file.Close()
		}
	}
	return nil
}

// Stats 返回后端状态摘要。
func (s *lsmStore) Stats() StoreStats {
	st := StoreStats{
		Levels:       len(s.levels),
		Compactions:  s.compactionCount,
		BloomChecked: s.bloomChecked,
		BloomSkipped: s.bloomSkipped,
	}
	for li := range s.levels {
		st.Files += len(s.levels[li])
		for _, r := range s.levels[li] {
			st.Keys += r.st.entries
		}
	}
	for _, m := range s.mems {
		st.Keys += m.Len()
	}
	st.DiskBytes = dirSize(s.dir)
	return st
}

// Get 点查：memtable 优先（最新），再逐层查 SSTable（层号小者更新）。
func (h *lsmKS) Get(key []byte) (*Doc, bool) {
	start := time.Now()
	defer func() { observeBackend("get", h.ks.String(), time.Since(start)) }()
	s := h.store
	s.mu.RLock()
	defer s.mu.RUnlock()
	if m := s.mems[h.ks]; m != nil {
		if d, ok := m.Get(key); ok {
			return d, true
		}
	}
	// 墓碑命中：键已被删除。
	//
	// 但必须校验墓碑比候选值「新」：墓碑表与 memtable 是两个独立的表，
	// 写入时通过「删除墓碑」来取消遮蔽（见 Upsert）。若某条路径漏了取消
	// （例如墓碑已刷盘、而更新还在 memtable），就会出现「旧墓碑遮蔽新值」。
	// 这里用 Seq 比较：墓碑的 Seq 小于候选值的 Seq 时，墓碑无效。
	var tomb *Doc
	var hasTomb bool
	if tb := s.tombs[h.ks]; tb != nil {
		tomb, hasTomb = tb.Get(key)
	}
	// 已冻结但尚未发布为 SST 的表：从新到旧检查，保证 flush 期间数据可见。
	frozen := s.frozen[h.ks]
	for i := len(frozen) - 1; i >= 0; i-- {
		ft := frozen[i]
		if d, ok := ft.mem.Get(key); ok {
			if hasTomb && tomb != nil && tomb.Seq > d.Seq {
				return nil, false
			}
			return d, true
		}
		if td, ok := ft.tomb.Get(key); ok {
			if !hasTomb || (td != nil && (tomb == nil || td.Seq > tomb.Seq)) {
				tomb, hasTomb = td, true
			}
		}
	}
	for li := range s.levels {
		// 同层内后写的文件更新，故倒序（新的先查）。
		files := s.levels[li]
		for fi := len(files) - 1; fi >= 0; fi-- {
			r := files[fi]
			if r.st.ks != h.ks {
				continue
			}
			if r.st.minKey != nil && compareBytes(r.st.minKey, key) > 0 {
				continue
			}
			if r.st.maxKey != nil && compareBytes(r.st.maxKey, key) < 0 {
				continue
			}
			// 布隆过滤器：判定「一定不存在」则跳过整个文件的查找。
			if r.bloom != nil {
				s.bloomChecked++
				if !r.bloom.mayContain(key) {
					s.bloomSkipped++
					continue
				}
			}
			d, tombInFile, ok := r.get(key)
			if !ok {
				continue
			}
			if tombInFile {
				// 文件内墓碑：若内存墓碑不比它新，它就是当前状态。
				if hasTomb && tomb != nil && tomb.Seq > d.Seq {
					continue
				}
				return nil, false
			}
			// 内存墓碑比候选值新 → 键已删除。
			if hasTomb && tomb != nil && tomb.Seq > d.Seq {
				return nil, false
			}
			return d, true
		}
	}
	return nil, false
}

// get 在单个 sstable 中查找键（按块索引定位，只读相关块）。
func (r *sstReader) get(key []byte) (*Doc, bool, bool) {
	bi := r.findBlock(key)
	if bi < 0 {
		return nil, false, false
	}
	for i := bi; i < len(r.st.blocks); i++ {
		blk := r.st.blocks[i]
		data, err := r.readBlock(blk)
		if err != nil {
			return nil, false, false
		}
		rest := data
		for len(rest) > 0 {
			_, k, doc, tomb, n, err := decodeSSTRecord(rest)
			if err != nil {
				break
			}
			cmp := compareBytes(k, key)
			if cmp == 0 {
				return doc, tomb, true
			}
			if cmp > 0 {
				return nil, false, false
			}
			rest = rest[n:]
		}
	}
	return nil, false, false
}

// findBlock 用块索引二分定位第一个可能包含 key 的块。
func (r *sstReader) findBlock(key []byte) int {
	idx := sort.Search(len(r.st.blocks), func(i int) bool {
		return compareBytes(r.st.blocks[i].firstKey, key) > 0
	})
	return idx - 1
}

// readBlock 读取一个块的数据。
func (r *sstReader) readBlock(b sstBlock) ([]byte, error) {
	buf := make([]byte, b.length)
	if _, err := r.file.ReadAt(buf, b.offset); err != nil {
		return nil, err
	}
	return buf, nil
}

// Upsert 写入 memtable；超过阈值只冻结当前 memtable 并交给后台 flusher，
// 写路径不等待 SST 编码与 fsync。
func (h *lsmKS) Upsert(key []byte, doc *Doc) (*Doc, bool) {
	start := time.Now()
	s := h.store
	s.mu.Lock()
	m := s.mem(h.ks)
	old, existed := m.Upsert(key, doc)
	// 写入即取消该键的墓碑（重新写入的键不该被旧墓碑遮蔽）。
	s.tomb(h.ks).Delete(key)
	// upsert 只统计内存跳表修改成本；刷盘在后台 flusher 中单独记 op=flush。
	upsertDur := time.Since(start)
	if m.Len() >= lsmMemtableMax {
		s.freezeKeyspaceLocked(h.ks)
	}
	s.mu.Unlock()
	observeBackend("upsert", h.ks.String(), upsertDur)
	return old, existed
}

// Delete 删除：LSM 写墓碑而非物理删除。
func (h *lsmKS) Delete(key []byte) (*Doc, bool) {
	start := time.Now()
	s := h.store
	s.mu.Lock()
	m := s.mem(h.ks)
	old, existed := m.Get(key)
	m.Delete(key)
	// 墓碑：键 → 带 Seq 的空 Doc（Seq 用于与更旧的值比较）。
	s.tomb(h.ks).Upsert(key, &Doc{Seq: oldSeq(old)})
	deleteDur := time.Since(start)
	if m.Len()+s.tomb(h.ks).Len() >= lsmMemtableMax {
		s.freezeKeyspaceLocked(h.ks)
	}
	s.mu.Unlock()
	observeBackend("delete", h.ks.String(), deleteDur)
	return old, existed
}

// oldSeq 返回被删文档的 Seq（不存在时返回 0）。
func oldSeq(d *Doc) uint64 {
	if d == nil {
		return 0
	}
	return d.Seq
}

// Len 返回该键空间的条目数。
func (h *lsmKS) Len() int {
	start := time.Now()
	defer func() { observeBackend("len", h.ks.String(), time.Since(start)) }()
	s := h.store
	s.mu.RLock()
	defer s.mu.RUnlock()
	n := 0
	if m := s.mems[h.ks]; m != nil {
		n += m.Len()
	}
	for _, ft := range s.frozen[h.ks] {
		n += ft.mem.Len()
	}
	for li := range s.levels {
		for _, r := range s.levels[li] {
			if r.st.ks == h.ks {
				n += r.st.entries
			}
		}
	}
	return n
}

// Seek 返回第一个 >= start 的迭代器（活跃 memtable、冻结表与多层 SSTable 归并）。
func (h *lsmKS) Seek(start []byte) iterator {
	t0 := time.Now()
	defer func() { observeBackend("seek", h.ks.String(), time.Since(t0)) }()
	s := h.store
	it := &lsmIter{store: s, ks: h.ks, start: start}
	s.mu.RLock()
	memCap := 2 + 2*len(s.frozen[h.ks])
	srcCap := 0
	for li := range s.levels {
		for _, r := range s.levels[li] {
			if r.st.ks == h.ks {
				srcCap++
			}
		}
	}
	it.memSrcs = make([]lsmMemSrc, 0, memCap)
	it.srcs = make([]lsmSrc, 0, srcCap)
	// 活跃 memtable/墓碑：最新层，order 最大。
	if m := s.mems[h.ks]; m != nil {
		it.addMemSrc(m, false, 1<<30, start)
	}
	if tb := s.tombs[h.ks]; tb != nil {
		it.addMemSrc(tb, true, 1<<30, start)
	}
	// 已冻结但尚未发布为 SST 的表：越新的冻结表 order 越大。
	order := (1 << 30) - 1
	for i := len(s.frozen[h.ks]) - 1; i >= 0; i-- {
		ft := s.frozen[h.ks][i]
		it.addMemSrc(ft.mem, false, order, start)
		it.addMemSrc(ft.tomb, true, order, start)
		order--
	}
	// 各 SSTable 来源：层号越小越新。
	ord := 0
	for li := range s.levels {
		for _, r := range s.levels[li] {
			if r.st.ks != h.ks {
				continue
			}
			it.srcs = append(it.srcs, lsmSrc{r: r, level: li, order: ord})
			ord++
		}
	}
	s.mu.RUnlock()
	// 定位每个 SSTable 来源的起始记录。
	for i := range it.srcs {
		it.srcs[i].init(start)
	}
	it.advance()
	return it
}

// lsmMemSrc 是内存表来源（活跃或冻结 memtable / 墓碑表）。
type lsmMemSrc struct {
	iter  iterator
	key   []byte
	tomb  bool
	order int
	cand  lsmCand
}

func (m *lsmMemSrc) sync() {
	if m.iter != nil && m.iter.Valid() {
		m.key = m.iter.Key()
		return
	}
	m.key = nil
}

func (it *lsmIter) addMemSrc(m *omap, tomb bool, order int, start []byte) {
	src := lsmMemSrc{iter: m.Seek(start), tomb: tomb, order: order}
	src.sync()
	it.memSrcs = append(it.memSrcs, src)
}

// lsmIter 是跨内存表与多层 SSTable 的归并迭代器。
//
// 归并规则：键最小者胜出；同键时层号小（更新）者优先，
// 同一层内 order 大（更新）者优先，墓碑优先于同键普通值。
// 墓碑条目胜出时该键被跳过（键已删除，不应出现在结果里）。
type lsmIter struct {
	store   *lsmStore
	ks      Keyspace
	memSrcs []lsmMemSrc
	srcs    []lsmSrc
	start   []byte
	cur     *lsmCand
	done    bool
}

// lsmSrc 是单个 SSTable 来源的游标：缓存当前块的字节与解码位置。
//
// 每次 Next 都重新 ReadAt 当前块、并从块首重新解码到目标记录的话，
// 扫描 N 条记录会退化成 O(N * 块内条目) 的解码 + N 次系统调用；
// 这里把当前块和解码偏移保存在游标里，顺序前进时每条记录只解码一次。
type lsmSrc struct {
	r        *sstReader
	level    int
	order    int
	cur      *lsmCand
	blockIdx int
	block    []byte
	pos      int
	done     bool
}

// lsmCand 是某个来源的当前候选记录。
type lsmCand struct {
	key  []byte
	doc  *Doc
	tomb bool
	// level 是所在层号（-1 表示 memtable/墓碑表），越小越新。
	level int
	// order 是来源序号，同层内越大越新。
	order int
}

// Valid 报告迭代器是否还有元素。
func (it *lsmIter) Valid() bool { return !it.done && it.cur != nil }

// Next 前进到下一条。
func (it *lsmIter) Next() {
	start := time.Now()
	it.advance()
	observeBackend("next", it.ks.String(), time.Since(start))
}

// Key 返回当前键。
func (it *lsmIter) Key() []byte {
	if it.cur == nil {
		return nil
	}
	return it.cur.key
}

// Doc 返回当前文档。
func (it *lsmIter) Doc() *Doc {
	if it.cur == nil {
		return nil
	}
	return it.cur.doc
}

// Release 释放迭代器。
func (it *lsmIter) Release() { it.done = true; it.cur = nil }

// advance 选出下一个应返回的记录并推进各来源。
//
// 墓碑胜出时跳过该键继续找下一条（被删除的键不出现在结果里）。
func (it *lsmIter) advance() {
	for {
		best := it.pick()
		if best == nil {
			it.cur = nil
			it.done = true
			return
		}
		it.consume(best.key)
		if best.tomb {
			// 墓碑：该键已删除，继续找下一条。
			continue
		}
		// 直接用 pick 出来的候选：它的 doc 是在 consume 之前取的，
		// consume 会推进各来源的游标，事后再去取就取到下一条了。
		it.cur = best
		return
	}
}

// pick 从各来源选出当前应返回的候选。
func (it *lsmIter) pick() *lsmCand {
	var best *lsmCand
	for i := range it.memSrcs {
		src := &it.memSrcs[i]
		if src.key == nil {
			continue
		}
		src.cand = lsmCand{key: src.key, doc: src.iter.Doc(), tomb: src.tomb, level: -1, order: src.order}
		if betterCand(&src.cand, best) {
			best = &src.cand
		}
	}
	for i := range it.srcs {
		c := it.srcs[i].cur
		if c != nil && betterCand(c, best) {
			best = c
		}
	}
	return best
}

// betterCand 判断 c 是否应优先于 best：键小者胜；同键时更新层/更新来源优先，
// 同一层内墓碑优先于普通值。
func betterCand(c, best *lsmCand) bool {
	if best == nil {
		return true
	}
	cmp := compareBytes(c.key, best.key)
	if cmp != 0 {
		return cmp < 0
	}
	if c.level != best.level {
		return c.level < best.level
	}
	if c.order != best.order {
		return c.order > best.order
	}
	return c.tomb && !best.tomb
}

// consume 消费掉所有来源中等于 key 的条目。
func (it *lsmIter) consume(key []byte) {
	for i := range it.memSrcs {
		src := &it.memSrcs[i]
		if src.key != nil && compareBytes(src.key, key) == 0 {
			src.iter.Next()
			src.sync()
		}
	}
	for i := range it.srcs {
		c := it.srcs[i].cur
		if c != nil && compareBytes(c.key, key) == 0 {
			it.srcs[i].advance(key, true)
		}
	}
}

// init 定位到第一个 >= start 的记录：按块索引二分找到起始块后读取一次。
func (s *lsmSrc) init(start []byte) {
	// 起点已经超过文件最大键，整个文件无需参与归并。
	if start != nil && s.r.st.maxKey != nil && compareBytes(start, s.r.st.maxKey) > 0 {
		s.done = true
		return
	}
	bi := s.r.findBlock(start)
	if bi < 0 {
		bi = 0
	}
	if !s.loadBlock(bi) {
		return
	}
	s.advance(start, false)
}

// loadBlock 把第 bi 块读入游标缓存；失败或越界即标记来源耗尽。
func (s *lsmSrc) loadBlock(bi int) bool {
	if bi < 0 || bi >= len(s.r.st.blocks) {
		s.done = true
		s.cur = nil
		return false
	}
	data, err := s.r.readBlock(s.r.st.blocks[bi])
	if err != nil {
		s.done = true
		s.cur = nil
		return false
	}
	s.blockIdx = bi
	s.block = data
	s.pos = 0
	return true
}

// advance 从当前块位置解码下一条满足 (minKey, strict) 的记录。
//
// strict=false 时取 >= minKey 的第一条（初始化 Seek）；
// strict=true 时取 > minKey 的第一条（消费当前键后前进）。
// 当前块读完后按块号顺序加载下一块，不再回退或重复解码。
func (s *lsmSrc) advance(minKey []byte, strict bool) {
	if s.done {
		return
	}
	for {
		if s.pos >= len(s.block) {
			if !s.loadBlock(s.blockIdx + 1) {
				return
			}
		}
		_, k, doc, tomb, n, err := decodeSSTRecord(s.block[s.pos:])
		if err != nil || n <= 0 {
			s.done = true
			s.cur = nil
			return
		}
		s.pos += n
		if minKey != nil {
			cmp := compareBytes(k, minKey)
			if cmp < 0 || (strict && cmp == 0) {
				continue
			}
		}
		s.cur = &lsmCand{key: k, doc: doc, tomb: tomb, level: s.level, order: s.order}
		return
	}
}

// compareBytes 比较两个字节序切片。
func compareBytes(a, b []byte) int { return bytes.Compare(a, b) }
