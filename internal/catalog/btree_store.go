package catalog

import (
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// B+ 树后端：页式磁盘存储 + 页缓存 + checkpoint。
//
// 这是「SQL 数据库路线」的存储引擎结构，与 LSM 后端形成引擎级对照：
//
//	LSM 后端                      B+ 树后端（本文件）
//	---------------------------  --------------------------------------------
//	memtable（跳表）              页缓存（固定页数的内存页）
//	SSTable（不可变有序文件）      页文件（可原地更新的有序记录）
//	compaction（层间归并）        页分裂 / 页合并
//	布隆过滤器（跳过文件查找）     页内二分查找（无需额外过滤器）
//	顺序追加写                    随机原地更新
//
// ## 结构：页链 + 区间索引
//
// 键空间的所有键按字节序排成一条**页链**（page chain）：
//
//	page0 < page1 < page2 < ... < pageN
//
//   - 每页内部有序（页内二分查找）；
//   - 页与页之间不重叠（page_i 的所有键 < page_{i+1} 的所有键）；
//   - 顶层维护一个**页目录**（每页的首键 + 页号），用于 O(log N) 定位起始页。
//
// 页目录常驻内存（真实数据库的「索引页」角色），页数据在页缓存里，
// 超出缓存容量时按 LRU 写回磁盘。
//
// 为什么不用「内部页 + 孩子指针」的多层 B+ 树：那种结构要求父页手工维护
// keys[i] ↔ children[i] 的对应关系，一旦错位，下降路径就会走错子树，
// 表现为「键随机丢失」—— 极难定位。本结构用**区间不重叠**这一条不变式
// 取代父子指针的对应关系，键落在哪一页由二分唯一确定，不可能走错。
//
// 磁盘布局：
//
//	btree.page          页文件（固定大小页的堆）
//	btree.checkpoint    checkpoint：页目录 + 已刷盘状态
//
// 页格式（页内记录按 key 升序）：
//
//	[header 20B][slot array][records...]
//
// 页头：flags(u16) | count(u16) | lsn(u64) | 保留(u32) | 保留(u32)

const (
	btreePageSize = 4096
	// btreeMaxKeys 是单页最多容纳的键数（兜底上限）。
	btreeMaxKeys = 512
	// btreePoolSize 是页缓存的页数上限。
	btreePoolSize = 512
	// btreeFillFactor 是页的填充率上限（占页大小的比例）。
	btreeFillFactor = 0.75
	// btreePageHeaderSize 是页头长度。
	btreePageHeaderSize = 20
	// btreeSlotSize 是槽位数组每项的字节数（u32 记录偏移）。
	btreeSlotSize = 4
)

// 页标志。
const (
	btreePageLeaf     = 0
	btreePageInternal = 1
)

// btreePage 是内存中的一页。
type btreePage struct {
	num  uint32
	leaf bool
	keys [][]byte
	// values 是叶子页的文档；内部页为 nil。
	values []*Doc
	// bytes 是页内记录的字节总数（增量维护，避免每次插入都 O(n) 重算）。
	bytes int
	dirty bool
	lsn   uint64
}

// btreePager 是页文件管理器：页的读写与页缓存。
type btreePager struct {
	// mu 保护页缓存及统计字段。读路径也会改页缓存（LRU touch / 淘汰 / 换入），
	// 而引擎的只读锁允许 Status/Search/Stats 并发进入，因此 pager 必须自己加锁。
	mu      sync.Mutex
	path    string
	file    *os.File
	pages   map[uint32]*btreePage
	order   []uint32
	limit   int
	hit     uint64
	miss    uint64
	flushes uint64
	nextNum uint32
}

// newBtreePager 打开或创建页文件。
func newBtreePager(path string, limit int) (*btreePager, error) {
	if limit <= 0 {
		limit = btreePoolSize
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	p := &btreePager{path: path, file: f, pages: map[uint32]*btreePage{}, limit: limit}
	// 页号 0 保留作「空链」哨兵，真实页从 1 开始。
	p.nextNum = 1
	if info, err := f.Stat(); err == nil {
		if n := uint32(info.Size() / btreePageSize); n > p.nextNum {
			p.nextNum = n
		}
	}
	return p, nil
}

// get 取一页（命中页缓存则返回，否则从磁盘读入）。
func (p *btreePager) get(num uint32) (*btreePage, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.getLocked(num)
}

func (p *btreePager) getLocked(num uint32) (*btreePage, error) {
	if pg, ok := p.pages[num]; ok {
		p.hit++
		p.touch(num)
		return pg, nil
	}
	p.miss++
	buf := make([]byte, btreePageSize)
	if _, err := p.file.ReadAt(buf, int64(num)*btreePageSize); err != nil {
		// 短读（文件尚未扩展到该页）当作空页处理。
		buf = make([]byte, btreePageSize)
	}
	pg, err := decodeBtreePage(buf, num)
	if err != nil {
		return nil, err
	}
	p.putLocked(num, pg)
	return pg, nil
}

// putLocked 把页放入页缓存（调用方必须持有 p.mu）。
func (p *btreePager) putLocked(num uint32, pg *btreePage) {
	if _, ok := p.pages[num]; !ok {
		p.order = append(p.order, num)
	}
	p.pages[num] = pg
	for len(p.pages) > p.limit {
		victim, ok := p.evictOldest()
		if !ok {
			break
		}
		vp := p.pages[victim]
		if vp.dirty {
			_ = p.writePage(vp)
			p.flushes++
		}
		delete(p.pages, victim)
	}
	p.touch(num)
}

// evictOldest 找出 LRU 顺序里最久未用、且仍在缓存中的页号。
func (p *btreePager) evictOldest() (uint32, bool) {
	for len(p.order) > 0 {
		v := p.order[0]
		p.order = p.order[1:]
		if _, ok := p.pages[v]; ok {
			return v, true
		}
	}
	return 0, false
}

// touch 把页标记为最近使用。
func (p *btreePager) touch(num uint32) {
	for i, v := range p.order {
		if v == num {
			p.order = append(p.order[:i], p.order[i+1:]...)
			p.order = append(p.order, num)
			return
		}
	}
}

// writePage 把页写回磁盘。
func (p *btreePager) writePage(pg *btreePage) error {
	data := encodeBtreePage(pg)
	if _, err := p.file.WriteAt(data, int64(pg.num)*btreePageSize); err != nil {
		return err
	}
	pg.dirty = false
	return nil
}

// alloc 分配一个新页号，返回该页。
func (p *btreePager) alloc() *btreePage {
	p.mu.Lock()
	defer p.mu.Unlock()
	num := p.nextNum
	p.nextNum++
	pg := &btreePage{num: num, leaf: true}
	p.putLocked(num, pg)
	return pg
}

// flushAll 把所有脏页写回磁盘。
func (p *btreePager) flushAll() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.flushAllLocked()
}

// flushAllLocked 把所有脏页写回磁盘（调用方必须持有 p.mu）。
func (p *btreePager) flushAllLocked() error {
	for _, pg := range p.pages {
		if pg.dirty {
			if err := p.writePage(pg); err != nil {
				return err
			}
			p.flushes++
		}
	}
	return p.file.Sync()
}

// cacheStats 在锁内读取缓存计数器。
func (p *btreePager) cacheStats() (hit, miss uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.hit, p.miss
}

// close 关闭页文件。
func (p *btreePager) close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.flushAllLocked(); err != nil {
		p.file.Close()
		return err
	}
	return p.file.Close()
}

// encodeBtreePage 序列化一页。
func encodeBtreePage(pg *btreePage) []byte {
	buf := make([]byte, btreePageSize)
	flags := uint16(btreePageInternal)
	if pg.leaf {
		flags = btreePageLeaf
	}
	binary.LittleEndian.PutUint16(buf[0:2], flags)
	binary.LittleEndian.PutUint16(buf[2:4], uint16(len(pg.keys)))
	binary.LittleEndian.PutUint64(buf[4:12], pg.lsn)

	slotBase := btreePageHeaderSize
	off := slotBase + len(pg.keys)*btreeSlotSize
	slotOffsets := make([]int, len(pg.keys))
	for i := range pg.keys {
		klen := len(pg.keys[i])
		vlen := 0
		if pg.leaf {
			vlen = len(encodeDoc(pg.values[i]))
		}
		if off+6+klen+vlen > btreePageSize {
			binary.LittleEndian.PutUint16(buf[2:4], uint16(i))
			break
		}
		slotOffsets[i] = off
		binary.LittleEndian.PutUint16(buf[off:off+2], uint16(klen))
		if pg.leaf {
			val := encodeDoc(pg.values[i])
			binary.LittleEndian.PutUint32(buf[off+2:off+6], uint32(len(val)))
			copy(buf[off+6:off+6+klen], pg.keys[i])
			copy(buf[off+6+klen:off+6+klen+len(val)], val)
			off += 6 + klen + len(val)
		} else {
			copy(buf[off+6:off+6+klen], pg.keys[i])
			off += 6 + klen
		}
	}
	for i := range slotOffsets {
		binary.LittleEndian.PutUint32(buf[slotBase+i*btreeSlotSize:slotBase+(i+1)*btreeSlotSize], uint32(slotOffsets[i]))
	}
	return buf
}

// decodeBtreePage 反序列化一页。
func decodeBtreePage(buf []byte, num uint32) (*btreePage, error) {
	flags := binary.LittleEndian.Uint16(buf[0:2])
	count := int(binary.LittleEndian.Uint16(buf[2:4]))
	lsn := binary.LittleEndian.Uint64(buf[4:12])
	pg := &btreePage{num: num, leaf: flags == btreePageLeaf, lsn: lsn}
	if count > btreePageSize/btreeSlotSize {
		count = btreePageSize / btreeSlotSize
	}
	pg.keys = make([][]byte, 0, count)
	pg.values = make([]*Doc, 0, count)
	slotBase := btreePageHeaderSize
	for i := 0; i < count; i++ {
		pos := slotBase + i*btreeSlotSize
		if pos+btreeSlotSize > len(buf) {
			break
		}
		recOff := int(binary.LittleEndian.Uint32(buf[pos : pos+btreeSlotSize]))
		if recOff+6 > len(buf) {
			break
		}
		klen := int(binary.LittleEndian.Uint16(buf[recOff : recOff+2]))
		if recOff+6+klen > len(buf) {
			break
		}
		key := append([]byte(nil), buf[recOff+6:recOff+6+klen]...)
		if pg.leaf {
			vlen := int(binary.LittleEndian.Uint32(buf[recOff+2 : recOff+6]))
			if recOff+6+klen+vlen > len(buf) {
				break
			}
			doc, err := decodeDoc(buf[recOff+6+klen : recOff+6+klen+vlen])
			if err != nil {
				return nil, err
			}
			pg.keys = append(pg.keys, key)
			pg.values = append(pg.values, doc)
		} else {
			pg.keys = append(pg.keys, key)
			pg.values = append(pg.values, nil)
		}
	}
	// 还原页内字节数（增量维护的初值）。
	for i := range pg.keys {
		if pg.leaf {
			pg.bytes += 6 + len(pg.keys[i]) + len(encodeDoc(pg.values[i]))
		} else {
			pg.bytes += 6 + len(pg.keys[i])
		}
	}
	return pg, nil
}

// btreeStore 是 B+ 树后端实现。
type btreeStore struct {
	dir   string
	cfg   Config
	gen   uint64
	pager *btreePager
	// pdir 是页目录：每项记录一页的首键与页号，按首键升序。
	// 目录常驻内存（真实数据库的「索引页」角色）。
	pdir     []btreeDirEntry
	pagePos  map[uint32]int
	counts   map[Keyspace]int
	checkpts uint64
	pending  int
}

// btreeDirEntry 是页目录的一项：某页的首键与页号。
type btreeDirEntry struct {
	first []byte
	page  uint32
}

// newBTreeStore 创建 B+ 树后端。
func newBTreeStore(cfg Config) (kvStore, error) {
	if cfg.Dir == "" {
		return nil, errors.New("catalog: dir required")
	}
	if err := os.MkdirAll(cfg.Dir, 0o755); err != nil {
		return nil, err
	}
	pager, err := newBtreePager(filepath.Join(cfg.Dir, "btree.page"), btreePoolSize)
	if err != nil {
		return nil, err
	}
	s := &btreeStore{dir: cfg.Dir, cfg: cfg, gen: cfg.Gen, pager: pager,
		pagePos: map[uint32]int{}, counts: map[Keyspace]int{}}
	return s, nil
}

// ks 返回键空间句柄（B+ 树后端所有键空间共用一条页链）。
func (s *btreeStore) ks(k Keyspace) ksHandle { return &btreeKS{store: s, ks: k} }

// btreeKS 是单个键空间在 B+ 树后端的句柄。
type btreeKS struct {
	store *btreeStore
	ks    Keyspace
}

// findEntry 找到「第一个首键 > key」的目录项下标。
// key 小于所有页的首键时返回 0。
func (s *btreeStore) findEntry(key []byte) int {
	return sort.Search(len(s.pdir), func(i int) bool {
		return compareBytes(s.pdir[i].first, key) > 0
	})
}

// locatePage 找到「可能包含 key 的页」，并返回该页与页内下标。
//
// 页链的不变式：s.pdir[i].first 是第 i 页的首键，且
// s.pdir[i].first <= 任意 key < s.pdir[i+1].first 的键都在第 i 页。
// 因此定位页 = 找最后一个 first <= key 的目录项。
func (s *btreeStore) locatePage(key []byte) (*btreePage, int, error) {
	if len(s.pdir) == 0 {
		return nil, -1, nil
	}
	idx := s.findEntry(key) - 1
	if idx < 0 {
		idx = 0
	}
	pg, err := s.pager.get(s.pdir[idx].page)
	if err != nil {
		return nil, -1, err
	}
	// 页内二分：第一个 >= key 的位置。
	pos := sort.Search(len(pg.keys), func(i int) bool {
		return compareBytes(pg.keys[i], key) >= 0
	})
	return pg, pos, nil
}

// Get 点查。
func (h *btreeKS) Get(key []byte) (*Doc, bool) {
	s := h.store
	ik := internalKey(h.ks, key)
	pg, pos, err := s.locatePage(ik)
	if err != nil || pg == nil {
		return nil, false
	}
	if pos < 0 || pos >= len(pg.keys) {
		return nil, false
	}
	if compareBytes(pg.keys[pos], ik) != 0 {
		return nil, false
	}
	return pg.values[pos], true
}

// Upsert 写入：定位页，页内插入或更新；页满则分裂并更新页目录。
func (h *btreeKS) Upsert(key []byte, doc *Doc) (*Doc, bool) {
	s := h.store
	ik := internalKey(h.ks, key)
	if len(s.pdir) == 0 {
		// 空链：建第一页。
		pg := s.pager.alloc()
		pg.leaf = true
		s.pdir = append(s.pdir, btreeDirEntry{first: append([]byte(nil), ik...), page: pg.num})
		s.pagePos[pg.num] = 0
	}
	pg, pos, err := s.locatePage(ik)
	if err != nil || pg == nil {
		return nil, false
	}
	if pos < len(pg.keys) && compareBytes(pg.keys[pos], ik) == 0 {
		old := pg.values[pos]
		pg.values[pos] = doc
		pg.bytes += len(encodeDoc(doc)) - len(encodeDoc(old))
		pg.dirty = true
		s.pending++
		return old, true
	}
	// 插入新键。
	pg.keys = append(pg.keys, nil)
	pg.values = append(pg.values, nil)
	copy(pg.keys[pos+1:], pg.keys[pos:])
	copy(pg.values[pos+1:], pg.values[pos:])
	pg.keys[pos] = append([]byte(nil), ik...)
	pg.values[pos] = doc
	pg.bytes += 6 + len(ik) + len(encodeDoc(doc))
	pg.dirty = true
	s.pending++
	s.counts[h.ks]++
	// 页目录里该页的首键必须与页内实际首键一致 ——
	// 插入的键可能比页原来的首键更小（乱序写入），
	// 不更新就会让目录失序，后续定位落错页。
	s.syncDirFirst(pg)
	if pg.pageFull() {
		if err := s.splitPage(pg); err != nil {
			return nil, false
		}
	}
	return nil, false
}

// syncDirFirst 把页目录里该页的首键同步为页内实际的首键。
func (s *btreeStore) syncDirFirst(pg *btreePage) {
	if len(pg.keys) == 0 {
		return
	}
	for i := range s.pdir {
		if s.pdir[i].page == pg.num {
			s.pdir[i].first = append([]byte(nil), pg.keys[0]...)
			return
		}
	}
}

// pageBytesUsed 返回页中所有记录占用的字节数。
//
// 用**增量维护**（bytes 字段）而不是每次重算：
// 每次插入都重算是 O(页内键数)，整体退化成 O(n²) ——
// 几万条数据就能让基准跑到分钟级。
func (pg *btreePage) pageBytesUsed() int { return pg.bytes }

// pageFull 报告页是否已超出填充率上限（应分裂）。
func (pg *btreePage) pageFull() bool {
	if len(pg.keys) >= btreeMaxKeys {
		return true
	}
	return pg.pageBytesUsed() > int(float64(btreePageSize)*btreeFillFactor)
}

// splitPage 分裂一个页，把右半部分接到链上并更新页目录。
//
// 关键不变式：**页链上各页的键区间不重叠且有序**。
// 为此，分裂时以「右半部分的第一个键」作为新的区间边界，
// 并把**所有落在边界左侧但位于本页的键**挪到左页。
//
// 只切一半是不够的：乱序写入时，本页可能含有比边界更小的键
// （它们属于更早的区间），必须一并左移，否则区间会重叠，
// 定位就会把键写进错误的页（表现为大量碎页 + 键分布错乱）。
func (s *btreeStore) splitPage(pg *btreePage) error {
	if len(pg.keys) < 2 {
		return nil
	}
	// 以字节数的一半为界切分。
	mid := splitPoint(pg)
	if mid <= 0 || mid >= len(pg.keys) {
		mid = len(pg.keys) / 2
	}
	if mid <= 0 || mid >= len(pg.keys) {
		return nil
	}
	right := s.pager.alloc()
	right.leaf = true

	// 重新分配：按键序把本页的键分给左页与右页，
	// 切分点由**字节数**决定，但要保证左页不超限。
	boundary := pg.keys[mid]
	n := len(pg.keys)
	leftKeys := make([][]byte, 0, mid)
	leftVals := make([]*Doc, 0, mid)
	rightKeys := make([][]byte, 0, n-mid)
	rightVals := make([]*Doc, 0, n-mid)
	leftBytes := 0
	for i := range pg.keys {
		if compareBytes(pg.keys[i], boundary) < 0 {
			leftBytes += entryBytes(pg, i)
			leftKeys = append(leftKeys, pg.keys[i])
			leftVals = append(leftVals, pg.values[i])
		} else {
			rightKeys = append(rightKeys, pg.keys[i])
			rightVals = append(rightVals, pg.values[i])
		}
	}
	pg.keys = leftKeys
	pg.values = leftVals
	right.keys = rightKeys
	right.values = rightVals
	pg.bytes = 0
	right.bytes = 0
	for i := range pg.keys {
		pg.bytes += 6 + len(pg.keys[i]) + len(encodeDoc(pg.values[i]))
	}
	for i := range right.keys {
		right.bytes += 6 + len(right.keys[i]) + len(encodeDoc(right.values[i]))
	}
	pg.dirty = true
	right.dirty = true

	if len(right.keys) == 0 {
		// 全部键都在左半：无法分裂。
		return nil
	}
	// 更新页目录：新页的边界键 = 右页首键。
	s.insertDir(right.keys[0], right.num)
	return nil
}

// insertDir 把「边界键 → 页号」插入页目录，并按边界键排序。
func (s *btreeStore) insertDir(boundary []byte, page uint32) {
	s.pdir = append(s.pdir, btreeDirEntry{first: append([]byte(nil), boundary...), page: page})
	sort.SliceStable(s.pdir, func(i, j int) bool {
		return compareBytes(s.pdir[i].first, s.pdir[j].first) < 0
	})
	s.reindexPages()
}

// reindexPages 重建「页号 → 页目录下标」映射，使 nextPage 为 O(1)。
func (s *btreeStore) reindexPages() {
	s.pagePos = make(map[uint32]int, len(s.pdir))
	for i, e := range s.pdir {
		s.pagePos[e.page] = i
	}
}

// rebuildDir 按各页的**实际首键**重建页目录并排序。
//
// 页目录是定位的唯一依据，必须与页内容严格一致。
// 乱序写入 + 分裂会让「某页的首键」不断变化，手工维护极易失配；
// 直接从页内容重建虽然多一次 O(页数) 开销，但保证绝对正确。
func (s *btreeStore) rebuildDir() {
	entries := make([]btreeDirEntry, 0, len(s.pdir))
	for _, e := range s.pdir {
		pg, err := s.pager.get(e.page)
		if err != nil || len(pg.keys) == 0 {
			continue
		}
		entries = append(entries, btreeDirEntry{first: append([]byte(nil), pg.keys[0]...), page: e.page})
	}
	sort.SliceStable(entries, func(i, j int) bool {
		return compareBytes(entries[i].first, entries[j].first) < 0
	})
	s.pdir = entries
	s.reindexPages()
}

// splitPoint 返回分裂下标：按**字节数的一半**切分，
// 并保证左半不超过页的填充率上限。
//
// 注意：切分点必须落在「字节累计到一半」的位置，而不是「刚好超过上限」的位置。
// 后者会让右半几乎为空（每次分裂只搬走 1~2 条），产生大量碎页 ——
// 既浪费空间，也���页内二分退化成线性扫描。
func splitPoint(pg *btreePage) int {
	half := int(float64(btreePageSize) * btreeFillFactor / 2)
	limit := int(float64(btreePageSize) * btreeFillFactor)
	total := 0
	acc := 0
	for i := range pg.keys {
		b := entryBytes(pg, i)
		total += b
		acc += b
		if acc >= half {
			// 左半 = [0, i]，右半 = [i+1, ...]。
			// 若左半超过上限（单条记录过大），继续往后挪。
			for i < len(pg.keys)-1 && total > limit {
				total -= b
				i++
				b = entryBytes(pg, i)
				total += b
			}
			if i <= 0 || i >= len(pg.keys) {
				return -1
			}
			return i
		}
	}
	return len(pg.keys)
}

// entryBytes 返回第 i 条记录占用的字节数。
func entryBytes(pg *btreePage, i int) int {
	if i < 0 || i >= len(pg.keys) {
		return 0
	}
	if pg.leaf {
		return 6 + len(pg.keys[i]) + len(encodeDoc(pg.values[i]))
	}
	return 6 + len(pg.keys[i])
}

// Delete 物理删除（与 LSM 的墓碑语义不同，这正是两种引擎的核心差异之一）。
func (h *btreeKS) Delete(key []byte) (*Doc, bool) {
	s := h.store
	ik := internalKey(h.ks, key)
	pg, pos, err := s.locatePage(ik)
	if err != nil || pg == nil {
		return nil, false
	}
	if pos < 0 || pos >= len(pg.keys) || compareBytes(pg.keys[pos], ik) != 0 {
		return nil, false
	}
	old := pg.values[pos]
	pg.bytes -= 6 + len(pg.keys[pos]) + len(encodeDoc(old))
	pg.keys = append(pg.keys[:pos], pg.keys[pos+1:]...)
	pg.values = append(pg.values[:pos], pg.values[pos+1:]...)
	pg.dirty = true
	s.pending++
	if s.counts[h.ks] > 0 {
		s.counts[h.ks]--
	}
	return old, true
}

// Len 返回该键空间的条目数（O(1)：计数随写入维护并持久化到 checkpoint）。
func (h *btreeKS) Len() int {
	return h.store.counts[h.ks]
}

// Seek 返回第一个 >= start 的迭代器。
func (h *btreeKS) Seek(start []byte) iterator {
	s := h.store
	ik := internalKey(h.ks, start)
	pg, pos, err := s.locatePage(ik)
	if err != nil || pg == nil {
		return &btreeIter{ks: h.ks}
	}
	it := &btreeIter{store: s, pg: pg, pos: pos, ks: h.ks}
	it.load()
	return it
}

// btreeIter 是页链的顺序扫描迭代器。
//
// 所有键空间共用一条页链，物理键是「键空间字节 + 逻辑键」，
// 因此同一键空间的键在物理序上是一段**连续区间**。
// 迭代器必须限定在该区间内：遇到别的键空间就停。
type btreeIter struct {
	store *btreeStore
	pg    *btreePage
	pos   int
	ks    Keyspace
	cur   *Doc
	key   []byte
	done  bool
}

// Valid 报告迭代器是否还有元素。
func (it *btreeIter) Valid() bool { return !it.done && it.pg != nil && it.pos < len(it.pg.keys) }

// Next 前进到下一条，必要时跳到下一页。
func (it *btreeIter) Next() {
	if it.pg == nil {
		it.done = true
		return
	}
	it.pos++
	it.load()
}

// load 载入当前位置的键与文档；必要时翻到下一页。
func (it *btreeIter) load() {
	for {
		if it.pg == nil {
			it.done = true
			return
		}
		if it.pos >= len(it.pg.keys) {
			// 当前页耗尽 → 跳到链上的下一页。
			next, err := it.store.nextPage(it.pg.num)
			if err != nil || next == nil {
				it.done = true
				it.pg = nil
				return
			}
			it.pg = next
			it.pos = 0
			continue
		}
		ik := it.pg.keys[it.pos]
		ks, key := splitInternalKey(ik)
		// 键空间不匹配 → 离开本键空间的连续区间，停止。
		if ks != it.ks {
			it.done = true
			it.pg = nil
			return
		}
		it.key = key
		it.cur = it.pg.values[it.pos]
		return
	}
}

// Key 返回当前键（已剥掉键空间前缀）。
func (it *btreeIter) Key() []byte { return it.key }

// Doc 返回当前文档。
func (it *btreeIter) Doc() *Doc { return it.cur }

// Release 释放迭代器。
func (it *btreeIter) Release() { it.done = true; it.pg = nil }

// nextPage 返回页链上 num 的下一页（不存在则返回 nil）。
func (s *btreeStore) nextPage(num uint32) (*btreePage, error) {
	i, ok := s.pagePos[num]
	if !ok {
		return nil, nil
	}
	if i+1 >= len(s.pdir) {
		return nil, nil
	}
	return s.pager.get(s.pdir[i+1].page)
}

// Flush 刷脏页并做 checkpoint，返回已持久化的文件清单。
func (s *btreeStore) Flush() ([]string, error) {
	if err := s.pager.flushAll(); err != nil {
		return nil, err
	}
	// checkpoint 里写页目录（首键 + 页号），恢复时据此重建页链。
	var b strings.Builder
	fmt.Fprintf(&b, "gen=%d\n", s.gen)
	for _, e := range s.pdir {
		fmt.Fprintf(&b, "page=%d first=%x\n", e.page, e.first)
	}
	// 持久化各键空间计数，避免启动时靠全量扫描页链计算 Len。
	for ks := Keyspace(0); ks < numKeyspaces; ks++ {
		fmt.Fprintf(&b, "count=%d=%d\n", ks, s.counts[ks])
	}
	path := filepath.Join(s.dir, "btree.checkpoint")
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, []byte(b.String()), 0o644); err != nil {
		return nil, err
	}
	if err := os.Rename(tmp, path); err != nil {
		return nil, err
	}
	s.checkpts++
	s.pending = 0
	return []string{"btree.page", "btree.checkpoint"}, nil
}

// Recover 从磁盘恢复：读 checkpoint 里的页目录。
//
// checkpoint 缺失时报错（而不是当作"没有数据"）：MANIFEST 列出了 checkpoint
// 却读不到，说明后端结构不完整 —— 此时必须让上层回退到快照兜底，
// 否则会拿着一个空索引继续跑（静默丢数据）。
func (s *btreeStore) Recover(files []string) error {
	data, err := os.ReadFile(filepath.Join(s.dir, "btree.checkpoint"))
	if err != nil {
		if os.IsNotExist(err) {
			for _, f := range files {
				if f == "btree.checkpoint" {
					return fmt.Errorf("catalog: checkpoint listed in manifest but missing on disk")
				}
			}
			return nil
		}
		return err
	}
	s.pdir = nil
	counts := map[Keyspace]int{}
	hasCounts := false
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "count=") {
			parts := strings.SplitN(strings.TrimPrefix(line, "count="), "=", 2)
			if len(parts) != 2 {
				continue
			}
			ks, err1 := strconv.Atoi(parts[0])
			n, err2 := strconv.Atoi(parts[1])
			if err1 == nil && err2 == nil {
				counts[Keyspace(ks)] = n
				hasCounts = true
			}
			continue
		}
		if !strings.HasPrefix(line, "page=") {
			continue
		}
		rest := strings.TrimPrefix(line, "page=")
		sp := strings.Index(rest, " first=")
		if sp < 0 {
			continue
		}
		p, err := strconv.ParseUint(rest[:sp], 10, 32)
		if err != nil {
			continue
		}
		first, err := hex.DecodeString(strings.TrimSpace(rest[sp+len(" first="):]))
		if err != nil {
			continue
		}
		s.pdir = append(s.pdir, btreeDirEntry{first: first, page: uint32(p)})
	}
	sort.SliceStable(s.pdir, func(i, j int) bool {
		return compareBytes(s.pdir[i].first, s.pdir[j].first) < 0
	})
	s.pagePos = make(map[uint32]int, len(s.pdir))
	for i, e := range s.pdir {
		s.pagePos[e.page] = i
	}
	// 旧版 checkpoint 没有 count 行：启动时一次性统计各键空间条目数并缓存。
	if !hasCounts {
		for _, e := range s.pdir {
			pg, err := s.pager.get(e.page)
			if err != nil || pg == nil {
				continue
			}
			for _, k := range pg.keys {
				if len(k) > 0 {
					counts[Keyspace(k[0])]++
				}
			}
		}
	}
	s.counts = counts
	return nil
}

// Reset 清空后端并切换到新代。
func (s *btreeStore) Reset(gen uint64) error {
	if s.pager != nil {
		_ = s.pager.close()
	}
	_ = os.Remove(filepath.Join(s.dir, "btree.page"))
	_ = os.Remove(filepath.Join(s.dir, "btree.checkpoint"))
	pager, err := newBtreePager(filepath.Join(s.dir, "btree.page"), btreePoolSize)
	if err != nil {
		return err
	}
	s.pager = pager
	s.pdir = nil
	s.pagePos = map[uint32]int{}
	s.counts = map[Keyspace]int{}
	s.gen = gen
	s.pending = 0
	return nil
}

// Close 关闭后端。
func (s *btreeStore) Close() error {
	if s.pager == nil {
		return nil
	}
	return s.pager.close()
}

// Stats 返回后端状态摘要。
func (s *btreeStore) Stats() StoreStats {
	hits, misses := s.pager.cacheStats()
	st := StoreStats{
		Levels:      1,
		Checkpoints: s.checkpts,
		CacheHits:   hits,
		CacheMisses: misses,
		Files:       len(s.pdir),
	}
	if info, err := os.Stat(filepath.Join(s.dir, "btree.page")); err == nil {
		st.Pages = uint64(info.Size() / btreePageSize)
	}
	st.DiskBytes = dirSize(s.dir)
	return st
}
