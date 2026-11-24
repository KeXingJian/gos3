package catalog

import (
	btree "github.com/tidwall/btree/v2"
)

// btreeMap 是 orderedMap 的 B+ 树实现：包装 github.com/tidwall/btree/v2 的 Map。
//
// key 用 string（与 []byte 完全一致的字节序：Go 的 string 比较按字节比较）。
// NoPrefix 关闭 tidwall 对 string 键的「字符串前缀」优化，改用标准字节序二分查找，
// 保证与跳表的 bytes.Compare 语义逐字节一致，避免任意二进制 key（含 NUL）在
// 前缀优化路径上的任何边界差异。
type btreeMap struct {
	m *btree.Map[string, *Doc]
}

func newBtreeMap() orderedMap {
	return &btreeMap{m: btree.NewMapOptions(btree.MapOptions[string, *Doc]{NoPrefix: true})}
}

func (b *btreeMap) Get(key []byte) (*Doc, bool) {
	return b.m.Lookup(string(key))
}

func (b *btreeMap) Upsert(key []byte, doc *Doc) (*Doc, bool) {
	old, existed := b.m.Set(string(key), doc)
	if existed {
		return old, true
	}
	return nil, false
}

func (b *btreeMap) Delete(key []byte) (*Doc, bool) {
	return b.m.Delete(string(key))
}

func (b *btreeMap) Len() int { return b.m.Len() }

// 游标批量窗口：B+ 树叶节点通常存几十到上百条目、相邻条目在内存里连续，
// 按窗取一批再逐条消费与真实 B+ 树「定位到叶子、顺序走完一页」的成本模型一致
// （每窗一次 O(log n) 定位，摊到每条 O(1)）。
//
// 窗口自适应：从 btreeWindowMin 起步、每次续扫放大 4 倍直到 btreeWindowMax。
// 固定大窗口会伤到「只要几条」的调用（clearLatest / promoteLatest / 点查后顺扫
// 一两条）：一次 Seek 就白分配上千字节；而长扫描靠放大窗口摊薄定位成本
// （实测 5 万条全扫：固定大窗 1.25 ms、下标步进 2.9 ms、跳表 0.52 ms）。
const (
	btreeWindowMin = 8
	btreeWindowMax = 128
)

// Seek 返回第一个 >= key 的迭代器。
//
// 实现演进——记录在这里是因为「适配层开销」极易被误读成「数据结构差异」：
//   - V1 用 iter.Pull2 适配 push 式 iter.Seq2：每个迭代器一个 goroutine + channel，
//     实测单次定位 1.2 µs、9 次分配，完全盖住 B+ 树本身约 0.06 µs 的定位成本，
//     实验会退化成「测 goroutine 创建」。
//   - V2 改成 IndexOf + LookupAt 按下标步进：没有 goroutine 了，但每前进一条都是一次
//     O(log n) 下标查找（5 万条顺序扫 3.6 ms vs 跳表 2.5 ms），对 B+ 树不公平。
//   - V3（当前）首元素用一次 m.Seek（O(log n)，零分配）拿住，后续 Next 按窗批量
//     Ascend 续取：定位 O(log n)、消费 O(1)/条，无 goroutine，与真实叶级游标同构。
type btreeIter struct {
	m *btree.Map[string, *Doc]

	// 当前窗口：keys/docs 成对、按 key 升序；pos 为待取位置。
	keys []string
	docs []*Doc
	pos  int

	// 续扫起点与窗口大小；skipStart 为 true 时跳过该 key 本身（避免重复取出已消费的边界元素）。
	next      string
	skipStart bool
	win       int // 下次续扫要取的条目数，按 8 → 16 → … → 128 翻倍

	k  string
	kb []byte // 缓存当前 key 的 []byte 视图，供 Key() 复用
	d  *Doc
	ok bool
}

func (b *btreeMap) Seek(key []byte) iterator {
	it := &btreeIter{m: b.m, win: btreeWindowMin}
	k, v, ok := b.m.Seek(string(key))
	if !ok {
		return it
	}
	it.k, it.d, it.ok = k, v, true
	// 下一次续扫从当前 key 之后开始。
	it.next, it.skipStart = k, true
	return it
}

// refill 用一次 Ascend 从 next 起拉取一个窗口。
func (it *btreeIter) refill() bool {
	it.keys = it.keys[:0]
	it.docs = it.docs[:0]
	it.pos = 0

	want := it.win
	if want < btreeWindowMin {
		want = btreeWindowMin
	}
	if it.win < btreeWindowMax {
		// 每次翻 4 倍（8 → 32 → 128）：2 倍要在「扫一百来条」这种最常见的
		// 查询里做 4~5 次续扫，定位成本反而不划算。
		it.win *= 4
		if it.win > btreeWindowMax {
			it.win = btreeWindowMax
		}
	}

	n := 0
	for k, v := range it.m.Ascend(it.next) {
		if it.skipStart && n == 0 && k == it.next {
			continue
		}
		it.keys = append(it.keys, k)
		it.docs = append(it.docs, v)
		n++
		if n >= want {
			break
		}
	}
	if len(it.keys) == 0 {
		it.ok = false
		return false
	}
	it.next, it.skipStart = it.keys[len(it.keys)-1], true
	return true
}

func (it *btreeIter) Valid() bool { return it.ok }

// Next 前进到下一条：窗口内直接取，窗口耗尽则续取一窗。
func (it *btreeIter) Next() {
	if it.m == nil {
		it.ok = false
		return
	}
	if it.pos >= len(it.keys) && !it.refill() {
		return
	}
	it.k, it.d, it.ok = it.keys[it.pos], it.docs[it.pos], true
	it.kb = nil
	it.pos++
}

func (it *btreeIter) Key() []byte {
	if it.kb == nil {
		it.kb = []byte(it.k)
	}
	return it.kb
}

func (it *btreeIter) Doc() *Doc { return it.d }

// Release 释放迭代器持有的大树引用与窗口缓冲（便于 GC 尽早回收），
// 并使后续 Valid 返回 false。
func (it *btreeIter) Release() {
	it.m = nil
	it.ok = false
	it.d = nil
	it.keys = nil
	it.docs = nil
	it.pos = 0
}
