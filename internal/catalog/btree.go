package catalog

import (
	stditer "iter"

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

// Seek 返回第一个 >= key 的迭代器。底层用 iter.Pull2 把 tidwall 的 push 式
// iter.Seq2 拉成可逐步前进的游标；Release 必须调用以释放其 goroutine。
func (b *btreeMap) Seek(key []byte) iterator {
	next, stop := stditer.Pull2(b.m.Ascend(string(key)))
	return &btreeIter{next: next, stop: stop}
}

// btreeIter 把 iter.Seq2 拉式序列适配成 iterator 接口。
type btreeIter struct {
	next func() (string, *Doc, bool)
	stop func()
	k    string
	kb   []byte // 缓存当前 key 的 []byte 视图，供 Key() 复用，避免重复转换
	d    *Doc
	ok   bool
	done bool // 序列已耗尽
}

func (it *btreeIter) Valid() bool {
	if it.ok {
		return true
	}
	if it.done {
		return false
	}
	it.k, it.d, it.ok = it.next()
	it.kb = nil
	if !it.ok {
		it.done = true
	}
	return it.ok
}

func (it *btreeIter) Next() { it.ok = false }

func (it *btreeIter) Key() []byte {
	if it.kb == nil {
		it.kb = []byte(it.k)
	}
	return it.kb
}

func (it *btreeIter) Doc() *Doc { return it.d }

func (it *btreeIter) Release() { it.stop() }
