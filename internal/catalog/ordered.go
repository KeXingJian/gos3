package catalog

// iterator 是按键升序的只读迭代器（跳表与 B+ 树共用）。
// 调用方用完后必须调用 Release 释放底层资源（btree 的 iter.Pull2 goroutine；
// 跳表实现为空操作）。扫描 helper 与各内联循环均已 defer Release。
type iterator interface {
	Valid() bool
	Next()
	Key() []byte
	Doc() *Doc
	Release()
}

// orderedMap 是「有序 key -> *Doc」的内存结构抽象。
//
// 两个实现，构成 LSM vs B+ 树对照实验的唯一变量：
//   - omap：跳表（skip list），即 LSM 的 memtable；
//   - btreeMap：包装 github.com/tidwall/btree/v2 的 B+ 树。
//
// 二者共用同一套 WAL + 快照持久化与 apply/search/list 逻辑，保证对比公平。
type orderedMap interface {
	Get([]byte) (*Doc, bool)
	Upsert([]byte, *Doc) (*Doc, bool)
	Delete([]byte) (*Doc, bool)
	Len() int
	Seek([]byte) iterator
}
