package catalog

// iterator 是按键升序的只读迭代器（LSM 与 B+ 树后端共用）。
//
// 调用方用完后必须调用 Release 释放底层资源；
// 扫描 helper 与各内联循环均已 defer Release。
type iterator interface {
	Valid() bool
	Next()
	Key() []byte
	Doc() *Doc
	Release()
}

// orderedMap 是「有序 key -> *Doc」的**内存**结构抽象。
//
// 它现在是 LSM 后端的 **memtable** 实现（跳表 omap），
// 引擎级对照实验比较的是**完整存储引擎**（见 backend.go 的 kvStore），
// 而不是这一层的两个实现 —— 换句话说：
//
//	orderedMap（跳表）  = LSM 引擎的 memtable 组件
//	kvStore（两个实现） = 引擎级对照的自变量
//
// 因此本接口只服务 LSM 后端与单元测试，不再有「两个实现互为替代」的关系。
// 保留接口是为了让 memoryIndex 不必知道 memtable 的具体实现，
// 便于将来替换 memtable（例如换成向量式 memtable）。
type orderedMap interface {
	Get([]byte) (*Doc, bool)
	Upsert([]byte, *Doc) (*Doc, bool)
	Delete([]byte) (*Doc, bool)
	Len() int
	Seek([]byte) iterator
}
