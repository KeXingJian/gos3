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
