package catalog

import (
	"bytes"
	"sort"
)

// memStore 是纯内存后端，仅供单元测试使用。
//
// 它**不是**对照实验的一端：它没有磁盘结构、没有持久化、没有刷盘，
// 只是把「有序表」直接放在内存里，让逻辑索引层的单测不必依赖磁盘。
// 引擎级对照只比 LSM 与 B+ 树两个真后端。
type memStore struct {
	spaces map[Keyspace]*memKS
}

// memKS 是 memStore 的单个键空间。
type memKS struct {
	data *omap
}

// newMemStore 创建纯内存后端。
func newMemStore() kvStore {
	s := &memStore{spaces: map[Keyspace]*memKS{}}
	for k := Keyspace(0); k < numKeyspaces; k++ {
		s.spaces[k] = &memKS{data: newOmap()}
	}
	return s
}

// ks 返回键空间句柄。
func (s *memStore) ks(k Keyspace) ksHandle { return s.spaces[k] }

// Get 点查。
func (h *memKS) Get(key []byte) (*Doc, bool) { return h.data.Get(key) }

// Upsert 写入。
func (h *memKS) Upsert(key []byte, doc *Doc) (*Doc, bool) { return h.data.Upsert(key, doc) }

// Delete 删除。
func (h *memKS) Delete(key []byte) (*Doc, bool) { return h.data.Delete(key) }

// Len 返回条目数。
func (h *memKS) Len() int { return h.data.Len() }

// Seek 返回顺序迭代器。
func (h *memKS) Seek(start []byte) iterator { return h.data.Seek(start) }

// Flush 无操作（纯内存后端无需刷盘）。
func (s *memStore) Flush() ([]string, error) { return nil, nil }

// Recover 无操作。
func (s *memStore) Recover(files []string) error { return nil }

// Reset 清空所有键空间。
func (s *memStore) Reset(gen uint64) error {
	for k := range s.spaces {
		s.spaces[k] = &memKS{data: newOmap()}
	}
	return nil
}

// Close 无操作。
func (s *memStore) Close() error { return nil }

// Stats 返回条目总数。
func (s *memStore) Stats() StoreStats {
	st := StoreStats{Levels: 1}
	for _, h := range s.spaces {
		st.Keys += h.data.Len()
	}
	return st
}

// memSortedKeys 返回 memStore 中某键空间的键（测试辅助）。
func (s *memStore) memSortedKeys(k Keyspace) []string {
	h := s.spaces[k]
	var out []string
	it := h.data.Seek(nil)
	defer it.Release()
	for it.Valid() {
		out = append(out, string(it.Key()))
		it.Next()
	}
	sort.Strings(out)
	return out
}

// bytesPrefix 判断 b 是否以 prefix 开头。
func bytesPrefix(b, prefix []byte) bool { return bytes.HasPrefix(b, prefix) }

// memStoreFactory 是纯内存后端的工厂（单测用）。
func memStoreFactory() (kvStore, error) { return newMemStore(), nil }
