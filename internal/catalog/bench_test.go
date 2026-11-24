package catalog

import (
	"fmt"
	"math/rand/v2"
	"testing"
	"time"
)

// 本文件是「LSM（跳表）vs B+ 树」对照实验的**主证据来源**：
// 同进程、同数据、同代码路径，只切换内存有序结构实现，纳秒分辨率，
// 可以直接用 benchstat -count=10 出中位数与显著性。
//
// 用法：
//
//	go test ./internal/catalog -run '^$' -bench 'BenchmarkOrderedMap|BenchmarkIndex' \
//	    -benchmem -count=10 | tee lsm_btree_bench.txt
//	benchstat -row .name -col .name lsm_btree_bench.txt
//
// 与 docker 端到端对照的分工：这里测「有序结构本身的差异」（纯净、可重复），
// 端到端测「差异在真实请求链路里被放大/稀释成什么样」。

// orderedMapImpls 返回两套待对照的实现。新增实现时只改这一处。
func orderedMapImpls() []struct {
	name string
	mk   func() orderedMap
} {
	return []struct {
		name string
		mk   func() orderedMap
	}{
		{"lsm_skiplist", newOmap},
		{"btree", newBtreeMap},
	}
}

// benchKey 生成与真实索引同形态的主键（含 NUL 分隔，长度接近线上）。
func benchKey(i int) []byte {
	return primaryKey("bench", fmt.Sprintf("obj-%08d", i), "null")
}

// preload 预装 n 条记录，供只读类基准使用。
func preload(m orderedMap, n int) {
	for i := 0; i < n; i++ {
		m.Upsert(benchKey(i), &Doc{Key: fmt.Sprintf("obj-%08d", i), Size: int64(i)})
	}
}

// BenchmarkOrderedMapUpsert 顺序写入（LSM 友好模式：键单调递增）。
func BenchmarkOrderedMapUpsert(b *testing.B) {
	for _, impl := range orderedMapImpls() {
		b.Run(impl.name, func(b *testing.B) {
			m := impl.mk()
			b.ReportAllocs()
			b.ResetTimer()
			i := 0
			for b.Loop() {
				m.Upsert(benchKey(i), &Doc{Size: int64(i)})
				i++
			}
		})
	}
}

// BenchmarkOrderedMapUpsertRandom 随机写入（键乱序、集合规模固定 1<<16）。
// 跳表与 B+ 树在「随机插入 + 页/节点分裂」上的差异在这里最能体现。
func BenchmarkOrderedMapUpsertRandom(b *testing.B) {
	const space = 1 << 16
	for _, impl := range orderedMapImpls() {
		b.Run(impl.name, func(b *testing.B) {
			m := impl.mk()
			r := rand.New(rand.NewPCG(7, 11))
			keys := make([][]byte, space)
			for i := range keys {
				keys[i] = benchKey(r.IntN(1 << 24))
			}
			b.ReportAllocs()
			b.ResetTimer()
			i := 0
			for b.Loop() {
				m.Upsert(keys[i%space], &Doc{Size: int64(i)})
				i++
			}
		})
	}
}

// BenchmarkOrderedMapGet 点查（固定 1<<16 条已装载数据）。
func BenchmarkOrderedMapGet(b *testing.B) {
	const n = 1 << 16
	for _, impl := range orderedMapImpls() {
		b.Run(impl.name, func(b *testing.B) {
			m := impl.mk()
			preload(m, n)
			r := rand.New(rand.NewPCG(13, 17))
			keys := make([][]byte, 1024)
			for i := range keys {
				keys[i] = benchKey(r.IntN(n))
			}
			b.ReportAllocs()
			b.ResetTimer()
			i := 0
			for b.Loop() {
				m.Get(keys[i&1023])
				i++
			}
		})
	}
}

// BenchmarkOrderedMapSeekScan 定位 + 顺序扫描 100 条（范围/前缀查询的基本动作，
// 也是查询层 ordered 快路径真正依赖的能力）。
func BenchmarkOrderedMapSeekScan(b *testing.B) {
	const n = 1 << 16
	for _, impl := range orderedMapImpls() {
		b.Run(impl.name, func(b *testing.B) {
			m := impl.mk()
			preload(m, n)
			r := rand.New(rand.NewPCG(19, 23))
			froms := make([][]byte, 1024)
			for i := range froms {
				froms[i] = benchKey(r.IntN(n))
			}
			b.ReportAllocs()
			b.ResetTimer()
			i := 0
			for b.Loop() {
				it := m.Seek(froms[i&1023])
				visited := 0
				for it.Valid() && visited < 100 {
					_ = it.Doc()
					it.Next()
					visited++
				}
				it.Release()
				i++
			}
		})
	}
}

// BenchmarkOrderedMapDelete 删除（两种结构在删除时的结构维护代价差异明显）。
//
// 用 b.N 显式循环而不是 b.Loop()：需要「每轮重建集合 + 只计删除耗时」，
// 而 b.Loop() 在停表状态下不允许调用。集合规模 8192，既能看出跳表逐层摘指针
// 与 B+ 树节点合并/借位的差异，又不会让预装时间压倒测量本身。
func BenchmarkOrderedMapDelete(b *testing.B) {
	const n = 8192
	for _, impl := range orderedMapImpls() {
		b.Run(impl.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				m := impl.mk()
				preload(m, n)
				b.StartTimer()
				for j := 0; j < n; j++ {
					m.Delete(benchKey(j))
				}
			}
			b.ReportMetric(float64(n), "deletes/op")
		})
	}
}

// benchIndex 构造装载了 n 条文档的完整内存索引（主键 + 5 个二级索引），
// 与线上 apply 路径完全相同的写入方式。
func benchIndex(mk func() orderedMap, n int) *memoryIndex {
	ix := newMemoryIndexWith(testIndexCfg(), mk)
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := 0; i < n; i++ {
		d := Doc{
			Bucket:      "bench",
			Key:         fmt.Sprintf("obj-%08d", i),
			VersionID:   "null",
			IsLatest:    true,
			Size:        int64(1024 * (i%64 + 1)),
			ContentType: []string{"image/jpeg", "text/plain", "application/pdf"}[i%3],
			ModTime:     base.Add(time.Duration(i) * time.Second),
			UserMeta:    map[string]string{"x-amz-meta-owner": fmt.Sprintf("user%d", i%10)},
			Seq:         uint64(i + 1),
		}
		ix.apply(Event{Op: OpPut, Doc: d})
	}
	return ix
}

// BenchmarkIndexApply 完整索引 apply（1 主键 + 4 二级索引写入），
// 即引擎写路径里唯一与有序结构相关的部分。
func BenchmarkIndexApply(b *testing.B) {
	for _, impl := range orderedMapImpls() {
		b.Run(impl.name, func(b *testing.B) {
			ix := newMemoryIndexWith(testIndexCfg(), impl.mk)
			base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			b.ReportAllocs()
			b.ResetTimer()
			i := 0
			for b.Loop() {
				i++
				d := Doc{
					Bucket: "bench", Key: fmt.Sprintf("k-%08d", i), VersionID: "null",
					IsLatest: true, Size: int64(i), ContentType: "image/jpeg",
					ModTime: base.Add(time.Duration(i) * time.Second), Seq: uint64(i),
				}
				ix.apply(Event{Op: OpPut, Doc: d})
			}
		})
	}
}

// BenchmarkIndexSearch 走二级索引的查询（limit=100）。
// 改造后 index 分支是「Seek 定位 + 顺序前进 + 扫够即停」，最能反映有序结构差异。
func BenchmarkIndexSearch(b *testing.B) {
	const n = 50000
	for _, impl := range orderedMapImpls() {
		b.Run(impl.name, func(b *testing.B) {
			ix := benchIndex(impl.mk, n)
			f := Filter{Bucket: "bench", ContentType: "image/jpeg", Limit: 100}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if _, err := ix.search(f, 1); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkIndexSearchMiss 负查询：条件命中为空（布隆过滤器 / 索引定位优劣的场景）。
func BenchmarkIndexSearchMiss(b *testing.B) {
	const n = 50000
	for _, impl := range orderedMapImpls() {
		b.Run(impl.name, func(b *testing.B) {
			ix := benchIndex(impl.mk, n)
			f := Filter{Bucket: "bench", ContentType: "application/x-nonexistent", Limit: 100}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if _, err := ix.search(f, 1); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkIndexSearchTimeRange 时间范围查询（需要物化 + 按主键重排的慢路径）。
func BenchmarkIndexSearchTimeRange(b *testing.B) {
	const n = 50000
	for _, impl := range orderedMapImpls() {
		b.Run(impl.name, func(b *testing.B) {
			ix := benchIndex(impl.mk, n)
			after := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).Add(1000 * time.Second)
			f := Filter{Bucket: "bench", After: after, Limit: 100}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if _, err := ix.search(f, 1); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkIndexDelete apply 删除事件（摘主键 + 摘 4 个二级索引）。
//
// 集合规模取 4096：apply 删除要同时摘 5 个索引条目，50000 条时单轮要几十毫秒，
// 整体基准跑不完；4096 条既能让两种结构的差异稳定显现，又能保证 5 轮重复。
func BenchmarkIndexDelete(b *testing.B) {
	const n = 4096
	for _, impl := range orderedMapImpls() {
		b.Run(impl.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				ix := benchIndex(impl.mk, n)
				b.StartTimer()
				for j := 0; j < n; j++ {
					d := Doc{Bucket: "bench", Key: fmt.Sprintf("obj-%08d", j), VersionID: "null", Seq: uint64(n + j + 1)}
					ix.apply(Event{Op: OpDel, Doc: d})
				}
			}
			b.ReportMetric(float64(n), "deletes/op")
		})
	}
}
