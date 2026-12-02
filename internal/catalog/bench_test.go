package catalog

import (
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// 本文件是**引擎级对照实验**的主证据来源：LSM 存储引擎 vs B+ 树存储引擎。
//
// 与旧版「内存有序表对照」（跳表 vs tidwall/btree）有本质区别：
// 这次比较的是**完整存储引擎**——memtable/SSTable/compaction/布隆 对
// 页式树/buffer pool/页分裂/checkpoint，两套后端各有自己的磁盘格式、
// 写路径与访问模式，共用的只有 WAL 语义、查询规划与记录编码。
//
// 用法：
//
//	go test ./internal/catalog -run '^$' -bench 'BenchmarkEngine' -benchmem -count=10 \
//	    | tee engine_bench.txt
//	benchstat -row .name -col .name engine_bench.txt
//
// 论文主证据建议用本文件的进程内微基准（同进程、同数据、纳秒分辨率）；
// docker 端到端只作为辅助证据（回答差异在真实请求链路里被放大还是稀释）。

// engineImpls 返回两套待对照的存储引擎。
// 新增实现时只改这一处。
func engineImpls() []struct {
	name string
	cfg  Config
} {
	return []struct {
		name string
		cfg  Config
	}{
		{"lsm", Config{Engine: "lsm"}},
		{"btree", Config{Engine: "btree"}},
	}
}

// benchDoc 生成一条基准文档。
func benchDoc(i int) Doc {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	return Doc{
		Bucket:      "bench",
		Key:         fmt.Sprintf("obj-%08d", i),
		VersionID:   "null",
		IsLatest:    true,
		Size:        int64(1024 * (i%64 + 1)),
		ETag:        fmt.Sprintf("etag-%08d", i),
		ContentType: []string{"image/jpeg", "text/plain", "application/pdf", "video/mp4"}[i%4],
		ModTime:     base.Add(time.Duration(i) * time.Second),
		UserMeta:    map[string]string{"x-amz-meta-owner": fmt.Sprintf("user%d", i%10)},
		Tags:        map[string]string{"env": []string{"prod", "dev", "test"}[i%3]},
		Seq:         uint64(i + 1),
	}
}

// newBenchStore 创建一个落在临时目录里的后端。
func newBenchStore(tb testing.TB, cfg Config) (kvStore, string) {
	dir := tb.TempDir()
	cfg.Dir = filepath.Join(dir, "store")
	st, err := newStore(cfg)
	if err != nil {
		tb.Fatal(err)
	}
	return st, cfg.Dir
}

// benchStore 构造装载了 n 条文档的后端（每个键空间都写满）。
func benchStore(tb testing.TB, cfg Config, n int) (kvStore, string) {
	st, dir := newBenchStore(tb, cfg)
	ix := newMemoryIndex(st, testIndexCfg())
	for i := 0; i < n; i++ {
		ix.apply(Event{Op: OpPut, Doc: benchDoc(i)})
	}
	return st, dir
}

// BenchmarkEngineApply 引擎写路径：一次 apply = 主键 + 5 个二级索引写入。
//
// 这是引擎级对照里最能体现「存储引擎结构差异」的写侧指标：
// LSM 走 memtable（纯内存追加）；B+ 树走页式树的定位 + 可能的页分裂。
func BenchmarkEngineApply(b *testing.B) {
	for _, impl := range engineImpls() {
		b.Run(impl.name, func(b *testing.B) {
			st, _ := newBenchStore(b, impl.cfg)
			defer st.Close()
			ix := newMemoryIndex(st, testIndexCfg())
			b.ReportAllocs()
			b.ResetTimer()
			i := 0
			for b.Loop() {
				i++
				ix.apply(Event{Op: OpPut, Doc: benchDoc(i)})
			}
		})
	}
}

// BenchmarkEnginePointGet 引擎点查：按主键定位单条。
//
// LSM：memtable 命中则纯内存；miss 则穿多层 SSTable（布隆过滤器可跳过文件）。
// B+ 树：沿树下降到叶子页，命中 buffer pool 则不再读盘。
func BenchmarkEnginePointGet(b *testing.B) {
	const n = 50000
	for _, impl := range engineImpls() {
		b.Run(impl.name, func(b *testing.B) {
			st, _ := benchStore(b, impl.cfg, n)
			defer st.Close()
			h := st.ks(KeyPrimary)
			b.ReportAllocs()
			b.ResetTimer()
			i := 0
			for b.Loop() {
				i++
				key := primaryKey("bench", fmt.Sprintf("obj-%08d", i%n), "null")
				if _, ok := h.Get(key); !ok {
					b.Fatal("point get miss")
				}
			}
		})
	}
}

// BenchmarkEnginePointGetMiss 引擎负查询：查不存在的键。
//
// 这是布隆过滤器的主战场：LSM 用过滤器跳过整个 SSTable 的磁盘查找；
// B+ 树只能沿树下降到底层页后确认不存在。
func BenchmarkEnginePointGetMiss(b *testing.B) {
	const n = 50000
	for _, impl := range engineImpls() {
		b.Run(impl.name, func(b *testing.B) {
			st, _ := benchStore(b, impl.cfg, n)
			defer st.Close()
			h := st.ks(KeyPrimary)
			b.ReportAllocs()
			b.ResetTimer()
			i := 0
			for b.Loop() {
				i++
				key := primaryKey("bench", fmt.Sprintf("absent-%08d", i), "null")
				if _, ok := h.Get(key); ok {
					b.Fatal("unexpected hit")
				}
			}
		})
	}
}

// BenchmarkEngineScan 引擎范围扫描：连续取 100 条。
//
// LSM：SSTable 块索引定位 + 顺序读块；B+ 树：叶子页顺序扫描。
func BenchmarkEngineScan(b *testing.B) {
	const n = 50000
	const take = 100
	for _, impl := range engineImpls() {
		b.Run(impl.name, func(b *testing.B) {
			st, _ := benchStore(b, impl.cfg, n)
			defer st.Close()
			h := st.ks(KeyPrimary)
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				it := h.Seek(primaryKey("bench", "obj-", ""))
				cnt := 0
				for it.Valid() && cnt < take {
					cnt++
					it.Next()
				}
				it.Release()
			}
		})
	}
}

// BenchmarkEngineFlush 引擎刷盘：把内存态持久化到磁盘。
//
// LSM：memtable 刷成 SSTable（顺序追加写）；B+ 树：脏页回写 + checkpoint。
// 这是「写放大」最直接的体现——同一批数据落盘，两种引擎写的字节数差异显著。
func BenchmarkEngineFlush(b *testing.B) {
	const n = 20000
	for _, impl := range engineImpls() {
		b.Run(impl.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				st, _ := newBenchStore(b, impl.cfg)
				ix := newMemoryIndex(st, testIndexCfg())
				for j := 0; j < n; j++ {
					ix.apply(Event{Op: OpPut, Doc: benchDoc(j)})
				}
				b.StartTimer()
				if _, err := st.Flush(); err != nil {
					b.Fatal(err)
				}
				b.StopTimer()
				st.Close()
				b.StartTimer()
			}
		})
	}
}

// BenchmarkEngineWriteAmp 写放大：一次刷盘写出的字节数 / 逻辑数据字节数。
//
// 以「每文档落盘字节数」为指标（docs 相同即可横向比较）。
// LSM 的 SSTable 是不可变有序流，写放大来自 compaction 的重复写；
// B+ 树原地更新页，单次写放大低但随机写多。
func BenchmarkEngineWriteAmp(b *testing.B) {
	const n = 20000
	for _, impl := range engineImpls() {
		b.Run(impl.name, func(b *testing.B) {
			st, dir := newBenchStore(b, impl.cfg)
			ix := newMemoryIndex(st, testIndexCfg())
			for j := 0; j < n; j++ {
				ix.apply(Event{Op: OpPut, Doc: benchDoc(j)})
			}
			if _, err := st.Flush(); err != nil {
				b.Fatal(err)
			}
			stats := st.Stats()
			st.Close()
			// 统计目录里**所有文件**的字节数（os.Stat(dir) 只返回目录项自身的
			// 大小，恒为几十字节，测不出写放大）。
			total := dirBytes(dir)
			b.ReportMetric(float64(total)/float64(n), "bytes/doc")
			b.ReportMetric(float64(stats.Files), "files")
			b.ReportMetric(float64(stats.Compactions), "compactions")
		})
	}
}

// dirBytes 统计目录下所有文件的总字节数。
func dirBytes(dir string) int64 {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0
	}
	var total int64
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		if info, err := e.Info(); err == nil {
			total += info.Size()
		}
	}
	return total
}

// BenchmarkEngineDelete 引擎删除路径。
//
// LSM：写墓碑（纯内存追加）；B+ 树：页内物理删除（需维护页内槽位）。
// 两者语义不同但对上层一致：上层只看索引里还有没有这条。
func BenchmarkEngineDelete(b *testing.B) {
	const n = 4096
	for _, impl := range engineImpls() {
		b.Run(impl.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				st, _ := newBenchStore(b, impl.cfg)
				ix := newMemoryIndex(st, testIndexCfg())
				for j := 0; j < n; j++ {
					ix.apply(Event{Op: OpPut, Doc: benchDoc(j)})
				}
				b.StartTimer()
				for j := 0; j < n; j++ {
					ix.apply(Event{Op: OpDel, Doc: Doc{
						Bucket: "bench", Key: fmt.Sprintf("obj-%08d", j), VersionID: "null",
						Seq: uint64(n + j),
					}})
				}
				b.StopTimer()
				st.Close()
				b.StartTimer()
			}
		})
	}
}

// BenchmarkEngineRecovery 引擎恢复：从磁盘重建可查询状态。
//
// LSM：加载 SSTable（含块索引 + 布隆过滤器）；B+ 树：加载 checkpoint + 页文件。
func BenchmarkEngineRecovery(b *testing.B) {
	const n = 20000
	for _, impl := range engineImpls() {
		b.Run(impl.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				dir := b.TempDir()
				cfg := impl.cfg
				cfg.Dir = filepath.Join(dir, "store")
				st, err := newStore(cfg)
				if err != nil {
					b.Fatal(err)
				}
				ix := newMemoryIndex(st, testIndexCfg())
				for j := 0; j < n; j++ {
					ix.apply(Event{Op: OpPut, Doc: benchDoc(j)})
				}
				if _, err := st.Flush(); err != nil {
					b.Fatal(err)
				}
				st.Close()
				b.StartTimer()
				st2, err := newStore(cfg)
				if err != nil {
					b.Fatal(err)
				}
				if err := st2.Recover(nil); err != nil {
					b.Fatal(err)
				}
				b.StopTimer()
				st2.Close()
				b.StartTimer()
			}
		})
	}
}

// BenchmarkEngineSearch 完整查询路径（走 memoryIndex.search）。
//
// 覆盖二级索引查询（contentType，limit=100）——这是线上管理端的主要查询形态。
func BenchmarkEngineSearch(b *testing.B) {
	const n = 50000
	for _, impl := range engineImpls() {
		b.Run(impl.name, func(b *testing.B) {
			st, _ := benchStore(b, impl.cfg, n)
			defer st.Close()
			ix := newMemoryIndex(st, testIndexCfg())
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

// BenchmarkEngineSearchMiss 完整负查询路径。
func BenchmarkEngineSearchMiss(b *testing.B) {
	const n = 50000
	for _, impl := range engineImpls() {
		b.Run(impl.name, func(b *testing.B) {
			st, _ := benchStore(b, impl.cfg, n)
			defer st.Close()
			ix := newMemoryIndex(st, testIndexCfg())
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

// BenchmarkEngineRandomWrite 随机写（覆盖写已存在的键）。
//
// LSM：memtable 内 upsert（原地替换指针）；B+ 树：定位叶子页后原地更新槽位。
// 这是两种引擎「原地更新」代价差异最明显的场景。
func BenchmarkEngineRandomWrite(b *testing.B) {
	const n = 20000
	for _, impl := range engineImpls() {
		b.Run(impl.name, func(b *testing.B) {
			st, _ := benchStore(b, impl.cfg, n)
			defer st.Close()
			ix := newMemoryIndex(st, testIndexCfg())
			rng := rand.New(rand.NewPCG(1, 2))
			b.ReportAllocs()
			b.ResetTimer()
			i := 0
			for b.Loop() {
				i++
				d := benchDoc(rng.IntN(n))
				d.Seq = uint64(n + i)
				ix.apply(Event{Op: OpPut, Doc: d})
			}
		})
	}
}

// BenchmarkBloomAblation 布隆过滤器消融实验（LSM 引擎内部 A/B）。
//
// 这是任务书要求⑤「测量并分析 p50/p95/p99 延迟，验证布隆过滤器的优化效果」
// 的**主证据**：自变量只有「SSTable 是否带布隆过滤器」一个，
// 其余结构（WAL、块索引、compaction、查询规划、记录编码）完全不变，
// 因此性能差异可直接归因到布隆过滤器。
//
// 两组对比：
//
//	bloom    —— 开启布隆过滤器（默认）
//	no-bloom —— 关闭布隆过滤器（Config.NoBloom）
//
// **负查询的键必须落在文件的 [minKey, maxKey] 区间内**——这是本基准最容易
// 做错的地方。LSM 读路径先做区间剪枝（比布隆更便宜），落在区间外的键
// 在到达布隆过滤器之前就被跳过了：那种情况下测到的是「区间剪枝」的收益，
// 不是布隆的，甚至会出现「关布隆反而更快」的假象。
//
// 所以这里只写入偶数序号的键（obj-00000000、obj-00000002、...），
// 负查询用夹在中间的奇数序号键（obj-00000001、obj-00000003、...）：
// 区间内、确实不存在、必然走到布隆过滤器 —— 这才是布隆的主战场。
func BenchmarkBloomAblation(b *testing.B) {
	const n = 50000
	impls := []struct {
		name string
		cfg  Config
	}{
		{"bloom", Config{Engine: "lsm"}},
		{"no-bloom", Config{Engine: "lsm", NoBloom: true}},
	}
	for _, impl := range impls {
		b.Run(impl.name+"/point-get-miss", func(b *testing.B) {
			st, _ := benchStoreSparse(b, impl.cfg, n)
			defer st.Close()
			h := st.ks(KeyPrimary)
			b.ReportAllocs()
			b.ResetTimer()
			i := 0
			for b.Loop() {
				i++
				key := primaryKey("bench", fmt.Sprintf("obj-%08d", i*2+1), "null")
				if _, ok := h.Get(key); ok {
					b.Fatal("unexpected hit")
				}
			}
		})
		b.Run(impl.name+"/point-get-hit", func(b *testing.B) {
			st, _ := benchStore(b, impl.cfg, n)
			defer st.Close()
			h := st.ks(KeyPrimary)
			b.ReportAllocs()
			b.ResetTimer()
			i := 0
			for b.Loop() {
				i++
				key := primaryKey("bench", fmt.Sprintf("obj-%08d", i%n), "null")
				if _, ok := h.Get(key); !ok {
					b.Fatal("unexpected miss")
				}
			}
		})
	}
}

// benchStoreSparse 构造一个"隔位稀疏"的后端：只写入偶数序号的键。
//
// 用于让负查询键（奇数序号）落在文件的 [minKey, maxKey] 区间内，
// 从而真正走到布隆过滤器，而不是被区间剪枝提前挡掉。
func benchStoreSparse(tb testing.TB, cfg Config, n int) (kvStore, string) {
	st, dir := newBenchStore(tb, cfg)
	ix := newMemoryIndex(st, testIndexCfg())
	for i := 0; i < n; i++ {
		ix.apply(Event{Op: OpPut, Doc: benchDoc(i * 2)})
	}
	return st, dir
}
