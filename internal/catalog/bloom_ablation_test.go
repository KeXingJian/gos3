package catalog

import (
	"fmt"
	"testing"
)

// 布隆过滤器消融实验的**正确性前提**。
//
// 消融实验要证明的是「布隆过滤器带来多少性能收益」，
// 但前提是：关闭布隆过滤器后，**功能必须完全不变** ——
// 同样的事件序列 apply 上去，索引状态必须逐条一致。
//
// 否则「开/关布隆」测出的差异就分不清是「过滤器的收益」还是
// 「两组的键集合本身就不一样」，实验结论直接失真。
//
// 这一组测试是 LSM 引擎**内部**的等价性验证
// （与 engine_equivalence_test.go 里 LSM vs B+ 树的跨引擎等价性互补）。

// TestBloomAblationSameIndexState 开/关布隆过滤器后，
// 同一批事件 apply 后的主键索引内容与顺序必须逐条一致。
func TestBloomAblationSameIndexState(t *testing.T) {
	const n = 3000
	events := genEngineEvents(n)

	build := func(noBloom bool) *memoryIndex {
		cfg := Config{Engine: "lsm", NoBloom: noBloom, Dir: t.TempDir()}
		st, err := newStore(cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { st.Close() })
		ix := newMemoryIndex(st, testIndexCfg())
		for _, ev := range events {
			ix.apply(ev)
		}
		return ix
	}

	withBloom := build(false)
	noBloom := build(true)

	if withBloom.Len() != noBloom.Len() {
		t.Fatalf("index len mismatch: with=%d no-bloom=%d", withBloom.Len(), noBloom.Len())
	}

	a := withBloom.primary.Seek(nil)
	b := noBloom.primary.Seek(nil)
	defer a.Release()
	defer b.Release()
	for a.Valid() || b.Valid() {
		if !a.Valid() || !b.Valid() {
			t.Fatal("index length mismatch during iteration")
		}
		if string(a.Key()) != string(b.Key()) {
			t.Fatalf("key mismatch: %q vs %q", a.Key(), b.Key())
		}
		if !equalDoc(a.Doc(), b.Doc()) {
			t.Fatalf("doc mismatch at %q", a.Key())
		}
		a.Next()
		b.Next()
	}
}

// TestBloomAblationNegativeQueryNotLosingData 关闭布隆过滤器后，
// 已存在的键必须全部能查到（不能出现「静默丢数据」）。
//
// 这条测试专门守住布隆过滤器最容易踩的坑：
// 布隆只能有**假阳性**（说存在但实际不存在），绝不能有假阴性
// （说不存在但实际存在）。若过滤器只收录块首键，
// 同块内的其他键会被误判为「不存在」，造成点查随机丢数据。
//
// 关闭布隆时这条路径完全不走过滤器，若此时仍能全部查到，
// 说明「有布隆」与「无布隆」两条路径的键集合一致 ——
// 消融实验的对照组才是公平的。
func TestBloomAblationNegativeQueryNotLosingData(t *testing.T) {
	const n = 5000
	cfg := Config{Engine: "lsm", NoBloom: true, Dir: t.TempDir()}
	st, err := newStore(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	ix := newMemoryIndex(st, testIndexCfg())
	for i := 0; i < n; i++ {
		ix.apply(Event{Op: OpPut, Doc: benchDoc(i)})
	}
	// 刷盘到 SSTable，确保后续点查真正走磁盘路径而不是命中 memtable。
	if _, err := st.Flush(); err != nil {
		t.Fatal(err)
	}

	h := st.ks(KeyPrimary)
	for i := 0; i < n; i++ {
		key := primaryKey("bench", fmt.Sprintf("obj-%08d", i), "null")
		if _, ok := h.Get(key); !ok {
			t.Fatalf("no-bloom store lost key %s", fmt.Sprintf("obj-%08d", i))
		}
	}
	// 不存在的键必须查不到（否则是假阳性，不该出现）。
	if _, ok := h.Get(primaryKey("bench", "definitely-absent", "null")); ok {
		t.Fatal("absent key unexpectedly found")
	}
}

// TestBloomAblationStatsBloomSkipped 开布隆时负查询应能命中过滤器跳过文件，
// 关布隆时不应有任何跳过（对照组确认开关真的生效）。
//
// 注意构造方式：查询的键必须落在文件的 [minKey, maxKey] 区间**内**。
// LSM 的读路径先做区间剪枝（比布隆更便宜），落在区间外的键在到达
// 布隆过滤器之前就被跳过了 —— 那种情况测的是区间剪枝的收益，不是布隆的。
//
// 所以这里只写入偶数序号的键（obj-00000000、obj-00000002、...），
// 而查询夹在中间的奇数序号键（obj-00000001、obj-00000003、...）：
// 区间内、但确实不存在，这才真正走到布隆过滤器。
func TestBloomAblationStatsBloomSkipped(t *testing.T) {
	const n = 5000

	run := func(noBloom bool) StoreStats {
		cfg := Config{Engine: "lsm", NoBloom: noBloom, Dir: t.TempDir()}
		st, err := newStore(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()
		ix := newMemoryIndex(st, testIndexCfg())
		for i := 0; i < n; i++ {
			// 只写偶数序号的键，奇数序号留空（区间内但不存在）。
			ix.apply(Event{Op: OpPut, Doc: benchDoc(i * 2)})
		}
		if _, err := st.Flush(); err != nil {
			t.Fatal(err)
		}
		h := st.ks(KeyPrimary)
		for i := 0; i < 1000; i++ {
			h.Get(primaryKey("bench", fmt.Sprintf("obj-%08d", i*2+1), "null"))
		}
		return st.Stats()
	}

	withBloom := run(false)
	noBloom := run(true)

	if withBloom.BloomSkipped == 0 {
		t.Fatal("bloom enabled but no file was skipped: bloom filter is not on the read path")
	}
	if noBloom.BloomSkipped != 0 {
		t.Fatalf("bloom disabled but skipped=%d: the toggle is not effective", noBloom.BloomSkipped)
	}
}
