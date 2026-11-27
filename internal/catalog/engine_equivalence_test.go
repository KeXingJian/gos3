package catalog

import (
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"testing"
	"time"
)

// 引擎级对照实验的**前提**：两套后端行为等价。
//
// 只有「同样的事件序列 apply 到两套引擎，得到的索引状态逐条一致」，
// 性能差异才能归因到存储引擎结构本身，而不是功能差异。
// 本文件是该前提的验证手段。

// engineImplsForTest 返回两套待对照的后端（与 bench_test.go 保持一致）。
func engineImplsForTest() []struct {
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

// TestEngineEquivalenceApplyAndSearch 两套引擎 apply 同一批事件后，
// 主键索引的内容与顺序必须逐条一致。
func TestEngineEquivalenceApplyAndSearch(t *testing.T) {
	const n = 2000
	events := genEngineEvents(n)

	type snap struct {
		keys []string
		docs []string
	}
	dump := func(t *testing.T, st kvStore) snap {
		t.Helper()
		h := st.ks(KeyPrimary)
		var s snap
		it := h.Seek(nil)
		defer it.Release()
		for it.Valid() {
			d := it.Doc()
			s.keys = append(s.keys, string(it.Key()))
			s.docs = append(s.docs, fmt.Sprintf("%s|%s|%v|%d|%d|%d",
				d.Bucket, d.Key, d.IsLatest, d.Size, d.Seq, len(d.Tags)))
			it.Next()
		}
		return s
	}

	var results []snap
	for _, impl := range engineImplsForTest() {
		cfg := impl.cfg
		cfg.Dir = filepath.Join(t.TempDir(), "store")
		st, err := newStore(cfg)
		if err != nil {
			t.Fatal(err)
		}
		ix := newMemoryIndex(st, testIndexCfg())
		for _, ev := range events {
			ix.apply(ev)
		}
		results = append(results, dump(t, st))
		st.Close()
	}

	if len(results[0].keys) != len(results[1].keys) {
		t.Fatalf("key count mismatch: lsm=%d btree=%d", len(results[0].keys), len(results[1].keys))
	}
	for i := range results[0].keys {
		if results[0].keys[i] != results[1].keys[i] {
			t.Fatalf("key order mismatch at %d: lsm=%q btree=%q",
				i, results[0].keys[i], results[1].keys[i])
		}
		if results[0].docs[i] != results[1].docs[i] {
			t.Fatalf("doc mismatch at %q: lsm=%q btree=%q",
				results[0].keys[i], results[0].docs[i], results[1].docs[i])
		}
	}
}

// TestEngineEquivalenceAfterFlush 两套引擎在**刷盘后**仍必须等价。
//
// 这一条比上一条更严格：它验证「持久化 + 重新加载」不会引入差异，
// 是恢复路径正确性的前提。
func TestEngineEquivalenceAfterFlush(t *testing.T) {
	const n = 2000
	events := genEngineEvents(n)

	dump := func(t *testing.T, cfg Config) []string {
		t.Helper()
		cfg.Dir = filepath.Join(t.TempDir(), "store")
		st, err := newStore(cfg)
		if err != nil {
			t.Fatal(err)
		}
		ix := newMemoryIndex(st, testIndexCfg())
		for _, ev := range events {
			ix.apply(ev)
		}
		files, err := st.Flush()
		if err != nil {
			t.Fatal(err)
		}
		st.Close()

		// 重新打开并恢复。
		st2, err := newStore(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer st2.Close()
		if err := st2.Recover(files); err != nil {
			t.Fatal(err)
		}
		var out []string
		it := st2.ks(KeyPrimary).Seek(nil)
		defer it.Release()
		for it.Valid() {
			d := it.Doc()
			out = append(out, fmt.Sprintf("%s|%v|%d|%d", string(it.Key()), d.IsLatest, d.Size, d.Seq))
			it.Next()
		}
		return out
	}

	var lsmOut, btOut []string
	for _, impl := range engineImplsForTest() {
		out := dump(t, impl.cfg)
		if impl.name == "lsm" {
			lsmOut = out
		} else {
			btOut = out
		}
	}
	if len(lsmOut) != len(btOut) {
		t.Fatalf("recovered key count mismatch: lsm=%d btree=%d", len(lsmOut), len(btOut))
	}
	for i := range lsmOut {
		if lsmOut[i] != btOut[i] {
			t.Fatalf("recovered doc mismatch at %d:\n lsm=%q\n btree=%q", i, lsmOut[i], btOut[i])
		}
	}
}

// TestEngineEquivalenceDelete 两套引擎在删除后必须等价。
//
// LSM 用墓碑、B+ 树用物理删除——内部机制不同，但对上层的可见结果必须一致。
func TestEngineEquivalenceDelete(t *testing.T) {
	events := genEngineEvents(500)
	// 删掉其中一半。
	var mixed []Event
	for i, ev := range events {
		if i%2 == 0 {
			mixed = append(mixed, ev)
			continue
		}
		mixed = append(mixed, Event{Op: OpDel, Doc: ev.Doc})
	}

	dump := func(t *testing.T, cfg Config) []string {
		t.Helper()
		cfg.Dir = filepath.Join(t.TempDir(), "store")
		st, err := newStore(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()
		ix := newMemoryIndex(st, testIndexCfg())
		for _, ev := range mixed {
			ix.apply(ev)
		}
		var out []string
		it := st.ks(KeyPrimary).Seek(nil)
		defer it.Release()
		for it.Valid() {
			out = append(out, string(it.Key()))
			it.Next()
		}
		return out
	}

	var lsmOut, btOut []string
	for _, impl := range engineImplsForTest() {
		out := dump(t, impl.cfg)
		if impl.name == "lsm" {
			lsmOut = out
		} else {
			btOut = out
		}
	}
	if len(lsmOut) != len(btOut) {
		t.Fatalf("after delete count mismatch: lsm=%d btree=%d", len(lsmOut), len(btOut))
	}
	for i := range lsmOut {
		if lsmOut[i] != btOut[i] {
			t.Fatalf("after delete key mismatch at %d: lsm=%q btree=%q", i, lsmOut[i], btOut[i])
		}
	}
}

// TestEngineEquivalenceSecondaryIndex 两套引擎的二级索引必须等价
// （同一批文档在 ct / time / size 三个键空间的键集合与顺序一致）。
func TestEngineEquivalenceSecondaryIndex(t *testing.T) {
	events := genEngineEvents(1000)
	spaces := []Keyspace{KeyCT, KeyTime, KeySize, KeyTag, KeyMeta}

	dump := func(t *testing.T, cfg Config) map[Keyspace][]string {
		t.Helper()
		cfg.Dir = filepath.Join(t.TempDir(), "store")
		st, err := newStore(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()
		ix := newMemoryIndex(st, testIndexCfg())
		for _, ev := range events {
			ix.apply(ev)
		}
		out := map[Keyspace][]string{}
		for _, ks := range spaces {
			var keys []string
			it := st.ks(ks).Seek(nil)
			for it.Valid() {
				keys = append(keys, string(it.Key()))
				it.Next()
			}
			it.Release()
			out[ks] = keys
		}
		return out
	}

	var lsmOut, btOut map[Keyspace][]string
	for _, impl := range engineImplsForTest() {
		out := dump(t, impl.cfg)
		if impl.name == "lsm" {
			lsmOut = out
		} else {
			btOut = out
		}
	}
	for _, ks := range spaces {
		a, b := lsmOut[ks], btOut[ks]
		if len(a) != len(b) {
			t.Fatalf("%s index count mismatch: lsm=%d btree=%d", ks, len(a), len(b))
		}
		for i := range a {
			if a[i] != b[i] {
				t.Fatalf("%s index key mismatch at %d: lsm=%q btree=%q", ks, i, a[i], b[i])
			}
		}
	}
}

// TestEngineEquivalenceSearchResults 两套引擎跑同一组查询，返回结果必须一致。
func TestEngineEquivalenceSearchResults(t *testing.T) {
	events := genEngineEvents(2000)
	filters := []Filter{
		{Bucket: "b", ContentType: "image/jpeg", Limit: 50},
		{Bucket: "b", Prefix: "k-0001", Limit: 50},
		{Bucket: "b", MinSize: 1000, MinSizeSet: true, Limit: 50},
		{Bucket: "b", Tag: map[string]string{"env": "prod"}, Limit: 50},
		{Bucket: "b", Meta: map[string]string{"x-amz-meta-owner": "alice"}, Limit: 50},
		{ContentType: "text/plain", Limit: 50},
	}

	for _, f := range filters {
		var results [][]string
		for _, impl := range engineImplsForTest() {
			cfg := impl.cfg
			cfg.Dir = filepath.Join(t.TempDir(), "store")
			st, err := newStore(cfg)
			if err != nil {
				t.Fatal(err)
			}
			ix := newMemoryIndex(st, testIndexCfg())
			for _, ev := range events {
				ix.apply(ev)
			}
			res, err := ix.search(f, 1)
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, d := range res.Docs {
				got = append(got, fmt.Sprintf("%s|%s|%s|%v|%d", d.Bucket, d.Key, d.VersionID, d.IsLatest, d.Size))
			}
			results = append(results, got)
			st.Close()
		}
		if len(results[0]) != len(results[1]) {
			t.Fatalf("filter %+v result count mismatch: lsm=%d btree=%d", f, len(results[0]), len(results[1]))
		}
		for i := range results[0] {
			if results[0][i] != results[1][i] {
				t.Fatalf("filter %+v result mismatch at %d:\n lsm=%q\n btree=%q", f, i, results[0][i], results[1][i])
			}
		}
	}
}

// genEngineEvents 生成一批确定性的事件序列（含覆盖写与删除）。
func genEngineEvents(n int) []Event {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	types := []string{"image/jpeg", "text/plain", "application/pdf", "video/mp4"}
	envs := []string{"prod", "dev", "test"}
	rng := rand.New(rand.NewPCG(7, 11))
	var events []Event
	seq := uint64(0)
	for i := 0; i < n; i++ {
		seq++
		key := fmt.Sprintf("k-%06d", rng.IntN(n))
		d := Doc{
			Bucket:      "b",
			Key:         key,
			VersionID:   fmt.Sprintf("v-%06d", i),
			IsLatest:    true,
			Size:        int64(rng.IntN(5000)),
			ETag:        fmt.Sprintf("etag-%06d", i),
			ContentType: types[rng.IntN(len(types))],
			ModTime:     base.Add(time.Duration(i) * time.Second),
			UserMeta:    map[string]string{"x-amz-meta-owner": []string{"alice", "bob"}[rng.IntN(2)]},
			Tags:        map[string]string{"env": envs[rng.IntN(len(envs))]},
			Seq:         seq,
		}
		events = append(events, Event{Op: OpPut, Doc: d})
	}
	return events
}
