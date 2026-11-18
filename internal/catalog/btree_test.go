package catalog

import (
	"bytes"
	"testing"
)

// TestBtreeMapUpsertGetDelete 覆盖 B+ 树 orderedMap 的基础操作。
func TestBtreeMapUpsertGetDelete(t *testing.T) {
	m := newBtreeMap()
	k := primaryKey("b", "k", "v1")
	d := &Doc{Size: 10}
	if old, existed := m.Upsert(k, d); existed || old != nil {
		t.Fatalf("first upsert: existed=%v old=%v", existed, old)
	}
	if got, ok := m.Get(k); !ok || got != d {
		t.Fatalf("get failed: ok=%v got=%v", ok, got)
	}
	// 覆盖：返回旧值，长度不变
	d2 := &Doc{Size: 20}
	if old, existed := m.Upsert(k, d2); !existed || old != d {
		t.Fatalf("upsert should return old: existed=%v old=%v", existed, old)
	}
	if m.Len() != 1 {
		t.Fatalf("len=%d want 1", m.Len())
	}
	if got, ok := m.Delete(k); !ok || got != d2 {
		t.Fatalf("delete failed: ok=%v got=%v", ok, got)
	}
	if m.Len() != 0 {
		t.Fatalf("len=%d want 0", m.Len())
	}
}

// TestBtreeMapOrderedIteration 验证按键升序遍历（字节序，含 NUL 分隔键）。
func TestBtreeMapOrderedIteration(t *testing.T) {
	m := newBtreeMap()
	keys := [][]byte{
		primaryKey("a", "x", "v1"),
		primaryKey("a", "x", "v2"),
		primaryKey("b", "aa", "v1"),
		primaryKey("b", "ab", "v1"),
	}
	for _, k := range keys {
		m.Upsert(k, &Doc{Size: 1})
	}
	it := m.Seek(nil)
	defer it.Release()
	var prev []byte
	cnt := 0
	for it.Valid() {
		if prev != nil && bytes.Compare(prev, it.Key()) >= 0 {
			t.Fatalf("out of order: %q >= %q", prev, it.Key())
		}
		prev = append(prev[:0], it.Key()...)
		it.Next()
		cnt++
	}
	if cnt != len(keys) {
		t.Fatalf("iterated %d, want %d", cnt, len(keys))
	}
}

// TestBtreeMapSeekPrefix 验证前缀扫描（Seek 到 >= prefix 并靠 HasPrefix 截断）。
func TestBtreeMapSeekPrefix(t *testing.T) {
	m := newBtreeMap()
	for _, v := range []string{"v3", "v1", "v2"} {
		m.Upsert(primaryKey("b", "obj/a", v), &Doc{VersionID: v})
	}
	m.Upsert(primaryKey("b", "obj/b", "v1"), &Doc{VersionID: "v1"})
	m.Upsert(primaryKey("c", "other", "v1"), &Doc{})

	prefix := encodeKeys("b", "obj/a")
	it := m.Seek(prefix)
	defer it.Release()
	var got []string
	for it.Valid() && bytes.HasPrefix(it.Key(), prefix) {
		got = append(got, it.Doc().VersionID)
		it.Next()
	}
	want := []string{"v1", "v2", "v3"}
	if len(got) != len(want) {
		t.Fatalf("prefix scan got %v want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("prefix scan order = %v, want %v", got, want)
		}
	}
}

// TestBtreeMemoryIndexApplySearch 证明 memoryIndex 换 B+ 树工厂后，
// apply 与 search 的结果与跳表实现一致（对照实验的行为等价性）。
func TestBtreeMemoryIndexApplySearch(t *testing.T) {
	lsm := newMemoryIndex(testIndexCfg())
	bt := newMemoryIndexWith(testIndexCfg(), newBtreeMap)
	for i := 0; i < 200; i++ {
		d := mkDoc("bkt", randomKey(8), "v", uint64(i+1))
		d.ContentType = []string{"image/jpeg", "text/plain"}[i%2]
		lsm.apply(Event{Op: OpPut, Doc: d})
		bt.apply(Event{Op: OpPut, Doc: d})
	}
	if lsm.Len() != bt.Len() {
		t.Fatalf("len lsm=%d btree=%d", lsm.Len(), bt.Len())
	}

	f := Filter{Bucket: "bkt", ContentType: "image/jpeg", Limit: 1000}
	lsmRes, err := lsm.search(f, 1)
	if err != nil {
		t.Fatal(err)
	}
	btRes, err := bt.search(f, 1)
	if err != nil {
		t.Fatal(err)
	}
	if lsmRes.Scanned != btRes.Scanned || len(lsmRes.Docs) != len(btRes.Docs) {
		t.Fatalf("search mismatch: lsm scanned=%d docs=%d, btree scanned=%d docs=%d",
			lsmRes.Scanned, len(lsmRes.Docs), btRes.Scanned, len(btRes.Docs))
	}
	for i := range lsmRes.Docs {
		if lsmRes.Docs[i].Key != btRes.Docs[i].Key {
			t.Fatalf("doc order mismatch at %d: %q vs %q", i, lsmRes.Docs[i].Key, btRes.Docs[i].Key)
		}
	}
}
