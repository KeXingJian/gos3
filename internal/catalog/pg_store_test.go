package catalog

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"testing"
	"time"
)

// 需要显式提供真实 PostgreSQL 时运行：
//
//	GOS3_TEST_PG_DSN='postgres://gos3:gos3@127.0.0.1:5432/gos3?sslmode=disable' go test ./internal/catalog -run TestPGStore
func TestPGStoreKVAndBatchIter(t *testing.T) {
	dsn := os.Getenv("GOS3_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("GOS3_TEST_PG_DSN not set")
	}
	st, err := newStore(Config{Engine: "pg", PGDSN: dsn, Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("new pg store: %v", err)
	}
	defer st.Close()
	// 清空测试库，避免残留数据影响断言（只用于测试环境）。
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pg, ok := st.(*pgStore)
	if !ok {
		t.Fatalf("expected *pgStore, got %T", st)
	}
	if _, err := pg.pool.Exec(ctx, "TRUNCATE TABLE catalog_kv"); err != nil {
		t.Fatalf("truncate: %v", err)
	}
	h := st.ks(KeyPrimary)

	if _, ok := h.Get([]byte("missing")); ok {
		t.Fatal("missing key should not exist")
	}
	if _, existed := h.Upsert([]byte("k1"), pgTestDoc("k1", 1)); existed {
		t.Fatal("first upsert should not return old")
	}
	got, ok := h.Get([]byte("k1"))
	if !ok || got == nil || got.Key != "k1" || got.Size != 1 {
		t.Fatalf("get after upsert: ok=%v doc=%+v", ok, got)
	}
	old, existed := h.Upsert([]byte("k1"), pgTestDoc("k1", 2))
	if !existed || old == nil || old.Size != 1 {
		t.Fatalf("second upsert old: existed=%v old=%+v", existed, old)
	}
	got, _ = h.Get([]byte("k1"))
	if got.Size != 2 {
		t.Fatalf("updated size=%d", got.Size)
	}

	const n = 600 // 跨过多轮自适应批量（32→96→288→512），覆盖 keyset 分页
	for i := 0; i < n; i++ {
		k := []byte(fmt.Sprintf("m-%04d", i))
		if _, _ = h.Upsert(k, pgTestDoc(string(k), i)); false {
			t.Fatal("unreachable")
		}
	}
	if h.Len() != n+1 {
		t.Fatalf("len=%d want %d", h.Len(), n+1)
	}
	it := h.Seek([]byte("m-"))
	defer it.Release()
	idx := 0
	for it.Valid() {
		want := fmt.Sprintf("m-%04d", idx)
		if !bytes.Equal(it.Key(), []byte(want)) {
			t.Fatalf("iter index %d key=%q want %q", idx, it.Key(), want)
		}
		if idx == 0 && it.Doc().Size != 0 {
			t.Fatalf("iter doc size=%d", it.Doc().Size)
		}
		idx++
		it.Next()
	}
	if idx != n {
		t.Fatalf("iter count=%d want %d", idx, n)
	}

	delOld, deleted := h.Delete([]byte("k1"))
	if !deleted || delOld == nil || delOld.Size != 2 {
		t.Fatalf("delete: deleted=%v old=%+v", deleted, delOld)
	}
	if _, ok := h.Get([]byte("k1")); ok {
		t.Fatal("k1 still exists after delete")
	}
	if h.Len() != n {
		t.Fatalf("len after delete=%d want %d", h.Len(), n)
	}

	// 事务批处理路径（Engine.applyEvents 会走这条路）
	if err := pg.BeginBatch(); err != nil {
		t.Fatalf("begin batch: %v", err)
	}
	for i := 0; i < 10; i++ {
		k := fmt.Sprintf("batch-%02d", i)
		if _, _ = h.Upsert([]byte(k), pgTestDoc(k, i)); false {
			t.Fatal("unreachable")
		}
	}
	if err := pg.CommitBatch(); err != nil {
		t.Fatalf("commit batch: %v", err)
	}
	if h.Len() != n+10 {
		t.Fatalf("len after batch=%d want %d", h.Len(), n+10)
	}
}

func TestPGEngineApplyAndStatus(t *testing.T) {
	dsn := os.Getenv("GOS3_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("GOS3_TEST_PG_DSN not set")
	}
	dir := t.TempDir()
	// 清空测试库后再起引擎
	tmp, err := newPGStore(Config{Engine: "pg", PGDSN: dsn, Dir: dir})
	if err != nil {
		t.Fatalf("cleanup store: %v", err)
	}
	_ = tmp.Reset(1)
	_ = tmp.Close()

	e, err := NewEngine(Config{Dir: dir, Engine: "pg", PGDSN: dsn}, nil)
	if err != nil {
		t.Fatalf("new engine: %v", err)
	}
	defer e.Close()
	for i := 0; i < 5; i++ {
		k := fmt.Sprintf("e%d", i)
		if err := e.AppendSync(Event{Op: OpPut, Doc: *pgTestDoc(k, i)}); err != nil {
			t.Fatalf("append: %v", err)
		}
	}
	if st := e.Status(); st.Docs != 5 {
		t.Fatalf("docs=%d want 5", st.Docs)
	}
	old, ok := e.ix.primary.Get(primaryKey("b", "e1", "v1"))
	if !ok || old == nil {
		t.Fatalf("get after apply: ok=%v", ok)
	}
}

func pgTestDoc(key string, size int) *Doc {
	return &Doc{
		Bucket:      "b",
		Key:         key,
		VersionID:   "v1",
		Size:        int64(size),
		ModTime:     time.Unix(1700000000+int64(size), 0).UTC(),
		ContentType: "text/plain",
		ETag:        fmt.Sprintf("etag-%d", size),
		Seq:         uint64(size + 1),
		IsLatest:    true,
	}
}
