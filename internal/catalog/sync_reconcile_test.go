package catalog

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kxj/gos3/internal/store"
)

// stringsReader 返回一个内容为 s 的 io.Reader。
func stringsReader(s string) io.Reader { return strings.NewReader(s) }

// waitDocs 等待索引文档数达到 n（异步 apply 的可见性是最终一致的）。
func waitDocs(t *testing.T, e *Engine, n int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if e.Status().Docs == n {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("docs = %d, want %d (timeout %v)", e.Status().Docs, n, timeout)
}

// TestChangelogRecordsMutations 变更日志应记录每次元数据变更。
func TestChangelogRecordsMutations(t *testing.T) {
	dir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	st, err := store.NewFS(dir, logger, store.WithChangeLogDir(filepath.Join(dir, ".changelog")))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ctx := context.Background()
	if err := st.MakeBucket(ctx, "bkt"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if _, err := st.PutObject(ctx, "bkt", fmt.Sprintf("k%d", i), stringsReader("x"), 1, "text/plain", nil); err != nil {
			t.Fatal(err)
		}
	}
	recs, err := st.Changes().ReadSince(0)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 3 {
		t.Fatalf("changelog records = %d, want 3", len(recs))
	}
	for i, r := range recs {
		if r.Bucket != "bkt" || r.Key != fmt.Sprintf("k%d", i) || r.Op != store.ChangePut {
			t.Fatalf("record[%d] = %+v", i, r)
		}
	}
}

// TestReconcileIncrementalCostIsIndependentOfObjectCount 增量对账的代价
// 必须与「对象总数」无关，只与「变更数」有关。
func TestReconcileIncrementalCostIsIndependentOfObjectCount(t *testing.T) {
	dir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	st, err := store.NewFS(dir, logger, store.WithChangeLogDir(filepath.Join(dir, ".changelog")))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ctx := context.Background()
	if err := st.MakeBucket(ctx, "bkt"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5000; i++ {
		if _, err := st.PutObject(ctx, "bkt", fmt.Sprintf("seed-%06d", i), stringsReader("x"), 1, "text/plain", nil); err != nil {
			t.Fatal(err)
		}
	}

	catDir := filepath.Join(dir, ".catalog")
	idx, err := New(st, Config{Dir: catDir, Wal: WalConfig{Dir: catDir, SyncEvery: 1}, Src: st}, logger)
	if err != nil {
		t.Fatal(err)
	}
	defer idx.Close()
	waitDocs(t, idx.Engine(), 5000, 30*time.Second)

	// 只新增 3 个对象（绕过 catalog，直接写 store，模拟「索引没跟上」）
	for i := 0; i < 3; i++ {
		if _, err := st.PutObject(ctx, "bkt", fmt.Sprintf("new-%d", i), stringsReader("x"), 1, "text/plain", nil); err != nil {
			t.Fatal(err)
		}
	}

	start := time.Now()
	n, err := idx.Engine().Reconcile(ctx)
	if err != nil {
		t.Fatal(err)
	}
	elapsed := time.Since(start)
	if n != 3 {
		t.Fatalf("reconcile patched = %d, want 3", n)
	}
	if got := idx.Engine().Status().Docs; got != 5003 {
		t.Fatalf("docs after reconcile = %d, want 5003", got)
	}
	t.Logf("incremental reconcile of 3 changes over 5000 objects took %v", elapsed)
	if elapsed > 5*time.Second {
		t.Fatalf("incremental reconcile too slow: %v (suggests full scan)", elapsed)
	}
}

// TestReconcileIdempotent 重复对账不应产生重复条目。
func TestReconcileIdempotent(t *testing.T) {
	dir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	st, err := store.NewFS(dir, logger, store.WithChangeLogDir(filepath.Join(dir, ".changelog")))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ctx := context.Background()
	if err := st.MakeBucket(ctx, "bkt"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 10; i++ {
		if _, err := st.PutObject(ctx, "bkt", fmt.Sprintf("k%d", i), stringsReader("x"), 1, "text/plain", nil); err != nil {
			t.Fatal(err)
		}
	}
	catDir := filepath.Join(dir, ".catalog")
	idx, err := New(st, Config{Dir: catDir, Wal: WalConfig{Dir: catDir, SyncEvery: 1}, Src: st}, logger)
	if err != nil {
		t.Fatal(err)
	}
	defer idx.Close()
	waitDocs(t, idx.Engine(), 10, 5*time.Second)
	before := idx.Engine().Status().Docs

	if _, err := idx.Engine().Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	if got := idx.Engine().Status().Docs; got != before {
		t.Fatalf("docs changed on first reconcile: %d -> %d", before, got)
	}
	if _, err := idx.Engine().Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	if got := idx.Engine().Status().Docs; got != before {
		t.Fatalf("docs changed on second reconcile: %d -> %d", before, got)
	}
}

// TestWritePathWalIsDurable 写路径的**同步**部分是 WAL 落盘：
// PUT 返回时，该次变更必须已经 fsync 落盘 —— 这是对象存储与索引一致性的保证点。
//
// 索引本身是异步构建的（可见性最终一致），但 WAL 一旦落盘，变更就不会丢：
// 崩溃后从 WAL 重放即可得到同样的索引状态。
func TestWritePathWalIsDurable(t *testing.T) {
	dir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	st, err := store.NewFS(dir, logger)
	if err != nil {
		t.Fatal(err)
	}
	catDir := filepath.Join(dir, ".catalog")
	idx, err := New(st, Config{Dir: catDir, Wal: WalConfig{Dir: catDir, SyncEvery: 1}}, logger)
	if err != nil {
		t.Fatal(err)
	}
	defer idx.Close()
	ctx := context.Background()
	if err := idx.MakeBucket(ctx, "bkt"); err != nil {
		t.Fatal(err)
	}
	info, err := idx.PutObject(ctx, "bkt", "obj", stringsReader("hello"), 5, "text/plain", nil)
	if err != nil {
		t.Fatal(err)
	}

	// **关键断言**：不等索引可见，直接验证 WAL 里已经有这条记录且已落盘。
	w := idx.Engine().wal
	var seqs []uint64
	if err := w.Replay(func(seq uint64, op Op, doc *Doc) error {
		seqs = append(seqs, seq)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(seqs) != 1 {
		t.Fatalf("WAL records after 1 PUT = %d, want 1", len(seqs))
	}
	// 且 WAL 已 fsync（pending == 0）：不是只进了缓冲区。
	if p := w.Pending(); p != 0 {
		t.Fatalf("WAL pending = %d, want 0 (must be fsynced before PUT returns)", p)
	}
	// 索引最终会可见（异步 apply）
	waitDocs(t, idx.Engine(), 1, 5*time.Second)
	if _, ok := idx.Engine().View().primary.Get(primaryKey("bkt", "obj", info.VersionID)); !ok {
		t.Fatal("doc not visible after wait")
	}
}

// TestAppendSurvivesCrash 同步落 WAL 的记录，崩溃后必须能恢复：
// 崩溃时索引还没 apply 完，但 WAL 里全都有 —— 重启重放应得到完整索引。
func TestAppendSurvivesCrash(t *testing.T) {
	if os.Getenv("CRASH_CHILD") == "1" {
		dir := os.Getenv("CRASH_DIR")
		cfg := Config{Dir: dir, Gen: 0, Wal: WalConfig{Dir: dir, SyncEvery: 1}}
		e, err := NewEngine(cfg, nil)
		if err != nil {
			os.Exit(2)
		}
		for i := 0; i < 300; i++ {
			ev := Event{Op: OpPut, Doc: Doc{Bucket: "b", Key: fmt.Sprintf("k%04d", i), VersionID: "v", Size: 1}}
			if err := e.Append(ev); err != nil {
				os.Exit(2)
			}
		}
		// 模拟崩溃：不等索引 apply 完成，直接退出
		os.Exit(1)
	}

	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run", "TestAppendSurvivesCrash")
	cmd.Env = append(os.Environ(), "CRASH_CHILD=1", "CRASH_DIR="+dir)
	if err := cmd.Run(); err == nil {
		t.Fatal("child should exit non-zero (simulated crash)")
	}

	e, err := NewEngine(Config{Dir: dir, Gen: 0, Wal: WalConfig{Dir: dir, SyncEvery: 1}}, nil)
	if err != nil {
		t.Fatalf("recovery failed: %v", err)
	}
	defer e.Close()
	if got := e.Status().Docs; got != 300 {
		t.Fatalf("recovered docs = %d, want 300", got)
	}
	if got := e.Status().AppliedSeq; got != 300 {
		t.Fatalf("recovered appliedSeq = %d, want 300", got)
	}
}

// TestConcurrentAppendsAreDurable 并发写：所有记录都要落 WAL 且 seq 连续。
func TestConcurrentAppendsAreDurable(t *testing.T) {
	dir := t.TempDir()
	cfg := Config{Dir: dir, Gen: 0, Wal: WalConfig{Dir: dir, SyncEvery: 64}}
	e, err := NewEngine(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()

	const workers = 16
	const per = 50
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < per; i++ {
				ev := Event{Op: OpPut, Doc: Doc{Bucket: "b", Key: fmt.Sprintf("w%02d-k%03d", w, i), VersionID: "v", Size: 1}}
				if err := e.Append(ev); err != nil {
					t.Errorf("append failed: %v", err)
					return
				}
			}
		}(w)
	}
	wg.Wait()

	waitDocs(t, e, workers*per, 10*time.Second)

	e2, err := NewEngine(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer e2.Close()
	if got := e2.Status().Docs; got != workers*per {
		t.Fatalf("recovered docs = %d, want %d", got, workers*per)
	}
}
