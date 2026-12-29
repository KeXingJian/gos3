package catalog

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestWalAppendReplay(t *testing.T) {
	dir := t.TempDir()
	cfg := WalConfig{Dir: dir, SyncEvery: 1}
	w, err := NewWal(dir, 1, cfg)
	if err != nil {
		t.Fatal(err)
	}
	const n = 100
	for i := 0; i < n; i++ {
		d := Doc{Bucket: "b", Key: fmt.Sprintf("k%03d", i), VersionID: "v", Size: int64(i), IsLatest: true}
		if err := w.Append(uint64(i+1), Event{Op: OpPut, Doc: d}); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	// 重新打开（模拟重启），重放
	w2, err := NewWal(dir, 1, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer w2.Close()
	var got []uint64
	err = w2.Replay(func(seq uint64, op Op, doc *Doc) error {
		got = append(got, seq)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != n {
		t.Fatalf("replayed %d, want %d", len(got), n)
	}
	for i := 0; i < n; i++ {
		if got[i] != uint64(i+1) {
			t.Fatalf("seq[%d]=%d, want %d", i, got[i], i+1)
		}
	}
}

func TestWalSealRotation(t *testing.T) {
	dir := t.TempDir()
	cfg := WalConfig{Dir: dir, SyncEvery: 1, SegDocs: 3}
	w, _ := NewWal(dir, 1, cfg)
	for i := 0; i < 10; i++ {
		// 用 AppendDurable：段封口（滚动新段）发生在持久化路径上。
		w.AppendDurable(uint64(i+1), Event{Op: OpPut, Doc: Doc{Bucket: "b", Key: "k", VersionID: fmt.Sprintf("v%d", i)}})
	}
	w.Close()
	if len(w.Segments()) < 3 {
		t.Fatalf("segments = %d, want >= 3", len(w.Segments()))
	}
	w2, _ := NewWal(dir, 1, cfg)
	defer w2.Close()
	cnt := 0
	w2.Replay(func(seq uint64, op Op, doc *Doc) error { cnt++; return nil })
	if cnt != 10 {
		t.Fatalf("replayed %d, want 10", cnt)
	}
}

func TestWalTruncate(t *testing.T) {
	dir := t.TempDir()
	cfg := WalConfig{Dir: dir, SyncEvery: 1, SegDocs: 2}
	w, _ := NewWal(dir, 1, cfg)
	for i := 0; i < 6; i++ {
		w.AppendDurable(uint64(i+1), Event{Op: OpPut, Doc: Doc{Bucket: "b", Key: "k", VersionID: fmt.Sprintf("v%d", i)}})
	}
	w.Close()
	before := len(w.Segments())
	// 新的截断语义按**段号**回收（跨进程重启也成立）：
	// 段号 < num 的段一定在快照点之前封口，内容已被快照覆盖。
	if err := w.TruncateBelow(w.CurNum()); err != nil {
		t.Fatal(err)
	}
	if len(w.Segments()) >= before {
		t.Fatalf("truncate removed nothing: before=%d after=%d", before, len(w.Segments()))
	}
	w2, _ := NewWal(dir, 1, cfg)
	defer w2.Close()
	var got []uint64
	w2.Replay(func(seq uint64, op Op, doc *Doc) error { got = append(got, seq); return nil })
	for _, s := range got {
		if s <= 4 {
			t.Fatalf("truncate left seq %d", s)
		}
	}
}

// TestWalTruncateRemovesEmptyAndKeepsCurrent 验证：
//  1. 异常退出遗留的 0 字节旧段会被 TruncateThrough 回收；
//  2. 当前活动段即使 lastSeq <= maxSeq 也不会被删除。
func TestWalTruncateRemovesEmptyAndKeepsCurrent(t *testing.T) {
	dir := t.TempDir()
	cfg := WalConfig{Dir: dir, SyncEvery: 1, SegDocs: 2}
	w, err := NewWal(dir, 1, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	for i := 1; i <= 5; i++ {
		if err := w.AppendDurable(uint64(i), Event{Op: OpPut, Doc: Doc{Bucket: "b", Key: "k", VersionID: fmt.Sprintf("v%d", i)}}); err != nil {
			t.Fatal(err)
		}
	}
	emptyPath := filepath.Join(dir, "wal-1-000099.wal")
	if err := os.WriteFile(emptyPath, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	curNum := w.CurNum()
	if err := w.TruncateThrough(100); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(emptyPath); !os.IsNotExist(err) {
		t.Fatalf("empty segment not removed: %v", err)
	}
	if _, err := os.Stat(w.segFileName(curNum)); err != nil {
		t.Fatalf("current segment removed: %v", err)
	}
	var got []uint64
	if err := w.Replay(func(seq uint64, op Op, doc *Doc) error {
		got = append(got, seq)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0] != 5 {
		t.Fatalf("replayed %v, want [5]", got)
	}
}

// TestWalNewCleansEmptySegments 验证重启打开 WAL 时会清掉历史 0 字节空段。
func TestWalNewCleansEmptySegments(t *testing.T) {
	dir := t.TempDir()
	cfg := WalConfig{Dir: dir, SyncEvery: 1}
	for _, num := range []int{1, 3} {
		if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("wal-1-%06d.wal", num)), nil, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	w, err := NewWal(dir, 1, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	for _, num := range []int{1, 3} {
		p := filepath.Join(dir, fmt.Sprintf("wal-1-%06d.wal", num))
		if _, err := os.Stat(p); !os.IsNotExist(err) {
			t.Fatalf("empty segment %d not removed: %v", num, err)
		}
	}
}

func TestWalGroupCommitDurability(t *testing.T) {
	dir := t.TempDir()
	cfg := WalConfig{Dir: dir, SyncEvery: 5, SyncTimeout: time.Hour}
	w, _ := NewWal(dir, 1, cfg)
	for i := 0; i < 3; i++ {
		w.Append(uint64(i+1), Event{Op: OpPut, Doc: Doc{Bucket: "b", Key: "k", VersionID: "v"}})
	}
	// 此时 pending=3 < 5，尚未自动 sync；显式 Sync 后应可重放
	if err := w.Sync(); err != nil {
		t.Fatal(err)
	}
	w.Close()
	w2, _ := NewWal(dir, 1, cfg)
	defer w2.Close()
	cnt := 0
	w2.Replay(func(seq uint64, op Op, doc *Doc) error { cnt++; return nil })
	if cnt != 3 {
		t.Fatalf("replayed %d, want 3", cnt)
	}
}

// TestWaitDurableBatchesConcurrentWaiters 验证多个等待者共享同一次 fsync。
//
// 所有记录先进入缓冲，再由 N 个 waiter 同时等持久化：第一个 leader 的
// target 覆盖全部记录，其余 waiter 醒来时 syncedSeq 已越过自己的 seq。
func TestWaitDurableBatchesConcurrentWaiters(t *testing.T) {
	dir := t.TempDir()
	cfg := WalConfig{Dir: dir, SyncEvery: 1}
	w, err := NewWal(dir, 1, cfg)
	if err != nil {
		t.Fatal(err)
	}
	const n = 64
	for i := 1; i <= n; i++ {
		d := Doc{Bucket: "b", Key: fmt.Sprintf("k%03d", i), VersionID: "v", IsLatest: true}
		if err := w.Append(uint64(i), Event{Op: OpPut, Doc: d}); err != nil {
			t.Fatal(err)
		}
	}

	start := make(chan struct{})
	errCh := make(chan error, n)
	var wg sync.WaitGroup
	for i := 1; i <= n; i++ {
		wg.Add(1)
		go func(seq uint64) {
			defer wg.Done()
			<-start
			errCh <- w.WaitDurable(seq)
		}(uint64(i))
	}
	close(start)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatal(err)
		}
	}
	if got := w.SyncCount(); got != 1 {
		t.Fatalf("fsync count = %d, want 1 (all waiters should share one fsync)", got)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

// TestWaitDurableDuringSeal 验证封口期间等待持久化的调用不会报 errWalSealing，
// 而是等封口把当前段刷盘后按 syncedSeq 判定成功。
func TestWaitDurableDuringSeal(t *testing.T) {
	dir := t.TempDir()
	w, err := NewWal(dir, 1, WalConfig{Dir: dir, SyncEvery: 1})
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 20; i++ {
		seq := uint64(i)
		d := Doc{Bucket: "b", Key: fmt.Sprintf("k%03d", i), VersionID: "v", IsLatest: true}
		if err := w.Append(seq, Event{Op: OpPut, Doc: d}); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- w.WaitDurable(seq) }()
		if err := w.seal(); err != nil {
			t.Fatal(err)
		}
		if err := <-done; err != nil {
			t.Fatalf("WaitDurable(%d) during seal: %v", seq, err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}
