package catalog

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func rebuildFrom(docs []Doc) RebuildFunc {
	return func(emit func(Event) error) error {
		for _, d := range docs {
			if err := emit(Event{Op: OpPut, Doc: d}); err != nil {
				return err
			}
		}
		return nil
	}
}

func engineCfg(dir string) Config {
	return Config{Dir: dir, Gen: 0, Wal: WalConfig{Dir: dir, SyncEvery: 1}}
}

func TestEngineCleanStart(t *testing.T) {
	dir := t.TempDir()
	e, err := NewEngine(engineCfg(dir), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	st := e.Status()
	if st.Docs != 0 || st.AppliedSeq != 0 || st.Gen != 0 {
		t.Fatalf("clean start status = %+v", st)
	}
}

func TestEngineAppendReopen(t *testing.T) {
	dir := t.TempDir()
	cfg := engineCfg(dir)
	e, _ := NewEngine(cfg, nil)
	for i := 0; i < 10; i++ {
		d := mkDoc("b", fmt.Sprintf("k%02d", i), "v", 0)
		if err := e.Append(Event{Op: OpPut, Doc: d}); err != nil {
			t.Fatal(err)
		}
	}
	e.Close()

	e2, err := NewEngine(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer e2.Close()
	if st := e2.Status(); st.Docs != 10 || st.AppliedSeq != 10 {
		t.Fatalf("after reopen status = %+v, want docs=10 seq=10", st)
	}
	for i := 0; i < 10; i++ {
		if _, ok := e2.View().primary.Get(primaryKey("b", fmt.Sprintf("k%02d", i), "v")); !ok {
			t.Fatalf("doc k%02d missing after reopen", i)
		}
	}
}

func TestEngineSnapshotRecovery(t *testing.T) {
	dir := t.TempDir()
	cfg := engineCfg(dir)
	e, _ := NewEngine(cfg, nil)
	for i := 0; i < 20; i++ {
		e.Append(Event{Op: OpPut, Doc: mkDoc("b", fmt.Sprintf("k%02d", i), "v", 0)})
	}
	if err := e.Snapshot(); err != nil {
		t.Fatal(err)
	}
	for i := 20; i < 25; i++ {
		e.Append(Event{Op: OpPut, Doc: mkDoc("b", fmt.Sprintf("k%02d", i), "v", 0)})
	}
	e.Close()

	e2, err := NewEngine(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer e2.Close()
	if st := e2.Status(); st.Docs != 25 || st.AppliedSeq != 25 {
		t.Fatalf("after snapshot+reopen status = %+v, want docs=25 seq=25", st)
	}
}

func TestEngineGapTriggersRebuild(t *testing.T) {
	dir := t.TempDir()
	// 先写 manifest（gen 0，无快照），再手工造一个带 gap 的 WAL：seq 1、3（缺 2）
	if err := writeManifest(dir, &manifest{Gen: 0, AppliedSeq: 0}); err != nil {
		t.Fatal(err)
	}
	w, _ := NewWal(dir, 0, WalConfig{Dir: dir, SyncEvery: 1})
	w.Append(1, Event{Op: OpPut, Doc: mkDoc("b", "a", "v", 1)})
	w.Append(3, Event{Op: OpPut, Doc: mkDoc("b", "c", "v", 3)})
	w.Close()

	rebuild := rebuildFrom([]Doc{mkDoc("rb", "x", "v1", 0), mkDoc("rb", "y", "v1", 0)})
	e, err := NewEngine(engineCfg(dir), rebuild)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	st := e.Status()
	if st.Gen != 1 {
		t.Fatalf("gen = %d, want 1 (rebuilt)", st.Gen)
	}
	if st.Docs != 2 {
		t.Fatalf("docs = %d, want 2 (from rebuild source)", st.Docs)
	}
	if _, ok := e.View().primary.Get(primaryKey("rb", "x", "v1")); !ok {
		t.Fatal("rebuild doc missing")
	}
}

func TestEngineCRCCorruptTriggersRebuild(t *testing.T) {
	dir := t.TempDir()
	cfg := engineCfg(dir)
	e, _ := NewEngine(cfg, nil)
	for i := 0; i < 5; i++ {
		e.Append(Event{Op: OpPut, Doc: mkDoc("b", fmt.Sprintf("k%d", i), "v", 0)})
	}
	// 快照一次，写出 manifest，让恢复走「有 manifest」的路径
	if err := e.Snapshot(); err != nil {
		t.Fatal(err)
	}
	for i := 5; i < 8; i++ {
		e.Append(Event{Op: OpPut, Doc: mkDoc("b", fmt.Sprintf("k%d", i), "v", 0)})
	}
	e.Close()

	nums, _ := listSegmentNums(dir, 0)
	p := filepath.Join(dir, fmt.Sprintf("wal-0-%06d.wal", nums[len(nums)-1]))
	data, _ := os.ReadFile(p)
	data[len(data)/2] ^= 0xFF
	os.WriteFile(p, data, 0o644)

	rebuild := rebuildFrom([]Doc{mkDoc("rb", "x", "v1", 0)})
	e2, err := NewEngine(cfg, rebuild)
	if err != nil {
		t.Fatal(err)
	}
	defer e2.Close()
	if e2.Status().Gen != 1 || e2.Status().Docs != 1 {
		t.Fatalf("expected rebuild, got %+v", e2.Status())
	}
}

func TestEngineMissingRebuildSource(t *testing.T) {
	dir := t.TempDir()
	cfg := engineCfg(dir)
	e, _ := NewEngine(cfg, nil)
	e.Append(Event{Op: OpPut, Doc: mkDoc("b", "k", "v", 0)})
	e.Close()
	// 破坏 manifest 使恢复需要重建，但 rebuild 为 nil
	os.WriteFile(manifestPath(dir), []byte("{bad json"), 0o644)
	if _, err := NewEngine(cfg, nil); err == nil {
		t.Fatal("expected error when rebuild source is nil")
	}
}

// TestRebuildPurgesOldGenFiles 验证换代后旧代 sst 文件被清掉。
//
// 旧代文件在旧 store 关闭（句柄释放）之后才删：文件被占用时删不掉
// （Windows 上 os.Remove 必然失败），残留会污染下一代。
func TestRebuildPurgesOldGenFiles(t *testing.T) {
	dir := t.TempDir()
	cfg := engineCfg(dir)
	e, err := NewEngine(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		if err := e.Append(Event{Op: OpPut, Doc: mkDoc("b", fmt.Sprintf("k%d", i), "v", 0)}); err != nil {
			t.Fatal(err)
		}
	}
	// 快照会把 memtable 刷成第 0 代的 sst 文件。
	if err := e.Snapshot(); err != nil {
		t.Fatal(err)
	}
	old := sstFiles(t, dir)
	if len(old) == 0 {
		t.Fatal("expected gen-0 sst files before rebuild")
	}
	e.Close()

	// 带重建源重启：正常恢复（不重建），再主动触发一次换代。
	e2, err := NewEngine(cfg, rebuildFrom([]Doc{mkDoc("rb", "x", "v1", 0)}))
	if err != nil {
		t.Fatal(err)
	}
	defer e2.Close()
	if err := e2.fullRebuild(); err != nil {
		t.Fatal(err)
	}
	for _, name := range old {
		if _, err := os.Stat(filepath.Join(dir, name)); !os.IsNotExist(err) {
			t.Fatalf("old gen file %s still present after rebuild (stat err=%v)", name, err)
		}
	}
	newFiles := sstFiles(t, dir)
	if len(newFiles) == 0 {
		t.Fatal("expected new gen sst files after rebuild")
	}
	for _, name := range newFiles {
		if !strings.HasPrefix(name, "sst-1-") {
			t.Fatalf("unexpected file after rebuild: %s", name)
		}
	}
	if st := e2.Status(); st.Gen != 1 || st.Docs != 1 {
		t.Fatalf("after rebuild status = %+v, want gen=1 docs=1", st)
	}
}

// sstFiles 列出目录里的 sst 文件名。
func sstFiles(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), "sst-") && strings.HasSuffix(e.Name(), ".sst") {
			out = append(out, e.Name())
		}
	}
	return out
}

// TestRebuildPrunesOldSnapshots 验证换代后只保留新 MANIFEST 指向的快照。
func TestRebuildPrunesOldSnapshots(t *testing.T) {
	dir := t.TempDir()
	cfg := engineCfg(dir)
	e, err := NewEngine(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Append(Event{Op: OpPut, Doc: mkDoc("b", "k", "v", 0)}); err != nil {
		t.Fatal(err)
	}
	if err := e.Snapshot(); err != nil {
		t.Fatal(err)
	}
	e.Close()
	if _, err := os.Stat(snapshotPath(dir, 0)); err != nil {
		t.Fatalf("expected gen-0 snapshot: %v", err)
	}

	e2, err := NewEngine(cfg, rebuildFrom([]Doc{mkDoc("rb", "x", "v1", 0)}))
	if err != nil {
		t.Fatal(err)
	}
	defer e2.Close()
	if err := e2.fullRebuild(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(snapshotPath(dir, 0)); !os.IsNotExist(err) {
		t.Fatalf("old snapshot should be pruned after rebuild (stat err=%v)", err)
	}
	if _, err := os.Stat(snapshotPath(dir, 1)); err != nil {
		t.Fatalf("new snapshot missing: %v", err)
	}
}

// TestRecoverPrunesOrphanSnapshots 验证启动时清掉不在 MANIFEST 上的快照与 .tmp 残留。
func TestRecoverPrunesOrphanSnapshots(t *testing.T) {
	dir := t.TempDir()
	cfg := engineCfg(dir)
	e, err := NewEngine(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Append(Event{Op: OpPut, Doc: mkDoc("b", "k", "v", 0)}); err != nil {
		t.Fatal(err)
	}
	if err := e.Snapshot(); err != nil {
		t.Fatal(err)
	}
	e.Close()
	for _, name := range []string{"snap-7.sst", "snap-0.sst.tmp"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("junk"), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	e2, err := NewEngine(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer e2.Close()
	if _, err := os.Stat(snapshotPath(dir, 0)); err != nil {
		t.Fatalf("referenced snapshot should be kept: %v", err)
	}
	for _, name := range []string{"snap-7.sst", "snap-0.sst.tmp"} {
		if _, err := os.Stat(filepath.Join(dir, name)); !os.IsNotExist(err) {
			t.Fatalf("%s should be pruned on recover (stat err=%v)", name, err)
		}
	}
	if st := e2.Status(); st.Docs != 1 {
		t.Fatalf("recovered docs = %d, want 1", st.Docs)
	}
}

// TestAppendConcurrentDurable 验证并发写仍满足「返回即持久化」且没有 seq 空洞。
func TestAppendConcurrentDurable(t *testing.T) {
	dir := t.TempDir()
	cfg := engineCfg(dir)
	e, err := NewEngine(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	const writers, per = 16, 64
	total := writers * per
	var wg sync.WaitGroup
	errCh := make(chan error, total)
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < per; i++ {
				d := mkDoc("b", fmt.Sprintf("w%02d-k%03d", w, i), "v", 0)
				if err := e.Append(Event{Op: OpPut, Doc: d}); err != nil {
					errCh <- err
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	e.drainApply()
	if st := e.Status(); st.Docs != total || st.AppliedSeq != uint64(total) {
		t.Fatalf("status = %+v, want docs=%d seq=%d", st, total, total)
	}
	t.Logf("writes=%d fsyncs=%d", total, e.wal.SyncCount())
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}

	// 重开：WAL 重放会检查 seq 连续性，同时确认没有记录丢失。
	e2, err := NewEngine(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer e2.Close()
	if st := e2.Status(); st.Docs != total {
		t.Fatalf("recovered docs = %d, want %d", st.Docs, total)
	}
}

// TestAppendConcurrentWithSnapshot 验证写入与快照轮转并发时，Seal 能正确唤醒
// 正在等 fsync 的写请求，且截断 WAL 不会丢掉未进快照的记录。
func TestAppendConcurrentWithSnapshot(t *testing.T) {
	dir := t.TempDir()
	cfg := engineCfg(dir)
	e, err := NewEngine(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	const writers, per = 8, 64
	total := writers * per
	var wg sync.WaitGroup
	errCh := make(chan error, total)
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < per; i++ {
				d := mkDoc("b", fmt.Sprintf("s%02d-k%03d", w, i), "v", 0)
				if err := e.Append(Event{Op: OpPut, Doc: d}); err != nil {
					errCh <- err
				}
			}
		}(w)
	}
	snapErr := make(chan error, 1)
	go func() { snapErr <- e.Snapshot() }()

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	if err := <-snapErr; err != nil {
		t.Fatal(err)
	}
	e.drainApply()
	if st := e.Status(); st.Docs != total {
		t.Fatalf("status = %+v, want docs=%d", st, total)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}

	e2, err := NewEngine(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer e2.Close()
	if st := e2.Status(); st.Docs != total {
		t.Fatalf("recovered docs = %d, want %d", st.Docs, total)
	}
}
