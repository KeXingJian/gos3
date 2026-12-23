package catalog

import (
	"bytes"
	"fmt"
	"testing"
)

func fillLSMLevel0(t *testing.T, st *lsmStore, n int) {
	t.Helper()
	h := st.ks(KeyPrimary)
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("k%02d", i)
		d := mkDoc("b", key, "v1", uint64(i+1))
		h.Upsert([]byte(key), &d)
		if _, err := st.Flush(); err != nil {
			t.Fatalf("flush %d: %v", i, err)
		}
	}
}

func assertAllKeysReadable(t *testing.T, st *lsmStore, n int) {
	t.Helper()
	h := st.ks(KeyPrimary)
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("k%02d", i)
		if _, ok := h.Get([]byte(key)); !ok {
			t.Fatalf("key %s missing after compaction", key)
		}
	}
}

// TestLSMCompactionScheduleSeparatesFromExecution 验证调度只投递信号，
// 真正合并要等后台执行器调用 compactOnce/drainCompaction 才发生。
func TestLSMCompactionScheduleSeparatesFromExecution(t *testing.T) {
	raw, err := newLSMStore(Config{Dir: t.TempDir(), Gen: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	st := raw.(*lsmStore)

	scheduled := 0
	st.setCompactNotify(func() { scheduled++ })

	fillLSMLevel0(t, st, lsmLevelSizes[0]+1)

	if scheduled == 0 {
		t.Fatal("expected compaction schedule notification")
	}
	if st.Stats().Compactions != 0 {
		t.Fatalf("compaction should not run before executor, got %d", st.Stats().Compactions)
	}
	if !st.needsCompaction() {
		t.Fatal("expected pending compaction after L0 exceeded threshold")
	}
	if n := len(st.levels[0]); n != lsmLevelSizes[0]+1 {
		t.Fatalf("L0 files = %d, want %d before execution", n, lsmLevelSizes[0]+1)
	}

	if err := st.drainCompaction(); err != nil {
		t.Fatalf("drain compaction: %v", err)
	}
	if st.Stats().Compactions != 1 {
		t.Fatalf("compactions = %d, want 1", st.Stats().Compactions)
	}
	if st.needsCompaction() {
		t.Fatal("expected no pending compaction after drain")
	}
	if n := len(st.levels[0]); n != lsmLevelSizes[0] {
		t.Fatalf("L0 files = %d, want %d after compaction", n, lsmLevelSizes[0])
	}
	if n := len(st.levels[1]); n != 1 {
		t.Fatalf("L1 files = %d, want 1 after compaction", n)
	}
	assertAllKeysReadable(t, st, lsmLevelSizes[0]+1)
}

// TestLSMCompactionSyncFallbackWithoutExecutor 验证独立后端（没有后台执行器）
// 仍保持同步合并语义。
func TestLSMCompactionSyncFallbackWithoutExecutor(t *testing.T) {
	raw, err := newLSMStore(Config{Dir: t.TempDir(), Gen: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	st := raw.(*lsmStore)

	fillLSMLevel0(t, st, lsmLevelSizes[0]+1)

	if st.Stats().Compactions != 1 {
		t.Fatalf("compactions = %d, want 1", st.Stats().Compactions)
	}
	if st.needsCompaction() {
		t.Fatal("expected compaction complete after synchronous fallback")
	}
	if n := len(st.levels[1]); n != 1 {
		t.Fatalf("L1 files = %d, want 1 after compaction", n)
	}
	assertAllKeysReadable(t, st, lsmLevelSizes[0]+1)
}

// TestLSMAsyncFlushKeepsDataVisible 验证达到阈值后后台异步 flush 期间，
// Get/Seek 仍能读到已冻结但尚未发布为 L0 SSTable 的键，且最终文件落盘。
func TestLSMAsyncFlushKeepsDataVisible(t *testing.T) {
	raw, err := newLSMStore(Config{Dir: t.TempDir(), Gen: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	st := raw.(*lsmStore)
	h := st.ks(KeyPrimary)
	for i := 0; i < lsmMemtableMax; i++ {
		key := fmt.Sprintf("k%05d", i)
		d := mkDoc("b", key, "v1", uint64(i+1))
		h.Upsert([]byte(key), &d)
	}
	// 达到阈值后当前 memtable 已冻结并交给后台 flusher；立即点查/扫描都必须可见。
	for _, i := range []int{0, lsmMemtableMax / 2, lsmMemtableMax - 1} {
		key := fmt.Sprintf("k%05d", i)
		if d, ok := h.Get([]byte(key)); !ok || d.Key != key {
			t.Fatalf("key %s missing during async flush: ok=%v doc=%v", key, ok, d)
		}
	}
	it := h.Seek([]byte("k00000"))
	if !it.Valid() || !bytes.HasPrefix(it.Key(), []byte("k00000")) {
		t.Fatalf("seek missing first key during async flush")
	}
	it.Release()

	if err := st.waitFrozenFlushes(); err != nil {
		t.Fatalf("wait frozen flushes: %v", err)
	}
	if n := len(st.levels[0]); n != 1 {
		t.Fatalf("L0 files = %d, want 1", n)
	}
	for _, i := range []int{0, lsmMemtableMax / 2, lsmMemtableMax - 1} {
		key := fmt.Sprintf("k%05d", i)
		if _, ok := h.Get([]byte(key)); !ok {
			t.Fatalf("key %s missing after async flush", key)
		}
	}
}
