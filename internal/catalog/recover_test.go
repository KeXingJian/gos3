package catalog

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

// TestRecoverUsesBackendFiles 验证常规重启**不做全量物化**：
//
// 索引层与后端是同一个 store 实例；旧数据留在磁盘的 sst 文件里，
// 内存表里只有 WAL 尾巴那几条 —— 恢复成本与文件数相关，与条数无关。
func TestRecoverUsesBackendFiles(t *testing.T) {
	dir := t.TempDir()
	cfg := engineCfg(dir)
	e, err := NewEngine(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 10; i++ {
		if err := e.Append(Event{Op: OpPut, Doc: mkDoc("b", fmt.Sprintf("k%02d", i), "v", 0)}); err != nil {
			t.Fatal(err)
		}
	}
	// 快照：刷盘（写 sst）+ 截断 WAL。
	if err := e.Snapshot(); err != nil {
		t.Fatal(err)
	}
	// WAL 尾巴：1 条，落在快照之后。
	if err := e.Append(Event{Op: OpPut, Doc: mkDoc("b", "tail", "v", 0)}); err != nil {
		t.Fatal(err)
	}
	e.Close()

	e2, err := NewEngine(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer e2.Close()

	// 索引层与后端必须是同一个实例：否则文件被加载进一个没人查询的 store。
	if e2.ix.store != e2.store {
		t.Fatal("index and store must be the same instance after recovery")
	}
	lsm, ok := e2.store.(*lsmStore)
	if !ok {
		t.Fatalf("expected lsm store, got %T", e2.store)
	}
	// 旧数据在磁盘层（sst），内存表里只有 WAL 尾巴那 1 条。
	if n := lsm.mem(KeyPrimary).Len(); n != 1 {
		t.Fatalf("memtable entries = %d, want 1 (only the WAL tail)", n)
	}
	if len(lsm.levels[0]) == 0 {
		t.Fatal("expected recovered sst files in level 0")
	}
	if st := e2.Status(); st.Docs != 11 {
		t.Fatalf("recovered docs = %d, want 11", st.Docs)
	}
	// 恢复出来的文件清单要接着往后传，否则下次写 manifest 会写成空清单
	//（清单空了 = 下次重启后端结构为空 = 索引为空）。
	if len(e2.files) == 0 {
		t.Fatal("recovered file list must be kept for the next manifest")
	}
}

// TestRecoverFallsBackToSnapshot 验证后端结构损坏时回退到快照物化。
//
// 兜底路径必须给出与正常路径**一致**的索引内容（快照 + WAL 尾巴）。
func TestRecoverFallsBackToSnapshot(t *testing.T) {
	dir := t.TempDir()
	cfg := engineCfg(dir)
	e, err := NewEngine(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 10; i++ {
		if err := e.Append(Event{Op: OpPut, Doc: mkDoc("b", fmt.Sprintf("k%02d", i), "v", 0)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := e.Snapshot(); err != nil {
		t.Fatal(err)
	}
	if err := e.Append(Event{Op: OpPut, Doc: mkDoc("b", "tail", "v", 0)}); err != nil {
		t.Fatal(err)
	}
	e.Close()

	// 破坏一个 sst 文件 → 后端结构不可用 → 走快照兜底。
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	broken := ""
	for _, ent := range entries {
		name := ent.Name()
		if len(name) > 4 && name[:4] == "sst-" && filepath.Ext(name) == ".sst" {
			broken = name
			break
		}
	}
	if broken == "" {
		t.Fatal("expected sst files after snapshot")
	}
	p := filepath.Join(dir, broken)
	data, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)/2] ^= 0xFF
	if err := os.WriteFile(p, data, 0o644); err != nil {
		t.Fatal(err)
	}

	e2, err := NewEngine(cfg, nil)
	if err != nil {
		t.Fatalf("recovery via snapshot fallback failed: %v", err)
	}
	defer e2.Close()
	if st := e2.Status(); st.Docs != 11 {
		t.Fatalf("recovered docs = %d, want 11 (snapshot + WAL tail)", st.Docs)
	}
	if _, ok := e2.View().primary.Get(primaryKey("b", "tail", "v")); !ok {
		t.Fatal("WAL tail doc missing after snapshot fallback")
	}
}
