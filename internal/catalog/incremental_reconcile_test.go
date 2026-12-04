package catalog

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kxj/gos3/internal/store"
)

// countingStore 包装底层 store，统计 StatVersion / WalkVersions 的调用次数。
//
// 用途：证明增量对账走的是「变更日志增量」路径，而不是「全量扫描」路径。
// 全量扫描会调用 WalkVersions 遍历所有对象；增量对账只回查变更涉及的对象。
//
// 注意：必须显式实现 Changes() —— store.Store 接口里没有这个方法，
// 靠内嵌接口拿不到，否则 countingStore 不满足 ReconcileSource。
type countingStore struct {
	store.Store
	statCalls  int
	walkCalls  int
	walkedKeys int
}

func (c *countingStore) Changes() *store.ChangeLog {
	return c.Store.(interface{ Changes() *store.ChangeLog }).Changes()
}

func (c *countingStore) StatVersion(ctx context.Context, bucket, object, versionID string) (store.VersionInfo, error) {
	c.statCalls++
	return c.Store.(interface {
		StatVersion(context.Context, string, string, string) (store.VersionInfo, error)
	}).StatVersion(ctx, bucket, object, versionID)
}

func (c *countingStore) WalkVersions(ctx context.Context, bucket string, fn func(store.VersionInfo) error) error {
	c.walkCalls++
	return c.Store.WalkVersions(ctx, bucket, func(v store.VersionInfo) error {
		c.walkedKeys++
		return fn(v)
	})
}

// TestIncrementalReconcileUsesChangeLog 增量对账必须真的走变更日志路径。
//
// 回归背景：ReconcileSource 接口要求实现 Changes() 与 StatVersion()，
// 但 StatVersion 此前从未被任何 store 实现，导致接口断言恒为 false，
// reconcileByChangeLog 成了死代码，Reconcile 永远退回全量扫描。
//
// 断言：增量对账只回查变更涉及的对象，不遍历全量对象。
func TestIncrementalReconcileUsesChangeLog(t *testing.T) {
	dir := t.TempDir()
	logger := testLogger()
	st, err := store.NewFS(dir, logger, store.WithChangeLogDir(filepath.Join(dir, ".changelog")))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ctx := context.Background()

	if err := st.MakeBucket(ctx, "bkt"); err != nil {
		t.Fatal(err)
	}
	// 存量对象：模拟「早已写入、索引已包含」
	for i := 0; i < 200; i++ {
		if _, err := st.PutObject(ctx, "bkt", fmt.Sprintf("seed-%03d", i), strings.NewReader("x"), 1, "text/plain", nil); err != nil {
			t.Fatal(err)
		}
	}

	catDir := filepath.Join(dir, ".catalog")
	idx, err := New(st, Config{Dir: catDir, Wal: WalConfig{Dir: catDir, SyncEvery: 1}, Src: st}, logger)
	if err != nil {
		t.Fatal(err)
	}
	defer idx.Close()
	waitFor(t, 30*time.Second, func() bool { return idx.Engine().Status().Docs == 200 })

	// 绕过 catalog 直接写 store：制造「索引没跟上」的增量。
	for i := 0; i < 3; i++ {
		if _, err := st.PutObject(ctx, "bkt", fmt.Sprintf("new-%d", i), strings.NewReader("y"), 1, "text/plain", nil); err != nil {
			t.Fatal(err)
		}
	}

	cs := &countingStore{Store: st}
	// 把引擎的数据源换成计数包装器
	idx.Engine().src = cs

	n, err := idx.Engine().Reconcile(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if n != 3 {
		t.Fatalf("reconcile patched = %d, want 3", n)
	}
	if got := idx.Engine().Status().Docs; got != 203 {
		t.Fatalf("docs after reconcile = %d, want 203", got)
	}
	// 关键断言：走的是增量路径，没有全量扫描。
	if cs.walkCalls != 0 {
		t.Fatalf("incremental reconcile walked all objects (walkCalls=%d, walkedKeys=%d) — fell back to full scan",
			cs.walkCalls, cs.walkedKeys)
	}
	if cs.statCalls != 3 {
		t.Fatalf("statCalls = %d, want 3 (only changed objects should be re-read)", cs.statCalls)
	}
}

// TestReconcileCursorGapFallsBackToScan 变更日志不连续时必须退回全量扫描。
//
// 回归背景：此前游标断裂会被静默忽略，增量对账会漏掉变更却仍然推进游标，
// 导致索引永久缺条目且无法自愈。
func TestReconcileCursorGapFallsBackToScan(t *testing.T) {
	dir := t.TempDir()
	logger := testLogger()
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
		if _, err := st.PutObject(ctx, "bkt", fmt.Sprintf("seed-%02d", i), strings.NewReader("x"), 1, "text/plain", nil); err != nil {
			t.Fatal(err)
		}
	}

	catDir := filepath.Join(dir, ".catalog")
	idx, err := New(st, Config{Dir: catDir, Wal: WalConfig{Dir: catDir, SyncEvery: 1}, Src: st}, logger)
	if err != nil {
		t.Fatal(err)
	}
	defer idx.Close()
	waitFor(t, 30*time.Second, func() bool { return idx.Engine().Status().Docs == 10 })

	// 制造「索引缺一条」：绕过 catalog 写入新对象。
	if _, err := st.PutObject(ctx, "bkt", "orphan", strings.NewReader("z"), 1, "text/plain", nil); err != nil {
		t.Fatal(err)
	}

	// 人为把游标推进到未来：模拟变更日志中间有记录丢失。
	idx.Engine().mu.Lock()
	idx.Engine().reconState.ChangeSeq = 100
	idx.Engine().mu.Unlock()

	// 增量路径应检测到游标断裂并退回全量扫描；全量扫描能补上缺失的对象。
	if _, err := idx.Engine().Reconcile(ctx); err != nil {
		t.Fatalf("reconcile should fall back to scan, got error: %v", err)
	}
	// 全量扫描后，缺失的对象必须出现在索引里（任意版本）。
	waitFor(t, 10*time.Second, func() bool {
		it := idx.Engine().View().primary.Seek(encodeKeys("bkt", "orphan"))
		defer it.Release()
		return it.Valid()
	})
}

// TestReconcilePatchIsDurable 增量对账的补丁必须落 WAL。
//
// 回归背景：此前对账补丁只改内存索引、不写 WAL，而游标却会推进，
// 崩溃后会出现「游标已推进、索引没有补丁」——补丁被永久跳过。
func TestReconcilePatchIsDurable(t *testing.T) {
	dir := t.TempDir()
	logger := testLogger()
	st, err := store.NewFS(dir, logger, store.WithChangeLogDir(filepath.Join(dir, ".changelog")))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ctx := context.Background()

	if err := st.MakeBucket(ctx, "bkt"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		if _, err := st.PutObject(ctx, "bkt", fmt.Sprintf("seed-%d", i), strings.NewReader("x"), 1, "text/plain", nil); err != nil {
			t.Fatal(err)
		}
	}

	catDir := filepath.Join(dir, ".catalog")
	idx, err := New(st, Config{Dir: catDir, Wal: WalConfig{Dir: catDir, SyncEvery: 1}, Src: st}, logger)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, 30*time.Second, func() bool { return idx.Engine().Status().Docs == 5 })

	// 绕过 catalog 写入：索引未跟上
	if _, err := st.PutObject(ctx, "bkt", "late", strings.NewReader("y"), 1, "text/plain", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := idx.Engine().Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 10*time.Second, func() bool { return idx.Engine().Status().Docs == 6 })

	// 校验 WAL 里有补丁记录（不依赖索引内存态）。
	//
	// 注意：种子对象是**绕过 catalog** 直接写 store 的，因此它们的写路径
	// 没进 catalog 的 WAL；WAL 里只有「对账补的那一条」。
	w := idx.Engine().wal
	var patched int
	if err := w.Replay(func(seq uint64, op Op, doc *Doc) error {
		if doc.Key == "late" {
			patched++
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if patched == 0 {
		t.Fatal("reconcile patch not found in WAL (patch would be lost on crash)")
	}
	// WAL 必须已 fsync（补丁不能只留在缓冲区里）
	if p := w.Pending(); p != 0 {
		t.Fatalf("WAL pending = %d, want 0 (reconcile patch must be fsynced)", p)
	}
	idx.Close()
}

// TestStatVersionReturnsDeleteMarker StatVersion 必须能返回删除标记。
//
// 删除标记在索引里也是一条 Doc，对账要能看见它；
// 若 StatVersion 对删除标记返回 ErrDeleteMarker，对账会把它当成「对象已删」而误摘。
func TestStatVersionReturnsDeleteMarker(t *testing.T) {
	dir := t.TempDir()
	logger := testLogger()
	st, err := store.NewFS(dir, logger)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ctx := context.Background()

	if err := st.MakeBucket(ctx, "bkt"); err != nil {
		t.Fatal(err)
	}
	if _, err := st.PutObject(ctx, "bkt", "obj", strings.NewReader("x"), 1, "text/plain", nil); err != nil {
		t.Fatal(err)
	}
	res, err := st.DeleteObject(ctx, "bkt", "obj", "")
	if err != nil {
		t.Fatal(err)
	}
	if !res.DeleteMarker {
		t.Fatalf("expected delete marker, got %+v", res)
	}
	vi, err := st.StatVersion(ctx, "bkt", "obj", res.VersionID)
	if err != nil {
		t.Fatalf("StatVersion on delete marker failed: %v", err)
	}
	if !vi.DeleteMarker {
		t.Fatalf("StatVersion should report DeleteMarker=true, got %+v", vi)
	}
}

// TestErasureStatVersionExists Erasure 也必须实现 StatVersion（分布式路径）。
func TestErasureStatVersionExists(t *testing.T) {
	var v any = &store.Erasure{}
	if _, ok := v.(ReconcileSource); !ok {
		t.Fatal("store.Erasure must implement ReconcileSource (distributed mode)")
	}
	var f any = &store.FS{}
	if _, ok := f.(ReconcileSource); !ok {
		t.Fatal("store.FS must implement ReconcileSource")
	}
}

// TestChangeLogCoversAllMutationPaths 变更日志必须覆盖所有元数据变更路径。
//
// 漏一个埋点 = 增量对账漏一条变更 = 索引永久缺条目。
func TestChangeLogCoversAllMutationPaths(t *testing.T) {
	dir := t.TempDir()
	logger := testLogger()
	st, err := store.NewFS(dir, logger, store.WithChangeLogDir(filepath.Join(dir, ".changelog")))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ctx := context.Background()

	if err := st.MakeBucket(ctx, "bkt"); err != nil {
		t.Fatal(err)
	}
	// PUT
	if _, err := st.PutObject(ctx, "bkt", "obj", strings.NewReader("x"), 1, "text/plain", nil); err != nil {
		t.Fatal(err)
	}
	// 打标签
	if err := st.PutObjectTagging(ctx, "bkt", "obj", "", map[string]string{"env": "prod"}); err != nil {
		t.Fatal(err)
	}
	// 删除（生成删除标记）
	if _, err := st.DeleteObject(ctx, "bkt", "obj", ""); err != nil {
		t.Fatal(err)
	}

	recs, err := st.Changes().ReadSince(0)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) < 3 {
		t.Fatalf("changelog records = %d, want >= 3 (put + tagging + delete)", len(recs))
	}
	// seq 必须连续
	for i := 1; i < len(recs); i++ {
		if recs[i].Seq != recs[i-1].Seq+1 {
			t.Fatalf("changelog seq gap: %d -> %d", recs[i-1].Seq, recs[i].Seq)
		}
	}
	// 必须有删除记录
	hasDel := false
	for _, r := range recs {
		if r.Op == store.ChangeDel {
			hasDel = true
		}
	}
	if !hasDel {
		t.Fatal("changelog missing delete record")
	}
}

// TestMaybeFullScanCalibratesCursor 全量校验后游标必须校准到日志末尾。
//
// 回归背景：此前全量校验后游标被重置为 0，导致下一轮增量对账
// 把历史变更全部重放一遍（白做功）。
func TestMaybeFullScanCalibratesCursor(t *testing.T) {
	dir := t.TempDir()
	logger := testLogger()
	st, err := store.NewFS(dir, logger, store.WithChangeLogDir(filepath.Join(dir, ".changelog")))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ctx := context.Background()

	if err := st.MakeBucket(ctx, "bkt"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		if _, err := st.PutObject(ctx, "bkt", fmt.Sprintf("k%d", i), strings.NewReader("x"), 1, "text/plain", nil); err != nil {
			t.Fatal(err)
		}
	}

	catDir := filepath.Join(dir, ".catalog")
	idx, err := New(st, Config{Dir: catDir, Wal: WalConfig{Dir: catDir, SyncEvery: 1}, Src: st}, logger)
	if err != nil {
		t.Fatal(err)
	}
	defer idx.Close()
	waitFor(t, 30*time.Second, func() bool { return idx.Engine().Status().Docs == 5 })

	done, err := idx.Engine().MaybeFullScan(ctx, true)
	if err != nil {
		t.Fatal(err)
	}
	if !done {
		t.Fatal("forced full scan should have run")
	}
	idx.Engine().mu.Lock()
	cursor := idx.Engine().reconState.ChangeSeq
	idx.Engine().mu.Unlock()
	if cursor != st.Changes().Seq() {
		t.Fatalf("cursor after full scan = %d, want %d (changelog tail)", cursor, st.Changes().Seq())
	}
	// 全量校验后索引仍完整
	if got := idx.Engine().Status().Docs; got != 5 {
		t.Fatalf("docs after full scan = %d, want 5", got)
	}
	// 全量校验后不应残留 catalog 临时文件
	entries, _ := os.ReadDir(catDir)
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".tmp") {
			t.Fatalf("leftover temp file after full scan: %s", e.Name())
		}
	}
}
