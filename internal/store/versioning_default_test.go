package store

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"strings"
	"testing"
)

// newDefaultFS 建一个默认配置的 FS store（默认开启版本控制）。
func newDefaultFS(t *testing.T) *FS {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	f, err := NewFS(t.TempDir(), logger)
	if err != nil {
		t.Fatalf("NewFS: %v", err)
	}
	return f
}

// TestNewBucketVersioningEnabledByDefault 校验新建 bucket 默认开启版本控制：
// GetBucketVersioning 返回 Enabled，写入对象拿到真实版本号而不是 "null"。
func TestNewBucketVersioningEnabledByDefault(t *testing.T) {
	ctx := context.Background()
	f := newDefaultFS(t)

	if err := f.MakeBucket(ctx, "bkt"); err != nil {
		t.Fatalf("MakeBucket: %v", err)
	}
	state, err := f.GetBucketVersioning(ctx, "bkt")
	if err != nil {
		t.Fatalf("GetBucketVersioning: %v", err)
	}
	if state != VersioningEnabled {
		t.Fatalf("versioning = %q, want %q", state, VersioningEnabled)
	}

	info, err := f.PutObject(ctx, "bkt", "obj", strings.NewReader("v1"), 2, "text/plain", nil)
	if err != nil {
		t.Fatalf("PutObject: %v", err)
	}
	if info.VersionID == "" || info.VersionID == NullVersionID {
		t.Fatalf("version id = %q, want a real version id", info.VersionID)
	}
}

// TestNewBucketKeepsOldVersionReadable 校验默认版本控制下覆盖写不会丢旧版本：
// 旧版本仍能按版本号读回，内容是写入时的内容。
func TestNewBucketKeepsOldVersionReadable(t *testing.T) {
	ctx := context.Background()
	f := newDefaultFS(t)
	if err := f.MakeBucket(ctx, "bkt"); err != nil {
		t.Fatalf("MakeBucket: %v", err)
	}

	v1, err := f.PutObject(ctx, "bkt", "obj", strings.NewReader("one"), 3, "text/plain", nil)
	if err != nil {
		t.Fatalf("PutObject v1: %v", err)
	}
	v2, err := f.PutObject(ctx, "bkt", "obj", strings.NewReader("two"), 3, "text/plain", nil)
	if err != nil {
		t.Fatalf("PutObject v2: %v", err)
	}
	if v1.VersionID == v2.VersionID {
		t.Fatal("version ids must differ")
	}

	// 旧版本按版本号仍可读。
	rc, _, err := f.GetObject(ctx, "bkt", "obj", v1.VersionID)
	if err != nil {
		t.Fatalf("GetObject(v1): %v", err)
	}
	defer func() { _ = rc.Close() }()
	data, _ := io.ReadAll(rc)
	if string(data) != "one" {
		t.Fatalf("v1 body = %q, want one", string(data))
	}
}

// TestNewBucketDeleteCreatesDeleteMarker 校验默认版本控制下删除生成删除标记：
// 最新版本不可见，但历史版本仍在，可按版本号读回。
func TestNewBucketDeleteCreatesDeleteMarker(t *testing.T) {
	ctx := context.Background()
	f := newDefaultFS(t)
	if err := f.MakeBucket(ctx, "bkt"); err != nil {
		t.Fatalf("MakeBucket: %v", err)
	}

	info, err := f.PutObject(ctx, "bkt", "obj", strings.NewReader("payload"), 7, "text/plain", nil)
	if err != nil {
		t.Fatalf("PutObject: %v", err)
	}
	res, err := f.DeleteObject(ctx, "bkt", "obj", "")
	if err != nil {
		t.Fatalf("DeleteObject: %v", err)
	}
	if !res.DeleteMarker {
		t.Fatal("delete should create a delete marker")
	}

	// 最新版本被删除标记遮住。
	if _, _, err := f.GetObject(ctx, "bkt", "obj", ""); err != ErrDeleteMarker {
		t.Fatalf("GetObject latest = %v, want ErrDeleteMarker", err)
	}
	// 普通对象列表不再包含它。
	list, err := f.ListObjects(ctx, "bkt", ListOptions{})
	if err != nil {
		t.Fatalf("ListObjects: %v", err)
	}
	if len(list.Objects) != 0 {
		t.Fatalf("ListObjects = %+v, want empty", list.Objects)
	}
	// 旧版本仍可按版本号读回。
	rc, _, err := f.GetObject(ctx, "bkt", "obj", info.VersionID)
	if err != nil {
		t.Fatalf("GetObject(old version): %v", err)
	}
	defer func() { _ = rc.Close() }()
	data, _ := io.ReadAll(rc)
	if string(data) != "payload" {
		t.Fatalf("old version body = %q, want payload", string(data))
	}
}

// TestVersioningDefaultDisabled 校验可以通过选项关掉默认版本控制：
// 此时对象用 "null" 版本号，写入响应里不暴露版本号。
func TestVersioningDefaultDisabled(t *testing.T) {
	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	f, err := NewFS(t.TempDir(), logger, WithVersioningDefault(VersioningDisabled))
	if err != nil {
		t.Fatalf("NewFS: %v", err)
	}
	if err := f.MakeBucket(ctx, "bkt"); err != nil {
		t.Fatalf("MakeBucket: %v", err)
	}
	state, err := f.GetBucketVersioning(ctx, "bkt")
	if err != nil {
		t.Fatalf("GetBucketVersioning: %v", err)
	}
	if state != VersioningDisabled {
		t.Fatalf("versioning = %q, want disabled", state)
	}
	info, err := f.PutObject(ctx, "bkt", "obj", strings.NewReader("x"), 1, "text/plain", nil)
	if err != nil {
		t.Fatalf("PutObject: %v", err)
	}
	if info.VersionID != "" {
		t.Fatalf("version id = %q, want empty (non-versioned bucket hides it)", info.VersionID)
	}
}

// TestVersioningDefaultSuspended 校验默认状态可以是 Suspended：
// 挂起态用 "null" 版本号并覆盖写，不产生新版本。
func TestVersioningDefaultSuspended(t *testing.T) {
	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	f, err := NewFS(t.TempDir(), logger, WithVersioningDefault(VersioningSuspended))
	if err != nil {
		t.Fatalf("NewFS: %v", err)
	}
	if err := f.MakeBucket(ctx, "bkt"); err != nil {
		t.Fatalf("MakeBucket: %v", err)
	}
	state, err := f.GetBucketVersioning(ctx, "bkt")
	if err != nil {
		t.Fatalf("GetBucketVersioning: %v", err)
	}
	if state != VersioningSuspended {
		t.Fatalf("versioning = %q, want suspended", state)
	}
}

// TestLegacyBucketWithoutConfigUsesDefault 校验「没有版本控制配置文件」的旧 bucket
// （升级前建的）也按服务端默认状态处理，而不是回落到「未开启版本控制」。
func TestLegacyBucketWithoutConfigUsesDefault(t *testing.T) {
	ctx := context.Background()
	f := newDefaultFS(t)
	// 手工造一个只有元数据目录、没有 .bucket.json 的旧 bucket。
	if err := os.MkdirAll(f.bucketMetaDir("legacy"), 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	state, err := f.GetBucketVersioning(ctx, "legacy")
	if err != nil {
		t.Fatalf("GetBucketVersioning: %v", err)
	}
	if state != VersioningEnabled {
		t.Fatalf("versioning = %q, want %q (legacy bucket follows default)", state, VersioningEnabled)
	}
}

// TestNormalizeVersioning 校验版本控制状态的归一化：接受大小写与常见别名，
// 非法值返回 ErrInvalidVersioning。
func TestNormalizeVersioning(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"Enabled", VersioningEnabled},
		{"enabled", VersioningEnabled},
		{" ENABLED ", VersioningEnabled},
		{"Suspended", VersioningSuspended},
		{"suspended", VersioningSuspended},
		{"", VersioningDisabled},
		{"Disabled", VersioningDisabled},
		{"disabled", VersioningDisabled},
		{"off", VersioningDisabled},
		{"false", VersioningDisabled},
	}
	for _, c := range cases {
		got, err := NormalizeVersioning(c.in)
		if err != nil {
			t.Fatalf("NormalizeVersioning(%q) error = %v", c.in, err)
		}
		if got != c.want {
			t.Fatalf("NormalizeVersioning(%q) = %q, want %q", c.in, got, c.want)
		}
	}
	if _, err := NormalizeVersioning("bogus"); err != ErrInvalidVersioning {
		t.Fatalf("NormalizeVersioning(bogus) = %v, want ErrInvalidVersioning", err)
	}
}

// TestErasureBucketVersioningEnabledByDefault 校验纠删码后端新建 bucket 也默认开启版本控制。
func TestErasureBucketVersioningEnabledByDefault(t *testing.T) {
	ctx := context.Background()
	e, _ := newTestErasure(t, 4, 2, 2)
	mustMakeBucket(t, e, "bkt")

	state, err := e.GetBucketVersioning(ctx, "bkt")
	if err != nil {
		t.Fatalf("GetBucketVersioning: %v", err)
	}
	if state != VersioningEnabled {
		t.Fatalf("versioning = %q, want %q", state, VersioningEnabled)
	}

	v1 := mustPut(t, e, "bkt", "obj", "one")
	v2 := mustPut(t, e, "bkt", "obj", "two")
	if v1.VersionID == v2.VersionID {
		t.Fatal("version ids must differ")
	}
	// 旧版本可读。
	rc, _, err := e.GetObject(ctx, "bkt", "obj", v1.VersionID)
	if err != nil {
		t.Fatalf("GetObject(v1): %v", err)
	}
	defer func() { _ = rc.Close() }()
	data, _ := io.ReadAll(rc)
	if string(data) != "one" {
		t.Fatalf("v1 body = %q, want one", string(data))
	}
}

// TestErasureVersioningQuorum 校验纠删码后端读版本控制状态时按法定人数归约：
// 只有一块盘上的配置不足以改变全局状态（否则单盘脏数据就能决定所有节点的行为）。
func TestErasureVersioningQuorum(t *testing.T) {
	ctx := context.Background()
	e, disks := newTestErasure(t, 4, 2, 2)
	mustMakeBucket(t, e, "bkt")

	// 正常状态：所有盘一致，读法定人数满足。
	if got, err := e.GetBucketVersioning(ctx, "bkt"); err != nil || got != VersioningEnabled {
		t.Fatalf("versioning = %q err = %v, want Enabled", got, err)
	}

	// 篡改单块盘：只有 1 份达到 Disabled，读法定人数（2）不满足，
	// 应回退为「未开启版本控制」而不是被单盘数据带偏。
	data, _ := json.Marshal(fsBucketConfig{Versioning: VersioningDisabled})
	disks[0].putFile(diskBucketConfigPath("bkt"), data)
	if got, err := e.GetBucketVersioning(ctx, "bkt"); err != nil || got != VersioningEnabled {
		t.Fatalf("single-disk tamper changed state: versioning = %q err = %v, want Enabled", got, err)
	}
}
