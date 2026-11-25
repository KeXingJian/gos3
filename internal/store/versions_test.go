package store

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
)

// newVersionedFS 建一个开启了版本控制的 FS store。
func newVersionedFS(t *testing.T) *FS {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	f, err := NewFS(t.TempDir(), logger)
	if err != nil {
		t.Fatalf("NewFS: %v", err)
	}
	ctx := context.Background()
	if err := f.MakeBucket(ctx, "bkt"); err != nil {
		t.Fatalf("MakeBucket: %v", err)
	}
	if err := f.SetBucketVersioning(ctx, "bkt", VersioningEnabled); err != nil {
		t.Fatalf("SetBucketVersioning: %v", err)
	}
	return f
}

// TestListObjectVersionsPagination 校验版本列表翻页不会丢版本：
// 同一个 key 的版本数超过单页上限时，下一页要能从「该 key 内的下一个版本」继续，
// 而不是把整个 key 跳过去。
func TestListObjectVersionsPagination(t *testing.T) {
	f := newVersionedFS(t)
	ctx := context.Background()
	for _, body := range []string{"a", "b", "c"} {
		if _, err := f.PutObject(ctx, "bkt", "k", strings.NewReader(body), 1, "text/plain", nil); err != nil {
			t.Fatalf("PutObject: %v", err)
		}
	}

	// 第一页最多 2 条，落在同一个 key 内。
	page1, err := f.ListObjectVersions(ctx, "bkt", ListOptions{MaxKeys: 2})
	if err != nil {
		t.Fatalf("ListObjectVersions page1: %v", err)
	}
	if len(page1.Versions) != 2 {
		t.Fatalf("page1 versions = %d, want 2", len(page1.Versions))
	}
	if !page1.IsTruncated {
		t.Fatal("page1 should be truncated")
	}

	// 第二页带上 key 游标 + 版本游标，必须拿到剩下的那个版本。
	page2, err := f.ListObjectVersions(ctx, "bkt", ListOptions{
		MaxKeys:         2,
		Marker:          page1.NextKeyMarker,
		VersionIDMarker: page1.NextVersionIDMarker,
	})
	if err != nil {
		t.Fatalf("ListObjectVersions page2: %v", err)
	}
	if len(page2.Versions) != 1 {
		t.Fatalf("page2 versions = %d, want 1", len(page2.Versions))
	}
	if page2.Versions[0].VersionID == page1.Versions[0].VersionID || page2.Versions[0].VersionID == page1.Versions[1].VersionID {
		t.Fatalf("page2 repeated a version from page1: %+v", page2.Versions[0])
	}
}

// TestListObjectVersionsKeyMarkerOnly 校验只给 key 游标（不带版本游标）时，
// 整个 key 被跳过 —— 与 S3 的 key-marker 语义一致。
func TestListObjectVersionsKeyMarkerOnly(t *testing.T) {
	f := newVersionedFS(t)
	ctx := context.Background()
	for _, body := range []string{"a", "b"} {
		if _, err := f.PutObject(ctx, "bkt", "k", strings.NewReader(body), 1, "text/plain", nil); err != nil {
			t.Fatalf("PutObject: %v", err)
		}
	}
	if _, err := f.PutObject(ctx, "bkt", "z", strings.NewReader("z"), 1, "text/plain", nil); err != nil {
		t.Fatalf("PutObject: %v", err)
	}

	res, err := f.ListObjectVersions(ctx, "bkt", ListOptions{MaxKeys: 100, Marker: "k"})
	if err != nil {
		t.Fatalf("ListObjectVersions: %v", err)
	}
	for _, v := range res.Versions {
		if v.Name == "k" {
			t.Fatalf("key 'k' should be skipped by key-marker, got %+v", v)
		}
	}
	if len(res.Versions) != 1 || res.Versions[0].Name != "z" {
		t.Fatalf("versions = %+v, want only 'z'", res.Versions)
	}
}

// TestListVersionsOfObject 校验单对象版本列表：只返回该对象自己的版本，
// 最新版本排在最前并标记 isLatest；删除标记也要带上。
func TestListVersionsOfObject(t *testing.T) {
	f := newVersionedFS(t)
	ctx := context.Background()
	var want []string
	for _, body := range []string{"a", "b", "c"} {
		info, err := f.PutObject(ctx, "bkt", "k", strings.NewReader(body), 1, "text/plain", nil)
		if err != nil {
			t.Fatalf("PutObject: %v", err)
		}
		want = append(want, info.VersionID)
	}
	// 另一个 key 的版本不应出现在结果里。
	if _, err := f.PutObject(ctx, "bkt", "other", strings.NewReader("o"), 1, "text/plain", nil); err != nil {
		t.Fatalf("PutObject: %v", err)
	}

	res, err := f.ListVersionsOfObject(ctx, "bkt", "k")
	if err != nil {
		t.Fatalf("ListVersionsOfObject: %v", err)
	}
	if len(res.Versions) != 3 {
		t.Fatalf("versions = %d, want 3: %+v", len(res.Versions), res.Versions)
	}
	// 版本按时间倒序：最后写入的版本在最前。
	if res.Versions[0].VersionID != want[2] {
		t.Fatalf("first version = %q, want %q", res.Versions[0].VersionID, want[2])
	}
	if !res.Versions[0].IsLatest {
		t.Fatalf("first version should be latest: %+v", res.Versions[0])
	}
	for _, v := range res.Versions {
		if v.Name != "k" {
			t.Fatalf("unexpected key %q in result", v.Name)
		}
	}
}

// TestListVersionsOfObjectDeleteMarker 校验删除产生的删除标记也出现在版本列表里。
func TestListVersionsOfObjectDeleteMarker(t *testing.T) {
	f := newVersionedFS(t)
	ctx := context.Background()
	if _, err := f.PutObject(ctx, "bkt", "k", strings.NewReader("a"), 1, "text/plain", nil); err != nil {
		t.Fatalf("PutObject: %v", err)
	}
	if _, err := f.DeleteObject(ctx, "bkt", "k", ""); err != nil {
		t.Fatalf("DeleteObject: %v", err)
	}

	res, err := f.ListVersionsOfObject(ctx, "bkt", "k")
	if err != nil {
		t.Fatalf("ListVersionsOfObject: %v", err)
	}
	if len(res.Versions) != 2 {
		t.Fatalf("versions = %d, want 2: %+v", len(res.Versions), res.Versions)
	}
	if !res.Versions[0].DeleteMarker {
		t.Fatalf("newest version should be a delete marker: %+v", res.Versions[0])
	}
	if !res.Versions[0].IsLatest {
		t.Fatalf("delete marker should be latest: %+v", res.Versions[0])
	}
}

// TestListVersionsOfObjectNotFound 校验对象不存在时返回 ErrObjectNotFound。
func TestListVersionsOfObjectNotFound(t *testing.T) {
	f := newVersionedFS(t)
	ctx := context.Background()
	if _, err := f.ListVersionsOfObject(ctx, "bkt", "missing"); !errors.Is(err, ErrObjectNotFound) {
		t.Fatalf("err = %v, want ErrObjectNotFound", err)
	}
}
