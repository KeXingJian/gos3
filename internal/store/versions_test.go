package store

import (
	"context"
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
