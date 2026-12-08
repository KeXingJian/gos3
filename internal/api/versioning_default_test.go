package api

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/kxj/gos3/internal/store"
)

// newVersioningHandler 建一个带真实 store 的 handler（默认开启版本控制）。
func newVersioningHandler(t *testing.T) *Handler {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	st, err := store.NewFS(t.TempDir(), logger)
	if err != nil {
		t.Fatalf("NewFS: %v", err)
	}
	if err := st.MakeBucket(context.Background(), "demo"); err != nil {
		t.Fatalf("MakeBucket: %v", err)
	}
	return &Handler{Store: st, Logger: logger}
}

// TestGetBucketVersioningEnabledByDefault 校验新建 bucket 的 GET ?versioning
// 直接返回 Enabled（默认开启版本控制），无需再发一次 PUT ?versioning。
func TestGetBucketVersioningEnabledByDefault(t *testing.T) {
	h := newVersioningHandler(t)

	req := httptest.NewRequest(http.MethodGet, "/demo?versioning", nil)
	rec := httptest.NewRecorder()
	h.GetBucketVersioning(rec, req, "demo")

	if rec.Code != http.StatusOK {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "<Status>Enabled</Status>") {
		t.Fatalf("body=%s, want Status Enabled", rec.Body.String())
	}
}

// TestPutObjectReturnsVersionIDByDefault 校验默认版本控制下上传对象会返回
// x-amz-version-id，且覆盖写后旧版本仍能按版本号下载。
func TestPutObjectReturnsVersionIDByDefault(t *testing.T) {
	h := newVersioningHandler(t)

	put := func(body string) string {
		req := httptest.NewRequest(http.MethodPut, "/demo/obj.txt", strings.NewReader(body))
		rec := httptest.NewRecorder()
		h.PutObject(rec, req, "demo", "obj.txt")
		if rec.Code != http.StatusOK {
			t.Fatalf("put code=%d body=%s", rec.Code, rec.Body.String())
		}
		return rec.Header().Get("x-amz-version-id")
	}

	v1 := put("one")
	if v1 == "" {
		t.Fatal("x-amz-version-id missing on put")
	}
	v2 := put("two")
	if v1 == v2 {
		t.Fatalf("version ids must differ, got %q twice", v1)
	}

	// 按旧版本号下载，内容应仍是第一次写入的。
	req := httptest.NewRequest(http.MethodGet, "/demo/obj.txt?versionId="+v1, nil)
	rec := httptest.NewRecorder()
	h.GetObject(rec, req, "demo", "obj.txt")
	if rec.Code != http.StatusOK {
		t.Fatalf("get code=%d body=%s", rec.Code, rec.Body.String())
	}
	if got := rec.Body.String(); got != "one" {
		t.Fatalf("body=%q, want one", got)
	}
}
