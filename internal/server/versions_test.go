package server

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/kxj/gos3/internal/auth"
	"github.com/kxj/gos3/internal/config"
	"github.com/kxj/gos3/internal/iam"
	"github.com/kxj/gos3/internal/store"
)

// newVersionServer 构造一个带真实 FS store 的 server，用于版本相关的端到端校验。
func newVersionServer(t *testing.T) *Server {
	t.Helper()
	dir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	st, err := store.NewFS(dir, logger)
	if err != nil {
		t.Fatal(err)
	}
	iamStore, err := iam.New(filepath.Join(dir, ".iam"), auth.Credentials{AccessKey: "root", SecretKey: "rootpass"}, logger)
	if err != nil {
		t.Fatal(err)
	}
	cfg := config.Default()
	cfg.RootUser = "root"
	cfg.RootPass = "rootpass"
	return New(cfg, st, iamStore, logger, nil)
}

// TestAdminVersionsEndToEnd 校验管理端版本列表在完整 server 链路上可用：
// 开启版本控制 -> 多次写入 -> ?versions=true 返回全部版本 -> 按 versionId 下载命中对应内容。
func TestAdminVersionsEndToEnd(t *testing.T) {
	srv := newVersionServer(t)
	ctx := context.Background()
	h := srv.Handler()

	// 建桶 + 开启版本控制。
	req := httptest.NewRequest(http.MethodPut, "/gos3/admin/buckets?name=vbox", nil)
	req.SetBasicAuth("root", "rootpass")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("create bucket code=%d body=%s", rec.Code, rec.Body.String())
	}
	if err := srv.api.Store.SetBucketVersioning(ctx, "vbox", store.VersioningEnabled); err != nil {
		t.Fatalf("SetBucketVersioning: %v", err)
	}

	// 直接经 store 写入三个版本，拿到版本号。
	var versions []string
	for _, body := range []string{"one", "two", "three"} {
		info, err := srv.api.Store.PutObject(ctx, "vbox", "f.txt", strings.NewReader(body), int64(len(body)), "text/plain", nil)
		if err != nil {
			t.Fatalf("PutObject: %v", err)
		}
		versions = append(versions, info.VersionID)
	}

	// 管理端列版本。
	req = httptest.NewRequest(http.MethodGet, "/gos3/admin/buckets/vbox/objects?versions=true", nil)
	req.SetBasicAuth("root", "rootpass")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("list versions code=%d body=%s", rec.Code, rec.Body.String())
	}
	var list struct {
		Objects []struct {
			Key       string `json:"key"`
			VersionID string `json:"versionId"`
			IsLatest  bool   `json:"isLatest"`
			Size      int64  `json:"size"`
		} `json:"objects"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &list); err != nil {
		t.Fatalf("decode list: %v", err)
	}
	if len(list.Objects) != 3 {
		t.Fatalf("want 3 versions, got %d: %+v", len(list.Objects), list.Objects)
	}
	if list.Objects[0].VersionID != versions[2] || !list.Objects[0].IsLatest {
		t.Fatalf("first entry = %+v, want latest %s", list.Objects[0], versions[2])
	}

	// 按 versionId 下载第一个版本，内容应为 "one"。
	req = httptest.NewRequest(http.MethodGet, "/gos3/admin/buckets/vbox/objects/f.txt?versionId="+versions[0], nil)
	req.SetBasicAuth("root", "rootpass")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("get version code=%d body=%s", rec.Code, rec.Body.String())
	}
	if got := rec.Body.String(); got != "one" {
		t.Fatalf("body = %q, want one", got)
	}
}

// TestUIPageRendersVersionSupport 校验内置 UI 页面确实渲染了版本相关的元素：
// Version 列、版本筛选复选框，以及渲染函数里的版本号处理。
// 这些元素曾在前端整合时丢失，导致 JS 引用不存在的 DOM 节点而报错。
func TestUIPageRendersVersionSupport(t *testing.T) {
	srv := newVersionServer(t)
	req := httptest.NewRequest(http.MethodGet, "/ui", nil)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("ui code=%d", rec.Code)
	}
	page := rec.Body.String()

	// 表头要有 Version 列。
	if !strings.Contains(page, "<th>Version</th>") {
		t.Fatal("ui page missing Version column")
	}
	// 筛选面板要有「包含历史版本 / 包含删除标记」复选框（JS 里 getElementById 依赖它们）。
	for _, id := range []string{`id="catVersions"`, `id="catDeleteMarkers"`, `id="objVersions"`} {
		if !strings.Contains(page, id) {
			t.Fatalf("ui page missing %s", id)
		}
	}
	// 渲染函数要处理 versionId。
	if !strings.Contains(page, "versionId") || !strings.Contains(page, "shortVersion") {
		t.Fatal("ui page missing version rendering logic")
	}
}
