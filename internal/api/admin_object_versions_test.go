package api

import (
	"encoding/json"
	"net/http"
	"net/url"
	"testing"

	"github.com/kxj/gos3/internal/iam"
)

// adminObjectVersionsResponse 是 GET /gos3/admin/versions 的响应结构。
type adminObjectVersionsResponse struct {
	Bucket   string `json:"bucket"`
	Object   string `json:"object"`
	Versions []struct {
		VersionID    string `json:"versionId"`
		Size         int64  `json:"size"`
		ETag         string `json:"etag"`
		Modified     string `json:"modified"`
		ContentType  string `json:"contentType"`
		IsLatest     bool   `json:"isLatest"`
		DeleteMarker bool   `json:"deleteMarker"`
	} `json:"versions"`
}

// TestAdminObjectVersions 校验单对象版本列表接口：返回该对象的所有版本，
// 最新版本排在最前且标记 isLatest。
func TestAdminObjectVersions(t *testing.T) {
	st, versions := newVersionedStore(t)
	h := newVersionAdminHandler(t, st)

	target := "/gos3/admin/versions?bucket=demo&object=" + url.QueryEscape("a.txt")
	rec := doAdmin(h, http.MethodGet, target, "root", "rootpass")
	if rec.Code != http.StatusOK {
		t.Fatalf("versions code=%d body=%s", rec.Code, rec.Body.String())
	}
	var body adminObjectVersionsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	if body.Bucket != "demo" || body.Object != "a.txt" {
		t.Fatalf("bucket/object = %q/%q, want demo/a.txt", body.Bucket, body.Object)
	}
	if len(body.Versions) != 3 {
		t.Fatalf("want 3 versions, got %d: %+v", len(body.Versions), body.Versions)
	}
	// 版本按时间倒序：最后写入的版本在最前。
	if body.Versions[0].VersionID != versions[2] {
		t.Fatalf("first version = %q, want %q", body.Versions[0].VersionID, versions[2])
	}
	if !body.Versions[0].IsLatest {
		t.Fatalf("first version should be latest: %+v", body.Versions[0])
	}
	if body.Versions[0].DeleteMarker {
		t.Fatalf("first version should not be a delete marker")
	}
	// 三个版本都能查到，且 versionId 各不相同。
	seen := map[string]bool{}
	for _, v := range body.Versions {
		if v.VersionID == "" {
			t.Fatalf("version has empty versionId: %+v", v)
		}
		if seen[v.VersionID] {
			t.Fatalf("duplicated versionId %q", v.VersionID)
		}
		seen[v.VersionID] = true
	}
	for _, want := range versions {
		if !seen[want] {
			t.Fatalf("version %q missing from response", want)
		}
	}
}

// TestAdminObjectVersionsNotFound 校验对象不存在时返回 404。
func TestAdminObjectVersionsNotFound(t *testing.T) {
	st, _ := newVersionedStore(t)
	h := newVersionAdminHandler(t, st)

	rec := doAdmin(h, http.MethodGet, "/gos3/admin/versions?bucket=demo&object=missing.txt", "root", "rootpass")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("code=%d, want 404 body=%s", rec.Code, rec.Body.String())
	}
}

// TestAdminObjectVersionsBadRequest 校验缺少 bucket/object 参数时返回 400。
func TestAdminObjectVersionsBadRequest(t *testing.T) {
	st, _ := newVersionedStore(t)
	h := newVersionAdminHandler(t, st)

	for _, target := range []string{
		"/gos3/admin/versions",
		"/gos3/admin/versions?bucket=demo",
		"/gos3/admin/versions?object=a.txt",
	} {
		rec := doAdmin(h, http.MethodGet, target, "root", "rootpass")
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("%s: code=%d, want 400 body=%s", target, rec.Code, rec.Body.String())
		}
	}
}

// TestAdminObjectVersionsRequiresPermission 校验查看历史版本需要 s3:ListBucketVersions，
// 只有 s3:ListBucket 的普通用户看不到版本列表。
func TestAdminObjectVersionsRequiresPermission(t *testing.T) {
	st, _ := newVersionedStore(t)
	h := newVersionAdminHandler(t, st)

	var policy iam.Policy
	if err := json.Unmarshal([]byte(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::demo"}]}`), &policy); err != nil {
		t.Fatalf("policy json: %v", err)
	}
	if err := h.IAM.SetPolicy("list-only", policy); err != nil {
		t.Fatalf("SetPolicy: %v", err)
	}
	if err := h.IAM.AttachPolicy("alice", "list-only"); err != nil {
		t.Fatalf("AttachPolicy: %v", err)
	}

	target := "/gos3/admin/versions?bucket=demo&object=a.txt"
	rec := doAdmin(h, http.MethodGet, target, "alice", "alicepass")
	if rec.Code != http.StatusForbidden {
		t.Fatalf("alice versions code=%d, want 403 body=%s", rec.Code, rec.Body.String())
	}

	// 补上 ListBucketVersions 后放行。
	policy.Statement[0].Action = []string{"s3:ListBucket", "s3:ListBucketVersions"}
	if err := h.IAM.SetPolicy("list-only", policy); err != nil {
		t.Fatalf("SetPolicy: %v", err)
	}
	rec = doAdmin(h, http.MethodGet, target, "alice", "alicepass")
	if rec.Code != http.StatusOK {
		t.Fatalf("alice versions code=%d, want 200 body=%s", rec.Code, rec.Body.String())
	}
}

// TestAdminObjectVersionsMethodNotAllowed 校验非 GET 方法返回 405。
func TestAdminObjectVersionsMethodNotAllowed(t *testing.T) {
	st, _ := newVersionedStore(t)
	h := newVersionAdminHandler(t, st)

	rec := doAdmin(h, http.MethodPost, "/gos3/admin/versions?bucket=demo&object=a.txt", "root", "rootpass")
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("code=%d, want 405", rec.Code)
	}
}
