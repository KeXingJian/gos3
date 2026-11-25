package api

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/kxj/gos3/internal/auth"
	"github.com/kxj/gos3/internal/iam"
	"github.com/kxj/gos3/internal/store"
)

// newVersionedStore 建一个开启了版本控制的 FS store，并写入同一 key 的多个版本。
// 返回 store、版本号列表（按写入顺序）。
func newVersionedStore(t *testing.T) (store.Store, []string) {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	st, err := store.NewFS(t.TempDir(), logger)
	if err != nil {
		t.Fatalf("NewFS: %v", err)
	}
	ctx := context.Background()
	if err := st.MakeBucket(ctx, "demo"); err != nil {
		t.Fatalf("MakeBucket: %v", err)
	}
	if err := st.SetBucketVersioning(ctx, "demo", store.VersioningEnabled); err != nil {
		t.Fatalf("SetBucketVersioning: %v", err)
	}
	var versions []string
	for _, body := range []string{"v1", "v2", "v3"} {
		info, err := st.PutObject(ctx, "demo", "a.txt", strings.NewReader(body), int64(len(body)), "text/plain", nil)
		if err != nil {
			t.Fatalf("PutObject(%s): %v", body, err)
		}
		if info.VersionID == "" {
			t.Fatalf("versioned PutObject returned empty VersionID")
		}
		versions = append(versions, info.VersionID)
	}
	return st, versions
}

// newVersionAdminHandler 构造带真实 store 的管理端 handler（root + 普通用户 alice）。
func newVersionAdminHandler(t *testing.T, st store.Store) *Handler {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	iamStore, err := iam.New(t.TempDir(), auth.Credentials{AccessKey: "root", SecretKey: "rootpass"}, logger)
	if err != nil {
		t.Fatalf("iam.New: %v", err)
	}
	if err := iamStore.AddUser(iam.User{AccessKey: "alice", SecretKey: "alicepass"}); err != nil {
		t.Fatalf("AddUser: %v", err)
	}
	return &Handler{Store: st, IAM: iamStore, RootUser: "root", RootPass: "rootpass", Logger: logger}
}

type adminVersionObject struct {
	Key          string `json:"key"`
	Size         int64  `json:"size"`
	ETag         string `json:"etag"`
	Modified     string `json:"modified"`
	VersionID    string `json:"versionId"`
	IsLatest     bool   `json:"isLatest"`
	DeleteMarker bool   `json:"deleteMarker"`
}

type adminVersionList struct {
	Objects             []adminVersionObject `json:"objects"`
	Prefixes            []string             `json:"prefixes"`
	IsTruncated         bool                 `json:"isTruncated"`
	NextMarker          string               `json:"nextMarker"`
	NextVersionIDMarker string               `json:"nextVersionIdMarker"`
}

// TestAdminListVersions 校验 ?versions=true 时返回同一 key 的全部历史版本，
// 且最新版本被标记为 latest、按时间倒序排列。
func TestAdminListVersions(t *testing.T) {
	st, versions := newVersionedStore(t)
	h := newVersionAdminHandler(t, st)

	rec := doAdmin(h, http.MethodGet, "/gos3/admin/buckets/demo/objects?versions=true", "root", "rootpass")
	if rec.Code != http.StatusOK {
		t.Fatalf("list versions code=%d body=%s", rec.Code, rec.Body.String())
	}
	var body adminVersionList
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	if len(body.Objects) != 3 {
		t.Fatalf("want 3 versions, got %d: %+v", len(body.Objects), body.Objects)
	}
	// 列表按版本时间倒序：最新写入的 v3 在最前。
	if body.Objects[0].VersionID != versions[2] {
		t.Fatalf("first version = %q, want %q", body.Objects[0].VersionID, versions[2])
	}
	if !body.Objects[0].IsLatest {
		t.Fatalf("first version should be latest: %+v", body.Objects[0])
	}
	for i, o := range body.Objects {
		if o.Key != "a.txt" {
			t.Fatalf("object[%d].Key = %q, want a.txt", i, o.Key)
		}
		if o.VersionID == "" {
			t.Fatalf("object[%d] has empty versionId", i)
		}
		if o.DeleteMarker {
			t.Fatalf("object[%d] should not be a delete marker", i)
		}
	}
	// 最新的版本内容是 v3（2 字节）。
	if body.Objects[0].Size != 2 {
		t.Fatalf("latest size = %d, want 2", body.Objects[0].Size)
	}
}

// TestAdminListVersionsPagination 校验版本列表翻页不会漏版本：响应里要同时给出
// key 游标（nextMarker）与 key 内版本游标（nextVersionIdMarker），
// 前端带着两个游标请求下一页才能拿到同一 key 的其余版本。
func TestAdminListVersionsPagination(t *testing.T) {
	st, _ := newVersionedStore(t)
	h := newVersionAdminHandler(t, st)

	// limit=1 强制截断。
	rec := doAdmin(h, http.MethodGet, "/gos3/admin/buckets/demo/objects?versions=true&limit=1", "root", "rootpass")
	if rec.Code != http.StatusOK {
		t.Fatalf("page1 code=%d body=%s", rec.Code, rec.Body.String())
	}
	var body adminVersionList
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	if !body.IsTruncated {
		t.Fatalf("page1 should be truncated: %+v", body)
	}

	// 用响应里的两个游标请求下一页。
	target := "/gos3/admin/buckets/demo/objects?versions=true&limit=1&marker=" +
		url.QueryEscape(body.NextMarker) + "&versionIdMarker=" + url.QueryEscape(body.NextVersionIDMarker)
	rec = doAdmin(h, http.MethodGet, target, "root", "rootpass")
	if rec.Code != http.StatusOK {
		t.Fatalf("page2 code=%d body=%s", rec.Code, rec.Body.String())
	}
	var page2 adminVersionList
	if err := json.Unmarshal(rec.Body.Bytes(), &page2); err != nil {
		t.Fatalf("decode page2: %v", err)
	}
	if len(page2.Objects) != 1 {
		t.Fatalf("page2 objects = %d, want 1: %+v", len(page2.Objects), page2.Objects)
	}
	// 两页不能出现同一个版本。
	if page2.Objects[0].VersionID == body.Objects[0].VersionID {
		t.Fatalf("page2 repeated a version from page1: %+v", page2.Objects[0])
	}
}

// TestAdminListObjectsHasVersionID 校验普通对象列表也带上 versionId，
// 前端才能在不切版本模式时也知道当前对象的版本。
func TestAdminListObjectsHasVersionID(t *testing.T) {
	st, versions := newVersionedStore(t)
	h := newVersionAdminHandler(t, st)

	rec := doAdmin(h, http.MethodGet, "/gos3/admin/buckets/demo/objects", "root", "rootpass")
	if rec.Code != http.StatusOK {
		t.Fatalf("list objects code=%d body=%s", rec.Code, rec.Body.String())
	}
	var body adminVersionList
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	if len(body.Objects) != 1 {
		t.Fatalf("want 1 object, got %d", len(body.Objects))
	}
	if body.Objects[0].VersionID != versions[2] {
		t.Fatalf("versionId = %q, want latest %q", body.Objects[0].VersionID, versions[2])
	}
}

// TestAdminListVersionsRequiresPermission 校验列出历史版本需要 s3:ListBucketVersions，
// 只有 s3:ListBucket 的普通用户不能看到历史版本。
func TestAdminListVersionsRequiresPermission(t *testing.T) {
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

	// 普通列表：有 s3:ListBucket，放行。
	rec := doAdmin(h, http.MethodGet, "/gos3/admin/buckets/demo/objects", "alice", "alicepass")
	if rec.Code != http.StatusOK {
		t.Fatalf("alice list code=%d body=%s", rec.Code, rec.Body.String())
	}
	// 历史版本列表：缺少 s3:ListBucketVersions，拒绝。
	rec = doAdmin(h, http.MethodGet, "/gos3/admin/buckets/demo/objects?versions=true", "alice", "alicepass")
	if rec.Code != http.StatusForbidden {
		t.Fatalf("alice list versions code=%d, want 403", rec.Code)
	}

	// 补上 ListBucketVersions 后放行。
	policy.Statement[0].Action = []string{"s3:ListBucket", "s3:ListBucketVersions"}
	if err := h.IAM.SetPolicy("list-only", policy); err != nil {
		t.Fatalf("SetPolicy: %v", err)
	}
	rec = doAdmin(h, http.MethodGet, "/gos3/admin/buckets/demo/objects?versions=true", "alice", "alicepass")
	if rec.Code != http.StatusOK {
		t.Fatalf("alice list versions code=%d body=%s", rec.Code, rec.Body.String())
	}
}

// TestAdminGetObjectByVersion 校验管理端可以按 versionId 下载指定历史版本。
func TestAdminGetObjectByVersion(t *testing.T) {
	st, versions := newVersionedStore(t)
	h := newVersionAdminHandler(t, st)

	// 第一个版本的内容是 v1。
	rec := doAdmin(h, http.MethodGet, "/gos3/admin/buckets/demo/objects/a.txt?versionId="+versions[0], "root", "rootpass")
	if rec.Code != http.StatusOK {
		t.Fatalf("get version code=%d body=%s", rec.Code, rec.Body.String())
	}
	if got := rec.Body.String(); got != "v1" {
		t.Fatalf("body = %q, want v1", got)
	}
	if got := rec.Header().Get("x-amz-version-id"); got != versions[0] {
		t.Fatalf("x-amz-version-id = %q, want %q", got, versions[0])
	}

	// 不带 versionId 时拿到最新版本。
	rec = doAdmin(h, http.MethodGet, "/gos3/admin/buckets/demo/objects/a.txt", "root", "rootpass")
	if rec.Code != http.StatusOK {
		t.Fatalf("get latest code=%d body=%s", rec.Code, rec.Body.String())
	}
	if got := rec.Body.String(); got != "v3" {
		t.Fatalf("body = %q, want v3", got)
	}
}

// TestAdminDeleteObjectByVersion 校验可以只删除指定版本，其余版本保留。
func TestAdminDeleteObjectByVersion(t *testing.T) {
	st, versions := newVersionedStore(t)
	h := newVersionAdminHandler(t, st)

	rec := doAdmin(h, http.MethodDelete, "/gos3/admin/buckets/demo/objects/a.txt?versionId="+versions[0], "root", "rootpass")
	if rec.Code != http.StatusOK {
		t.Fatalf("delete version code=%d body=%s", rec.Code, rec.Body.String())
	}

	rec = doAdmin(h, http.MethodGet, "/gos3/admin/buckets/demo/objects?versions=true", "root", "rootpass")
	if rec.Code != http.StatusOK {
		t.Fatalf("list versions code=%d body=%s", rec.Code, rec.Body.String())
	}
	var body adminVersionList
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	if len(body.Objects) != 2 {
		t.Fatalf("want 2 versions after delete, got %d: %+v", len(body.Objects), body.Objects)
	}
	for _, o := range body.Objects {
		if o.VersionID == versions[0] {
			t.Fatalf("deleted version still present: %+v", o)
		}
	}
}

// TestAdminPresignWithVersion 校验预签名带上 versionId 时，URL 里包含该参数
// （服务端校验会把它算进 canonical query，缺了就一定签名不匹配）。
func TestAdminPresignWithVersion(t *testing.T) {
	st, versions := newVersionedStore(t)
	h := newVersionAdminHandler(t, st)

	var policy iam.Policy
	if err := json.Unmarshal([]byte(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::demo/*"}]}`), &policy); err != nil {
		t.Fatalf("policy json: %v", err)
	}
	if err := h.IAM.SetPolicy("read", policy); err != nil {
		t.Fatalf("SetPolicy: %v", err)
	}
	if err := h.IAM.AttachPolicy("alice", "read"); err != nil {
		t.Fatalf("AttachPolicy: %v", err)
	}

	rec := doAdmin(h, http.MethodGet, "/gos3/admin/presign?bucket=demo&object=a.txt&versionId="+versions[1], "alice", "alicepass")
	if rec.Code != http.StatusOK {
		t.Fatalf("presign code=%d body=%s", rec.Code, rec.Body.String())
	}
	var body struct {
		URL string `json:"url"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	if !strings.Contains(body.URL, "versionId="+versions[1]) {
		t.Fatalf("presigned url missing versionId: %s", body.URL)
	}
}
