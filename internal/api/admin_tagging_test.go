package api

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/kxj/gos3/internal/auth"
	"github.com/kxj/gos3/internal/iam"
	"github.com/kxj/gos3/internal/store"
)

// newTagAdminHandler 构造带真实 store 的管理端 handler（root + 普通用户 alice）。
func newTagAdminHandler(t *testing.T) (*Handler, store.Store) {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	st, err := store.NewFS(t.TempDir(), logger)
	if err != nil {
		t.Fatalf("NewFS: %v", err)
	}
	ctx := t.Context()
	if err := st.MakeBucket(ctx, "demo"); err != nil {
		t.Fatalf("MakeBucket: %v", err)
	}
	if _, err := st.PutObject(ctx, "demo", "a.txt", strings.NewReader("hello"), 5, "text/plain", nil); err != nil {
		t.Fatalf("PutObject: %v", err)
	}
	iamStore, err := iam.New(t.TempDir(), auth.Credentials{AccessKey: "root", SecretKey: "rootpass"}, logger)
	if err != nil {
		t.Fatalf("iam.New: %v", err)
	}
	if err := iamStore.AddUser(iam.User{AccessKey: "alice", SecretKey: "alicepass"}); err != nil {
		t.Fatalf("AddUser: %v", err)
	}
	return &Handler{Store: st, IAM: iamStore, RootUser: "root", RootPass: "rootpass", Logger: logger}, st
}

// doAdminBody 发起带请求体的管理端请求（PUT 标签时需要 JSON body）。
func doAdminBody(h *Handler, method, target, body, user, pass string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, target, strings.NewReader(body))
	req.SetBasicAuth(user, pass)
	rec := httptest.NewRecorder()
	adminEngine(h).ServeHTTP(rec, req)
	return rec
}

// TestAdminObjectTagging 校验管理端标签子资源的读写删闭环：
// PUT 覆盖写入、GET 读回、DELETE 清空。
func TestAdminObjectTagging(t *testing.T) {
	h, _ := newTagAdminHandler(t)
	const path = "/gos3/admin/buckets/demo/objects/a.txt?tagging=true"

	rec := doAdminBody(h, http.MethodPut, path, `{"tags":{"env":"prod","owner":"alice"}}`, "root", "rootpass")
	if rec.Code != http.StatusOK {
		t.Fatalf("put code=%d body=%s", rec.Code, rec.Body.String())
	}

	rec = doAdmin(h, http.MethodGet, path, "root", "rootpass")
	if rec.Code != http.StatusOK {
		t.Fatalf("get code=%d body=%s", rec.Code, rec.Body.String())
	}
	var got struct {
		Tags map[string]string `json:"tags"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if got.Tags["env"] != "prod" || got.Tags["owner"] != "alice" {
		t.Fatalf("tags = %+v, want env=prod owner=alice", got.Tags)
	}

	// PUT 是整体覆盖语义：只传一个 key 后，另一个 key 应被清掉。
	rec = doAdminBody(h, http.MethodPut, path, `{"tags":{"env":"staging"}}`, "root", "rootpass")
	if rec.Code != http.StatusOK {
		t.Fatalf("re-put code=%d body=%s", rec.Code, rec.Body.String())
	}
	rec = doAdmin(h, http.MethodGet, path, "root", "rootpass")
	// 用新变量反序列化：json.Unmarshal 会把对象合并进已存在的 map，
	// 复用同一个变量会让上一轮的标签残留，造成误判。
	var afterOverwrite struct {
		Tags map[string]string `json:"tags"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &afterOverwrite); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(afterOverwrite.Tags) != 1 || afterOverwrite.Tags["env"] != "staging" {
		t.Fatalf("after overwrite tags = %+v, want only env=staging", afterOverwrite.Tags)
	}

	// DELETE 清空全部标签。
	rec = doAdmin(h, http.MethodDelete, path, "root", "rootpass")
	if rec.Code != http.StatusOK {
		t.Fatalf("delete code=%d body=%s", rec.Code, rec.Body.String())
	}
	rec = doAdmin(h, http.MethodGet, path, "root", "rootpass")
	// 反序列化到新的变量：json.Unmarshal 会把对象合并进已存在的 map，
	// 复用同一个变量会让上一轮的标签残留，造成误判。
	var afterDelete struct {
		Tags map[string]string `json:"tags"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &afterDelete); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(afterDelete.Tags) != 0 {
		t.Fatalf("after delete tags = %+v, want empty", afterDelete.Tags)
	}
}

// TestAdminObjectTaggingPerVersion 校验标签按版本隔离：
// 给历史版本打标签不能影响最新版本，两者的标签各自独立。
func TestAdminObjectTaggingPerVersion(t *testing.T) {
	h, st := newTagAdminHandler(t)
	ctx := t.Context()

	// 再写一个版本，产生 v1（历史）与 v2（最新）。
	v1, err := st.PutObject(ctx, "demo", "b.txt", strings.NewReader("one"), 3, "text/plain", nil)
	if err != nil {
		t.Fatalf("PutObject v1: %v", err)
	}
	v2, err := st.PutObject(ctx, "demo", "b.txt", strings.NewReader("two"), 3, "text/plain", nil)
	if err != nil {
		t.Fatalf("PutObject v2: %v", err)
	}
	if v1.VersionID == "" || v2.VersionID == "" {
		t.Fatalf("versioned store returned empty version id: %q %q", v1.VersionID, v2.VersionID)
	}

	// 给 v1 打标签。
	rec := doAdminBody(h, http.MethodPut,
		"/gos3/admin/buckets/demo/objects/b.txt?tagging=true&versionId="+v1.VersionID,
		`{"tags":{"ver":"one"}}`, "root", "rootpass")
	if rec.Code != http.StatusOK {
		t.Fatalf("put v1 code=%d body=%s", rec.Code, rec.Body.String())
	}

	// v1 有标签，最新版本没有。
	rec = doAdmin(h, http.MethodGet,
		"/gos3/admin/buckets/demo/objects/b.txt?tagging=true&versionId="+v1.VersionID, "root", "rootpass")
	// 每次反序列化都用新变量：json.Unmarshal 会合并进已存在的 map，
	// 复用变量会让上一个版本的标签残留。
	var v1Tags struct {
		Tags map[string]string `json:"tags"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &v1Tags); err != nil {
		t.Fatalf("decode v1: %v", err)
	}
	if v1Tags.Tags["ver"] != "one" {
		t.Fatalf("v1 tags = %+v, want ver=one", v1Tags.Tags)
	}

	rec = doAdmin(h, http.MethodGet,
		"/gos3/admin/buckets/demo/objects/b.txt?tagging=true&versionId="+v2.VersionID, "root", "rootpass")
	var v2Tags struct {
		Tags map[string]string `json:"tags"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &v2Tags); err != nil {
		t.Fatalf("decode v2: %v", err)
	}
	if len(v2Tags.Tags) != 0 {
		t.Fatalf("v2 tags = %+v, want empty (tag on v1 must not leak to v2)", v2Tags.Tags)
	}
}

// TestAdminObjectTaggingRequiresPermission 校验标签操作按 S3 tagging 动作授权：
// 只有 s3:GetObject 的用户能读标签，但不能改；补上 PutObjectTagging 后才能改。
func TestAdminObjectTaggingRequiresPermission(t *testing.T) {
	h, _ := newTagAdminHandler(t)
	const path = "/gos3/admin/buckets/demo/objects/a.txt?tagging=true"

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

	// 只有 s3:GetObject：读标签被拒（需要 s3:GetObjectTagging）。
	rec := doAdmin(h, http.MethodGet, path, "alice", "alicepass")
	if rec.Code != http.StatusForbidden {
		t.Fatalf("alice get tags code=%d, want 403", rec.Code)
	}
	// 改标签同样被拒。
	rec = doAdminBody(h, http.MethodPut, path, `{"tags":{"env":"prod"}}`, "alice", "alicepass")
	if rec.Code != http.StatusForbidden {
		t.Fatalf("alice put tags code=%d, want 403", rec.Code)
	}

	// 补上 tagging 动作后放行。
	policy.Statement[0].Action = []string{"s3:GetObject", "s3:GetObjectTagging", "s3:PutObjectTagging"}
	if err := h.IAM.SetPolicy("read", policy); err != nil {
		t.Fatalf("SetPolicy: %v", err)
	}
	rec = doAdmin(h, http.MethodGet, path, "alice", "alicepass")
	if rec.Code != http.StatusOK {
		t.Fatalf("alice get tags code=%d, want 200 body=%s", rec.Code, rec.Body.String())
	}
	rec = doAdminBody(h, http.MethodPut, path, `{"tags":{"env":"prod"}}`, "alice", "alicepass")
	if rec.Code != http.StatusOK {
		t.Fatalf("alice put tags code=%d, want 200 body=%s", rec.Code, rec.Body.String())
	}
}

// TestAdminObjectListIncludesTags 校验对象列表与版本列表都带上 tags，
// 前端才能直接渲染标签列（不必为每个对象单独发一次请求）。
func TestAdminObjectListIncludesTags(t *testing.T) {
	h, _ := newTagAdminHandler(t)
	ctx := t.Context()
	if err := h.Store.PutObjectTagging(ctx, "demo", "a.txt", "", map[string]string{"env": "prod"}); err != nil {
		t.Fatalf("PutObjectTagging: %v", err)
	}

	rec := doAdmin(h, http.MethodGet, "/gos3/admin/buckets/demo/objects", "root", "rootpass")
	if rec.Code != http.StatusOK {
		t.Fatalf("list code=%d body=%s", rec.Code, rec.Body.String())
	}
	var body struct {
		Objects []struct {
			Key  string            `json:"key"`
			Tags map[string]string `json:"tags"`
		} `json:"objects"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(body.Objects) != 1 {
		t.Fatalf("want 1 object, got %d", len(body.Objects))
	}
	if body.Objects[0].Tags["env"] != "prod" {
		t.Fatalf("object tags = %+v, want env=prod", body.Objects[0].Tags)
	}

	// 版本列表同样要带 tags。
	rec = doAdmin(h, http.MethodGet, "/gos3/admin/versions?bucket=demo&object=a.txt", "root", "rootpass")
	if rec.Code != http.StatusOK {
		t.Fatalf("versions code=%d body=%s", rec.Code, rec.Body.String())
	}
	var vbody struct {
		Versions []struct {
			Tags map[string]string `json:"tags"`
		} `json:"versions"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &vbody); err != nil {
		t.Fatalf("decode versions: %v", err)
	}
	if len(vbody.Versions) != 1 {
		t.Fatalf("want 1 version, got %d", len(vbody.Versions))
	}
	if vbody.Versions[0].Tags["env"] != "prod" {
		t.Fatalf("version tags = %+v, want env=prod", vbody.Versions[0].Tags)
	}
}
