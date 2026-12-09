package server

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kxj/gos3/internal/auth"
	"github.com/kxj/gos3/internal/config"
	"github.com/kxj/gos3/internal/iam"
	"github.com/kxj/gos3/internal/sign"
	"github.com/kxj/gos3/internal/store"
)

const (
	testAccessKey = "root"
	testSecretKey = "rootpass"
)

// newTestServer 构造带真实 FS store 的 server（与 versions_test.go 一致）。
func newTestServer(t *testing.T) *Server {
	t.Helper()
	srv, _ := newTestServerWithIAM(t)
	return srv
}

// newTestServerWithIAM 同 newTestServer，但一并返回 IAM 存储（用于鉴权测试）。
func newTestServerWithIAM(t *testing.T) (*Server, *iam.Store) {
	t.Helper()
	dir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	st, err := store.NewFS(dir, logger)
	if err != nil {
		t.Fatal(err)
	}
	iamStore, err := iam.New(filepath.Join(dir, ".iam"), auth.Credentials{AccessKey: testAccessKey, SecretKey: testSecretKey}, logger)
	if err != nil {
		t.Fatal(err)
	}
	cfg := config.Default()
	cfg.RootUser = testAccessKey
	cfg.RootPass = testSecretKey
	return New(cfg, st, iamStore, logger, nil), iamStore
}

// newRouteHandler 只注册路由、不挂签名鉴权中间件，用于直接验证路由表。
func newRouteHandler(t *testing.T, srv *Server) http.Handler {
	t.Helper()
	r := newEngine()
	srv.registerRoutes(r)
	return r
}

// TestRouterNoPanic 穷举「方法 + 路径」组合，确保 gin 路由树在任何输入下都不会 panic。
// gin 曾在「静态路由 + 根级通配路由」共存且开启 HandleMethodNotAllowed 时，
// 于路由查找阶段触发内部切片越界（发生在中间件之前，无法被兜底捕获）。
func TestRouterNoPanic(t *testing.T) {
	srv := newTestServer(t)
	h := newRouteHandler(t, srv)

	methods := []string{
		http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut,
		http.MethodDelete, http.MethodConnect, http.MethodOptions,
		http.MethodTrace, http.MethodPatch, "PROPFIND", "FOO",
	}
	paths := []string{
		"/", "//", "/healthz", "/healthz/", "/healthz/x", "/minio/health",
		"/minio/health/", "/minio/health/ready", "/minio/health/cluster",
		"/ui", "/ui/", "/ui/x", "/gos3/admin", "/gos3/admin/", "/gos3/admin/users",
		"/bucket1", "/bucket1/", "/bucket1/obj", "/bucket1/a/b/c",
		"/bucket1//obj", "/bucket1/a%2Fb", "/%2F", "/a/b/c/d/e/f",
		"/bucket1?x=1", "/bucket1/obj?tagging", "/bucket1/obj?uploadId=1",
		"/bucket1/obj?uploads", "/bucket1?delete", "/bucket1?versions",
		"/bucket1?lifecycle", "/bucket1?location", "/bucket1?versioning",
		"/bucket1?uploads", "/nosuchbucket/x/y/z", "/bucket1/obj?partNumber=1",
	}
	for _, method := range methods {
		for _, path := range paths {
			func() {
				defer func() {
					if rec := recover(); rec != nil {
						t.Fatalf("panic on %s %s: %v", method, path, rec)
					}
				}()
				req := httptest.NewRequest(method, path, nil)
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, req)
			}()
		}
	}
}

// TestRouteTable 校验 gin 路由表把每个「方法 + 路径 + 子资源」分发到正确的 S3 接口。
// 断言依据是各接口的响应形态（XML 根节点、状态码、响应头），
// 以此锁定路由行为，避免路由改造后静默串位。
func TestRouteTable(t *testing.T) {
	srv := newTestServer(t)
	assertRouteTable(t, newRouteHandler(t, srv))
}

// assertRouteTable 对给定处理器跑一遍路由矩阵。
func assertRouteTable(t *testing.T, h http.Handler) {
	t.Helper()
	do := func(method, path, body string) *httptest.ResponseRecorder {
		var r io.Reader
		if body != "" {
			r = strings.NewReader(body)
		}
		req := httptest.NewRequest(method, path, r)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	const (
		versioningXML  = `<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>`
		lifecycleXML   = `<LifecycleConfiguration><Rule><ID>r1</ID><Status>Enabled</Status><Filter><Prefix>p/</Prefix></Filter><Expiration><Days>30</Days></Expiration></Rule></LifecycleConfiguration>`
		taggingXML     = `<Tagging><TagSet><Tag><Key>k1</Key><Value>v1</Value></Tag></TagSet></Tagging>`
		deleteXML      = `<Delete><Object><Key>gone.txt</Key></Object></Delete>`
		completeXMLFmt = `<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>%s</ETag></Part></CompleteMultipartUpload>`
	)

	// ---- 根路径与 bucket 级 ----
	if rec := do(http.MethodGet, "/", ""); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "<ListAllMyBucketsResult") {
		t.Fatalf("GET / => %d %q", rec.Code, rec.Body.String())
	}
	if rec := do(http.MethodPut, "/bucket1", ""); rec.Code != http.StatusOK || rec.Header().Get("Location") != "/bucket1" {
		t.Fatalf("PUT /bucket1 => %d %q", rec.Code, rec.Body.String())
	}
	if rec := do(http.MethodGet, "/bucket1", ""); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "<ListBucketResult") {
		t.Fatalf("GET /bucket1 => %d %q", rec.Code, rec.Body.String())
	}
	if rec := do(http.MethodGet, "/bucket1?location", ""); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "<LocationConstraint") {
		t.Fatalf("GET /bucket1?location => %d %q", rec.Code, rec.Body.String())
	}
	if rec := do(http.MethodGet, "/bucket1?versioning", ""); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "<VersioningConfiguration") {
		t.Fatalf("GET /bucket1?versioning => %d %q", rec.Code, rec.Body.String())
	}
	if rec := do(http.MethodGet, "/bucket1?versions", ""); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "<ListVersionsResult") {
		t.Fatalf("GET /bucket1?versions => %d %q", rec.Code, rec.Body.String())
	}
	if rec := do(http.MethodGet, "/bucket1?uploads", ""); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "<ListMultipartUploadsResult") {
		t.Fatalf("GET /bucket1?uploads => %d %q", rec.Code, rec.Body.String())
	}
	// 未配置生命周期时返回 NoSuchLifecycleConfiguration，而不是落到 ListObjects。
	if rec := do(http.MethodGet, "/bucket1?lifecycle", ""); rec.Code != http.StatusNotFound || !strings.Contains(rec.Body.String(), "NoSuchLifecycleConfiguration") {
		t.Fatalf("GET /bucket1?lifecycle => %d %q", rec.Code, rec.Body.String())
	}
	if rec := do(http.MethodHead, "/bucket1", ""); rec.Code != http.StatusOK {
		t.Fatalf("HEAD /bucket1 => %d %q", rec.Code, rec.Body.String())
	}
	// bucket 级 POST 只支持 ?delete 批量删除。
	if rec := do(http.MethodPost, "/bucket1?delete", deleteXML); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "<DeleteResult") {
		t.Fatalf("POST /bucket1?delete => %d %q", rec.Code, rec.Body.String())
	}
	if rec := do(http.MethodPost, "/bucket1", ""); rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST /bucket1 => %d %q", rec.Code, rec.Body.String())
	}
	if rec := do(http.MethodPut, "/bucket1?versioning", versioningXML); rec.Code != http.StatusOK {
		t.Fatalf("PUT /bucket1?versioning => %d %q", rec.Code, rec.Body.String())
	}
	if rec := do(http.MethodGet, "/bucket1?versioning", ""); !strings.Contains(rec.Body.String(), "<Status>Enabled</Status>") {
		t.Fatalf("GET /bucket1?versioning after set => %q", rec.Body.String())
	}
	if rec := do(http.MethodPut, "/bucket1?lifecycle", lifecycleXML); rec.Code != http.StatusOK {
		t.Fatalf("PUT /bucket1?lifecycle => %d %q", rec.Code, rec.Body.String())
	}
	if rec := do(http.MethodGet, "/bucket1?lifecycle", ""); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "<LifecycleConfiguration") {
		t.Fatalf("GET /bucket1?lifecycle => %d %q", rec.Code, rec.Body.String())
	}
	if rec := do(http.MethodDelete, "/bucket1?lifecycle", ""); rec.Code != http.StatusNoContent {
		t.Fatalf("DELETE /bucket1?lifecycle => %d %q", rec.Code, rec.Body.String())
	}

	// ---- object 级 ----
	if rec := do(http.MethodPut, "/bucket1/obj.txt", "hello"); rec.Code != http.StatusOK || rec.Header().Get("ETag") == "" {
		t.Fatalf("PUT /bucket1/obj.txt => %d %q", rec.Code, rec.Body.String())
	}
	if rec := do(http.MethodGet, "/bucket1/obj.txt", ""); rec.Code != http.StatusOK || rec.Body.String() != "hello" {
		t.Fatalf("GET /bucket1/obj.txt => %d %q", rec.Code, rec.Body.String())
	}
	if rec := do(http.MethodHead, "/bucket1/obj.txt", ""); rec.Code != http.StatusOK || rec.Header().Get("Content-Length") != "5" {
		t.Fatalf("HEAD /bucket1/obj.txt => %d %q len=%q", rec.Code, rec.Body.String(), rec.Header().Get("Content-Length"))
	}
	// key 含 '/' 时必须整体作为 object key，而不是被截断。
	if rec := do(http.MethodGet, "/bucket1/a/b/c.txt", ""); rec.Code != http.StatusNotFound || !strings.Contains(rec.Body.String(), "NoSuchKey") {
		t.Fatalf("GET /bucket1/a/b/c.txt => %d %q", rec.Code, rec.Body.String())
	}
	// 尾部斜杠等价于 bucket 级路径。
	if rec := do(http.MethodGet, "/bucket1/", ""); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "<ListBucketResult") {
		t.Fatalf("GET /bucket1/ => %d %q", rec.Code, rec.Body.String())
	}
	// tagging 子资源独立于对象内容。
	if rec := do(http.MethodPut, "/bucket1/obj.txt?tagging", taggingXML); rec.Code != http.StatusOK {
		t.Fatalf("PUT /bucket1/obj.txt?tagging => %d %q", rec.Code, rec.Body.String())
	}
	if rec := do(http.MethodGet, "/bucket1/obj.txt?tagging", ""); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "<Key>k1</Key>") {
		t.Fatalf("GET /bucket1/obj.txt?tagging => %d %q", rec.Code, rec.Body.String())
	}
	if rec := do(http.MethodDelete, "/bucket1/obj.txt?tagging", ""); rec.Code != http.StatusNoContent {
		t.Fatalf("DELETE /bucket1/obj.txt?tagging => %d %q", rec.Code, rec.Body.String())
	}
	// tagging 不支持 HEAD。
	if rec := do(http.MethodHead, "/bucket1/obj.txt?tagging", ""); rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("HEAD /bucket1/obj.txt?tagging => %d %q", rec.Code, rec.Body.String())
	}
	if rec := do(http.MethodDelete, "/bucket1/obj.txt", ""); rec.Code != http.StatusNoContent {
		t.Fatalf("DELETE /bucket1/obj.txt => %d %q", rec.Code, rec.Body.String())
	}

	// ---- 分片上传 ----
	rec := do(http.MethodPost, "/bucket1/multi.bin?uploads", "")
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "<InitiateMultipartUploadResult") {
		t.Fatalf("POST /bucket1/multi.bin?uploads => %d %q", rec.Code, rec.Body.String())
	}
	uploadID := between(rec.Body.String(), "<UploadId>", "</UploadId>")
	if uploadID == "" {
		t.Fatalf("no uploadId in %q", rec.Body.String())
	}
	if rec := do(http.MethodPut, "/bucket1/multi.bin?uploadId="+uploadID+"&partNumber=1", "part1"); rec.Code != http.StatusOK || rec.Header().Get("ETag") == "" {
		t.Fatalf("UploadPart => %d %q", rec.Code, rec.Body.String())
	}
	if rec := do(http.MethodGet, "/bucket1/multi.bin?uploadId="+uploadID, ""); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "<ListPartsResult") {
		t.Fatalf("ListParts => %d %q", rec.Code, rec.Body.String())
	}
	// ?uploadId 存在但缺 partNumber 时应落到 PutObject，而不是 UploadPart。
	if rec := do(http.MethodPut, "/bucket1/other.bin?uploadId="+uploadID, "body"); rec.Code != http.StatusOK {
		t.Fatalf("PUT /bucket1/other.bin?uploadId => %d %q", rec.Code, rec.Body.String())
	}
	etag := between(do(http.MethodGet, "/bucket1/multi.bin?uploadId="+uploadID, "").Body.String(), "<ETag>", "</ETag>")
	completeXML := strings.Replace(completeXMLFmt, "%s", etag, 1)
	if rec := do(http.MethodPost, "/bucket1/multi.bin?uploadId="+uploadID, completeXML); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "<CompleteMultipartUploadResult") {
		t.Fatalf("CompleteMultipartUpload => %d %q", rec.Code, rec.Body.String())
	}
	if rec := do(http.MethodGet, "/bucket1/multi.bin", ""); rec.Code != http.StatusOK || rec.Body.String() != "part1" {
		t.Fatalf("GET merged object => %d %q", rec.Code, rec.Body.String())
	}
	// 取消分片上传。
	rec = do(http.MethodPost, "/bucket1/abort.bin?uploads", "")
	uploadID = between(rec.Body.String(), "<UploadId>", "</UploadId>")
	if rec := do(http.MethodDelete, "/bucket1/abort.bin?uploadId="+uploadID, ""); rec.Code != http.StatusNoContent {
		t.Fatalf("AbortMultipartUpload => %d %q", rec.Code, rec.Body.String())
	}
	// object 级 POST 既没有 ?uploads 也没有 ?uploadId 时返回 405。
	if rec := do(http.MethodPost, "/bucket1/obj.txt", ""); rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST /bucket1/obj.txt => %d %q", rec.Code, rec.Body.String())
	}

	// ---- 非法路径与方法 ----
	if rec := do(http.MethodGet, "//dbl", ""); rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "InvalidBucketName") {
		t.Fatalf("GET //dbl => %d %q", rec.Code, rec.Body.String())
	}
	if rec := do(http.MethodPatch, "/bucket1", ""); rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("PATCH /bucket1 => %d %q", rec.Code, rec.Body.String())
	}
	if rec := do(http.MethodOptions, "/bucket1", ""); rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("OPTIONS /bucket1 => %d %q", rec.Code, rec.Body.String())
	}
	if rec := do(http.MethodPatch, "/", ""); rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("PATCH / => %d %q", rec.Code, rec.Body.String())
	}
	if rec := do(http.MethodPut, "/", ""); rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("PUT / => %d %q", rec.Code, rec.Body.String())
	}

	// ---- 边界路径 ----
	// key 中的空路径段被存储层判为非法对象名。
	if rec := do(http.MethodPut, "/bucket1/a//b", "dbl"); rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "InvalidArgument") {
		t.Fatalf("PUT /bucket1/a//b => %d %q", rec.Code, rec.Body.String())
	}
	if rec := do(http.MethodPut, "/bucket1//dbl", "dbl"); rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "InvalidArgument") {
		t.Fatalf("PUT /bucket1//dbl => %d %q", rec.Code, rec.Body.String())
	}
	// URL 编码的斜杠按 S3 语义解码后作为 key。
	if rec := do(http.MethodPut, "/bucket1/a%2Fb", "enc"); rec.Code != http.StatusOK {
		t.Fatalf("PUT /bucket1/a%%2Fb => %d %q", rec.Code, rec.Body.String())
	}
	if rec := do(http.MethodGet, "/bucket1/a/b", ""); rec.Code != http.StatusOK || rec.Body.String() != "enc" {
		t.Fatalf("GET /bucket1/a/b => %d %q", rec.Code, rec.Body.String())
	}
	// 公开路径对任意方法都返回健康结果。
	if rec := do(http.MethodPut, "/healthz", ""); rec.Code != http.StatusOK || rec.Body.String() != "ok\n" {
		t.Fatalf("PUT /healthz => %d %q", rec.Code, rec.Body.String())
	}
	// 带查询串的 UI 路径仍然命中内置页面。
	if rec := do(http.MethodGet, "/ui?x=1", ""); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "<html") {
		t.Fatalf("GET /ui?x=1 => %d", rec.Code)
	}
	// 缺尾部斜杠的健康路径不是公开路径，按普通对象路径处理。
	if rec := do(http.MethodGet, "/minio/health", ""); rec.Code != http.StatusNotFound || !strings.Contains(rec.Body.String(), "NoSuchKey") {
		t.Fatalf("GET /minio/health => %d %q", rec.Code, rec.Body.String())
	}
	if rec := do(http.MethodGet, "/healthz/", ""); rec.Code != http.StatusNotFound || !strings.Contains(rec.Body.String(), "NoSuchBucket") {
		t.Fatalf("GET /healthz/ => %d %q", rec.Code, rec.Body.String())
	}
	// /gos3/admin（无尾部斜杠）不是管理接口，按普通对象路径处理。
	if rec := do(http.MethodGet, "/gos3/admin", ""); rec.Code != http.StatusNotFound || !strings.Contains(rec.Body.String(), "NoSuchKey") {
		t.Fatalf("GET /gos3/admin => %d %q", rec.Code, rec.Body.String())
	}
	// 管理接口的未知子路径不再走兜底分发，直接由 gin 返回 404。
	if rec := do(http.MethodGet, "/gos3/admin/nope", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("GET /gos3/admin/nope => %d %q", rec.Code, rec.Body.String())
	}

	// ---- 公开路径 ----
	if rec := do(http.MethodGet, "/healthz", ""); rec.Code != http.StatusOK || rec.Body.String() != "ok\n" {
		t.Fatalf("GET /healthz => %d %q", rec.Code, rec.Body.String())
	}
	if rec := do(http.MethodGet, "/minio/health/ready", ""); rec.Code != http.StatusOK || rec.Body.String() != "ok\n" {
		t.Fatalf("GET /minio/health/ready => %d %q", rec.Code, rec.Body.String())
	}
	if rec := do(http.MethodGet, "/minio/health/cluster", ""); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "\"onlineDrives\"") {
		t.Fatalf("GET /minio/health/cluster => %d %q", rec.Code, rec.Body.String())
	}
	if rec := do(http.MethodGet, "/minio/health/other", ""); rec.Code != http.StatusOK || rec.Body.String() != "ok\n" {
		t.Fatalf("GET /minio/health/other => %d %q", rec.Code, rec.Body.String())
	}
	if rec := do(http.MethodGet, "/ui", ""); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "<html") {
		t.Fatalf("GET /ui => %d", rec.Code)
	}
	if rec := do(http.MethodGet, "/ui/", ""); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "<html") {
		t.Fatalf("GET /ui/ => %d", rec.Code)
	}
	// 管理接口走 Basic 鉴权，缺失凭据时返回 403。
	if rec := do(http.MethodGet, "/gos3/admin/whoami", ""); rec.Code != http.StatusForbidden {
		t.Fatalf("GET /gos3/admin/whoami => %d %q", rec.Code, rec.Body.String())
	}
	req := httptest.NewRequest(http.MethodGet, "/gos3/admin/whoami", nil)
	req.SetBasicAuth(testAccessKey, testSecretKey)
	adminRec := httptest.NewRecorder()
	h.ServeHTTP(adminRec, req)
	if adminRec.Code != http.StatusOK || !strings.Contains(adminRec.Body.String(), "\"root\":true") {
		t.Fatalf("GET /gos3/admin/whoami => %d %q", adminRec.Code, adminRec.Body.String())
	}
}

// TestSignedRequestEndToEnd 校验完整链路（gin 中间件 + 签名鉴权 + 路由）：
// 预签名 GET 能取到对象内容，未签名的请求被拒绝，且响应带请求 ID。
func TestSignedRequestEndToEnd(t *testing.T) {
	srv := newTestServer(t)
	h := srv.Handler()

	// 先用免鉴权的路由入口建桶并写入对象。
	setup := newRouteHandler(t, srv)
	for _, path := range []string{"/bucket1", "/bucket1/obj.txt"} {
		req := httptest.NewRequest(http.MethodPut, path, strings.NewReader("payload"))
		rec := httptest.NewRecorder()
		setup.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("setup PUT %s => %d %q", path, rec.Code, rec.Body.String())
		}
	}

	creds := auth.Credentials{AccessKey: testAccessKey, SecretKey: testSecretKey}
	now := time.Now()
	signedURL := sign.PresignGetURL("http", "example.com", "/bucket1/obj.txt", creds, config.DefaultRegion, now, time.Hour)

	req := httptest.NewRequest(http.MethodGet, signedURL, nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Body.String() != "payload" {
		t.Fatalf("signed GET => %d %q", rec.Code, rec.Body.String())
	}
	if rec.Header().Get("x-amz-request-id") == "" {
		t.Fatal("missing x-amz-request-id header")
	}

	// 未签名请求应被拒绝。
	req = httptest.NewRequest(http.MethodGet, "/bucket1/obj.txt", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), "AccessDenied") {
		t.Fatalf("unsigned GET => %d %q", rec.Code, rec.Body.String())
	}
}

// panicStore 在 ListBuckets 上 panic，用于验证 gin 链路的 panic 兜底。
type panicStore struct {
	store.Store
}

func (panicStore) ListBuckets(context.Context) ([]store.BucketInfo, error) {
	panic("boom")
}

// TestPanicRecovered 校验 gin 链路下处理器 panic 时被兜底捕获，返回 S3 风格的 500 而不是打挂进程。
func TestPanicRecovered(t *testing.T) {
	dir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	st, err := store.NewFS(dir, logger)
	if err != nil {
		t.Fatal(err)
	}
	iamStore, err := iam.New(filepath.Join(dir, ".iam"), auth.Credentials{AccessKey: testAccessKey, SecretKey: testSecretKey}, logger)
	if err != nil {
		t.Fatal(err)
	}
	cfg := config.Default()
	cfg.RootUser = testAccessKey
	cfg.RootPass = testSecretKey
	srv := New(cfg, panicStore{Store: st}, iamStore, logger, nil)

	creds := auth.Credentials{AccessKey: testAccessKey, SecretKey: testSecretKey}
	signedURL := sign.PresignGetURL("http", "example.com", "/", creds, config.DefaultRegion, time.Now(), time.Hour)
	req := httptest.NewRequest(http.MethodGet, signedURL, nil)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusInternalServerError || !strings.Contains(rec.Body.String(), "InternalError") {
		t.Fatalf("panic recovery => %d %q", rec.Code, rec.Body.String())
	}
}

// between 取出 XML 中两个标签之间的文本。
func between(s, start, end string) string {
	i := strings.Index(s, start)
	if i < 0 {
		return ""
	}
	rest := s[i+len(start):]
	j := strings.Index(rest, end)
	if j < 0 {
		return ""
	}
	return rest[:j]
}
