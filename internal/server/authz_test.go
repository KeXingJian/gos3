package server

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/kxj/gos3/internal/auth"
	"github.com/kxj/gos3/internal/config"
	"github.com/kxj/gos3/internal/iam"
)

// TestRouteIAMAction 锁定「每条路由需要哪个 IAM 权限」。
//
// 路由表是路由、鉴权、处理器三者的唯一来源，因此权限契约也写在这里：
// 一旦有人改了某条路由的权限要求，这个用例会立刻失败。
func TestRouteIAMAction(t *testing.T) {
	cases := []struct {
		name     string
		ops      []op
		method   string
		params   url.Values
		action   string
		resource string
	}{
		{"列出 bucket", rootOps, http.MethodGet, nil, "s3:ListAllMyBuckets", "*"},
		{"bucket 列举对象", bucketOps, http.MethodGet, nil, "s3:ListBucket", "arn:aws:s3:::bkt"},
		{"bucket 位置", bucketOps, http.MethodGet, url.Values{"location": {""}}, "s3:GetBucketLocation", "arn:aws:s3:::bkt"},
		{"bucket 版本状态", bucketOps, http.MethodGet, url.Values{"versioning": {""}}, "s3:GetBucketVersioning", "arn:aws:s3:::bkt"},
		{"bucket 生命周期", bucketOps, http.MethodGet, url.Values{"lifecycle": {""}}, "s3:GetLifecycleConfiguration", "arn:aws:s3:::bkt"},
		{"bucket 版本列表", bucketOps, http.MethodGet, url.Values{"versions": {""}}, "s3:ListBucketVersions", "arn:aws:s3:::bkt"},
		{"bucket 分片列表", bucketOps, http.MethodGet, url.Values{"uploads": {""}}, "s3:ListBucketMultipartUploads", "arn:aws:s3:::bkt"},
		{"bucket 探测", bucketOps, http.MethodHead, nil, "s3:ListBucket", "arn:aws:s3:::bkt"},
		{"建桶", bucketOps, http.MethodPut, nil, "s3:CreateBucket", "arn:aws:s3:::bkt"},
		{"设置版本状态", bucketOps, http.MethodPut, url.Values{"versioning": {""}}, "s3:PutBucketVersioning", "arn:aws:s3:::bkt"},
		{"设置生命周期", bucketOps, http.MethodPut, url.Values{"lifecycle": {""}}, "s3:PutLifecycleConfiguration", "arn:aws:s3:::bkt"},
		{"删桶", bucketOps, http.MethodDelete, nil, "s3:DeleteBucket", "arn:aws:s3:::bkt"},
		{"删除生命周期", bucketOps, http.MethodDelete, url.Values{"lifecycle": {""}}, "s3:PutLifecycleConfiguration", "arn:aws:s3:::bkt"},
		// 批量删除对象属于写操作，必须要求 s3:DeleteObject，
		// 不能只凭 s3:ListBucket 就放行。
		{"批量删除对象", bucketOps, http.MethodPost, url.Values{"delete": {""}}, "s3:DeleteObject", "arn:aws:s3:::bkt"},
		{"取对象", objectOps, http.MethodGet, nil, "s3:GetObject", "arn:aws:s3:::bkt/key"},
		{"取对象标签", objectOps, http.MethodGet, url.Values{"tagging": {""}}, "s3:GetObjectTagging", "arn:aws:s3:::bkt/key"},
		{"列分片", objectOps, http.MethodGet, url.Values{"uploadId": {"u1"}}, "s3:ListMultipartUploadParts", "arn:aws:s3:::bkt/key"},
		{"写对象", objectOps, http.MethodPut, nil, "s3:PutObject", "arn:aws:s3:::bkt/key"},
		{"写对象标签", objectOps, http.MethodPut, url.Values{"tagging": {""}}, "s3:PutObjectTagging", "arn:aws:s3:::bkt/key"},
		{"上传分片", objectOps, http.MethodPut, url.Values{"uploadId": {"u1"}, "partNumber": {"1"}}, "s3:PutObject", "arn:aws:s3:::bkt/key"},
		{"探测对象", objectOps, http.MethodHead, nil, "s3:GetObject", "arn:aws:s3:::bkt/key"},
		{"删对象", objectOps, http.MethodDelete, nil, "s3:DeleteObject", "arn:aws:s3:::bkt/key"},
		{"删对象标签", objectOps, http.MethodDelete, url.Values{"tagging": {""}}, "s3:DeleteObjectTagging", "arn:aws:s3:::bkt/key"},
		{"取消分片", objectOps, http.MethodDelete, url.Values{"uploadId": {"u1"}}, "s3:AbortMultipartUpload", "arn:aws:s3:::bkt/key"},
		{"发起分片", objectOps, http.MethodPost, url.Values{"uploads": {""}}, "s3:PutObject", "arn:aws:s3:::bkt/key"},
		{"合并分片", objectOps, http.MethodPost, url.Values{"uploadId": {"u1"}}, "s3:PutObject", "arn:aws:s3:::bkt/key"},
	}
	for _, c := range cases {
		o, ok := matchOp(c.ops, c.method, c.params)
		if !ok {
			t.Fatalf("%s: 路由表里没有匹配的操作", c.name)
		}
		if o.action != c.action {
			t.Errorf("%s: 权限 = %q, 期望 %q", c.name, o.action, c.action)
		}
		tgt := s3Target{bucket: "bkt", object: "key"}
		if o.scope == scopeRoot {
			tgt = s3Target{}
		}
		if got := iamResource(o.scope, tgt); got != c.resource {
			t.Errorf("%s: 资源 = %q, 期望 %q", c.name, got, c.resource)
		}
	}
}

// TestBatchDeleteNeedsDeleteObject 校验批量删除对象需要 s3:DeleteObject 权限：
// 只有 s3:ListBucket 的用户不得删掉对象。
//
// 这条路由过去与「鉴权用的动作」是两份独立维护的 switch，批量删除误用了
// s3:ListBucket，导致只读用户也能删对象。路由表合并后二者同源，问题消除。
func TestBatchDeleteNeedsDeleteObject(t *testing.T) {
	srv, iamStore := newTestServerWithIAM(t)

	// 建一个只有 s3:ListBucket 的用户。
	if err := iamStore.SetPolicy("readonly", iam.Policy{
		Version: "2012-10-17",
		Statement: []iam.Statement{{
			Effect:   "Allow",
			Action:   []string{"s3:ListBucket"},
			Resource: []string{"arn:aws:s3:::bucket1"},
		}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := iamStore.AddUser(iam.User{AccessKey: "reader", SecretKey: "readerpass"}); err != nil {
		t.Fatal(err)
	}
	if err := iamStore.AttachPolicy("reader", "readonly"); err != nil {
		t.Fatal(err)
	}

	// 用 root 建桶并写入对象。
	setup := newRouteHandler(t, srv)
	for _, path := range []string{"/bucket1", "/bucket1/obj.txt"} {
		req := httptest.NewRequest(http.MethodPut, path, strings.NewReader("payload"))
		rec := httptest.NewRecorder()
		setup.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("setup PUT %s => %d %q", path, rec.Code, rec.Body.String())
		}
	}

	// 只读用户发起批量删除 -> 403。
	body := `<Delete><Object><Key>obj.txt</Key></Object></Delete>`
	req := httptest.NewRequest(http.MethodPost, "/bucket1?delete", strings.NewReader(body))
	signRequest(t, req, auth.Credentials{AccessKey: "reader", SecretKey: "readerpass"}, config.DefaultRegion)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), "AccessDenied") {
		t.Fatalf("只读用户批量删除 => %d %q, 期望 403 AccessDenied", rec.Code, rec.Body.String())
	}

	// 对象应仍在：用 root 读回确认。
	req = httptest.NewRequest(http.MethodGet, "/bucket1/obj.txt", nil)
	signRequest(t, req, auth.Credentials{AccessKey: testAccessKey, SecretKey: testSecretKey}, config.DefaultRegion)
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Body.String() != "payload" {
		t.Fatalf("root 读取对象 => %d %q, 期望 200 payload", rec.Code, rec.Body.String())
	}
}
