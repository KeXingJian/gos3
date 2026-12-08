package server

import (
	"net/http"
	"net/url"

	"github.com/kxj/gos3/internal/api"
)

// 本文件是 S3 的**声明式路由表**。
//
// 写法对齐 Spring MVC：一行 = 一个 @XxxMapping 注解。
//
//	GET  /{bucket}?lifecycle   ->  s3:GetLifecycleConfiguration  ->  GetBucketLifecycle
//	PUT  /{bucket}/{key}?tagging ->  s3:PutObjectTagging          ->  PutObjectTagging
//
// 每一行同时声明三件事：
//
//  1. 怎么匹配：HTTP 方法 + 必需的查询参数；
//  2. 要什么权限：IAM 动作 + 作用范围（root / bucket / object）；
//  3. 做什么：落到 internal/api 的哪个 S3 接口。
//
// 匹配规则（matchOp）：同一路径下按表内顺序，取第一行「方法相同且查询参数齐全」的。
// 因此更具体的子资源要写在更前面 —— 与 Spring 的「最具体的映射优先」一致。
//
// 好处：路由、鉴权、处理器三者写在同一张表里，不会各写一份 switch 而彼此走偏。

// s3Target 是一次请求命中的 S3 目标。
type s3Target struct {
	bucket string // bucket 名
	object string // object key；为空表示 bucket 级请求
}

// opScope 表示操作作用的资源范围，决定 IAM 资源串。
type opScope int

const (
	scopeRoot   opScope = iota // 根路径，资源为 "*"
	scopeBucket                // bucket 级，资源为 arn:aws:s3:::bucket
	scopeObject                // object 级，资源为 arn:aws:s3:::bucket/object
)

// opHandler 是一次 S3 操作的处理函数。
type opHandler func(s *Server, w http.ResponseWriter, r *http.Request, t s3Target)

// op 声明一个 S3 操作，等价于 Spring 的一个 @XxxMapping 注解。
type op struct {
	method string    // HTTP 方法
	params []string  // 该操作要求的查询参数（必须全部出现才命中）；空表示不限定子资源
	action string    // 该操作要求的 IAM 权限，如 s3:GetObject
	scope  opScope   // IAM 权限的作用范围
	handle opHandler // 落到哪个 S3 接口
}

// ---------------------------------------------------------------------------
// 操作表
// ---------------------------------------------------------------------------

// rootOps 是根路径（/）的操作表。
var rootOps = []op{
	rootOp(http.MethodGet, "s3:ListAllMyBuckets", (*api.Handler).ListBuckets),
}

// bucketOps 是 bucket 级（/{bucket}）的操作表。
//
// 同一方法内按表内顺序匹配；更具体的子资源在前。
var bucketOps = []op{
	// GET：子资源 location / versioning / lifecycle / versions / uploads，缺省列举对象。
	bucketOp(http.MethodGet, "s3:GetLifecycleConfiguration", (*api.Handler).GetBucketLifecycle, "lifecycle"),
	bucketOp(http.MethodGet, "s3:ListBucketVersions", (*api.Handler).ListObjectVersions, "versions"),
	bucketOp(http.MethodGet, "s3:ListBucketMultipartUploads", (*api.Handler).ListMultipartUploads, "uploads"),
	bucketOp(http.MethodGet, "s3:GetBucketLocation", (*api.Handler).GetBucketLocation, "location"),
	bucketOp(http.MethodGet, "s3:GetBucketVersioning", (*api.Handler).GetBucketVersioning, "versioning"),
	bucketOp(http.MethodGet, "s3:ListBucket", (*api.Handler).ListObjects),
	// PUT：子资源 versioning / lifecycle，缺省建桶。
	bucketOp(http.MethodPut, "s3:PutBucketVersioning", (*api.Handler).SetBucketVersioning, "versioning"),
	bucketOp(http.MethodPut, "s3:PutLifecycleConfiguration", (*api.Handler).SetBucketLifecycle, "lifecycle"),
	bucketOp(http.MethodPut, "s3:CreateBucket", (*api.Handler).CreateBucket),
	// HEAD：探测桶是否存在（沿用 s3:ListBucket 权限）。
	bucketOp(http.MethodHead, "s3:ListBucket", (*api.Handler).HeadBucket),
	// DELETE：子资源 lifecycle，缺省删桶。
	bucketOp(http.MethodDelete, "s3:PutLifecycleConfiguration", (*api.Handler).DeleteBucketLifecycle, "lifecycle"),
	bucketOp(http.MethodDelete, "s3:DeleteBucket", (*api.Handler).DeleteBucket),
	// POST：仅支持 ?delete 批量删除。
	bucketOp(http.MethodPost, "s3:DeleteObject", (*api.Handler).DeleteObjects, "delete"),
}

// objectOps 是 object 级（/{bucket}/{key}）的操作表。
var objectOps = []op{
	// GET：子资源 tagging / uploadId，缺省取对象内容。
	objectOp(http.MethodGet, "s3:GetObjectTagging", (*api.Handler).GetObjectTagging, "tagging"),
	objectOp(http.MethodGet, "s3:ListMultipartUploadParts", (*api.Handler).ListParts, "uploadId"),
	objectOp(http.MethodGet, "s3:GetObject", (*api.Handler).GetObject),
	// PUT：子资源 tagging / uploadId+partNumber，缺省写对象。
	objectOp(http.MethodPut, "s3:PutObjectTagging", (*api.Handler).PutObjectTagging, "tagging"),
	objectOp(http.MethodPut, "s3:PutObject", (*api.Handler).UploadPart, "uploadId", "partNumber"),
	objectOp(http.MethodPut, "s3:PutObject", (*api.Handler).PutObject),
	// HEAD：tagging 子资源不支持 HEAD，命中即 405。
	objectNotAllowed(http.MethodHead, "s3:GetObject", "tagging"),
	objectOp(http.MethodHead, "s3:GetObject", (*api.Handler).HeadObject),
	// DELETE：子资源 tagging / uploadId，缺省删对象。
	objectOp(http.MethodDelete, "s3:DeleteObjectTagging", (*api.Handler).DeleteObjectTagging, "tagging"),
	objectOp(http.MethodDelete, "s3:AbortMultipartUpload", (*api.Handler).AbortMultipartUpload, "uploadId"),
	objectOp(http.MethodDelete, "s3:DeleteObject", (*api.Handler).DeleteObject),
	// POST：?uploads 发起分片、?uploadId 合并分片；tagging 子资源不支持 POST。
	objectNotAllowed(http.MethodPost, "s3:PutObject", "tagging"),
	objectOp(http.MethodPost, "s3:PutObject", (*api.Handler).CreateMultipartUpload, "uploads"),
	objectOp(http.MethodPost, "s3:PutObject", (*api.Handler).CompleteMultipartUpload, "uploadId"),
}

// ---------------------------------------------------------------------------
// 路由声明
// ---------------------------------------------------------------------------

// routeSpec 把一条 gin 路径模板与它的操作表绑定。
type routeSpec struct {
	path string // gin 路径模板
	ops  []op   // 该路径的操作表
	// fallback：路径参数为空时改用的操作表。
	// S3 中 "/{bucket}/" 与 "/{bucket}" 等价，故 object 为空时回退到 bucket 级表。
	fallback []op
}

// s3Routes 是全部 S3 路由。注册顺序与 gin 的路由树顺序一致。
var s3Routes = []routeSpec{
	{path: "/", ops: rootOps},
	{path: "/:bucket", ops: bucketOps},
	{path: "/:bucket/*object", ops: objectOps, fallback: bucketOps},
}

// ---------------------------------------------------------------------------
// 操作表构造器
// ---------------------------------------------------------------------------

// rootOp 声明一个根路径操作（与 bucket/object 无关）。
func rootOp(method, action string, fn func(*api.Handler, http.ResponseWriter, *http.Request)) op {
	return op{
		method: method,
		action: action,
		scope:  scopeRoot,
		handle: func(s *Server, w http.ResponseWriter, r *http.Request, _ s3Target) {
			fn(s.api, w, r)
		},
	}
}

// bucketOp 声明一个 bucket 级操作。
func bucketOp(method, action string, fn func(*api.Handler, http.ResponseWriter, *http.Request, string), params ...string) op {
	return op{
		method: method,
		params: params,
		action: action,
		scope:  scopeBucket,
		handle: func(s *Server, w http.ResponseWriter, r *http.Request, t s3Target) {
			fn(s.api, w, r, t.bucket)
		},
	}
}

// objectOp 声明一个 object 级操作。
func objectOp(method, action string, fn func(*api.Handler, http.ResponseWriter, *http.Request, string, string), params ...string) op {
	return op{
		method: method,
		params: params,
		action: action,
		scope:  scopeObject,
		handle: func(s *Server, w http.ResponseWriter, r *http.Request, t s3Target) {
			fn(s.api, w, r, t.bucket, t.object)
		},
	}
}

// objectNotAllowed 声明一个「object 子资源不支持该方法」的操作：命中即返回 405。
// 用来把「tagging 子资源只支持 GET/PUT/DELETE」这类规则显式写进表里，
// 而不是靠「匹配不上 -> 405」隐式兜底。
func objectNotAllowed(method, action string, params ...string) op {
	return op{
		method: method,
		params: params,
		action: action,
		scope:  scopeObject,
		handle: func(s *Server, w http.ResponseWriter, r *http.Request, _ s3Target) {
			api.WriteError(w, r, api.ErrMethodNotAllowed)
		},
	}
}

// ---------------------------------------------------------------------------
// 匹配
// ---------------------------------------------------------------------------

// matchOp 按操作表顺序，返回第一行「方法相同且查询参数齐全」的操作。
func matchOp(ops []op, method string, q url.Values) (op, bool) {
	for _, o := range ops {
		if o.method != method {
			continue
		}
		if !hasAllParams(q, o.params) {
			continue
		}
		return o, true
	}
	return op{}, false
}

// hasAllParams 判断查询串里是否包含全部要求的参数。
func hasAllParams(q url.Values, params []string) bool {
	for _, p := range params {
		if !q.Has(p) {
			return false
		}
	}
	return true
}

// iamResource 按作用范围拼出 IAM 资源串。
func iamResource(scope opScope, t s3Target) string {
	switch scope {
	case scopeRoot:
		return "*"
	case scopeBucket:
		return "arn:aws:s3:::" + t.bucket
	default:
		return "arn:aws:s3:::" + t.bucket + "/" + t.object
	}
}
