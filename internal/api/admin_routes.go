package api

import (
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
)

// adminPrefix 是管理接口的挂载前缀。RegisterAdminRoutes 的调用方必须使用该前缀，
// adminBucketAuth 依赖它把请求路径还原成 adminBucketAction 需要的 rest。
const adminPrefix = "/gos3/admin"

// adminSessionKey 是管理端会话在 gin.Context 中的键。
const adminSessionKey = "gos3.admin.session"

// adminMethods 覆盖 gin 支持的全部标准方法，用于把「路径存在但方法不支持」
// 显式注册成 405。gin 的 HandleMethodNotAllowed 在静态路由与通配路由共存时会 panic
// （见 server.newEngine 的注释），因此这里沿用表驱动的方式注册。
var adminMethods = []string{
	http.MethodGet, http.MethodPost, http.MethodPut, http.MethodPatch,
	http.MethodHead, http.MethodDelete, http.MethodConnect, http.MethodOptions,
	http.MethodTrace,
}

// RegisterAdminRoutes 把管理接口注册到 gin 路由组（调用方以 /gos3/admin 为前缀挂载）。
//
// 路由与权限：
//	GET            /whoami       登录身份（root 与普通 IAM 用户都可）
//	GET|PUT|DELETE /users        用户管理（仅 root）
//	GET|PUT|DELETE /policies     策略管理（仅 root）
//	PUT            /attach       绑定策略（仅 root）
//	PUT            /detach       解绑策略（仅 root）
//	GET            /presign      生成预签名 URL（按 s3:GetObject 授权）
//	GET            /versions     对象历史版本（按 s3:ListBucketVersions 授权）
//	GET            /catalog/search|stats|status  元数据检索（仅 root）
//	POST           /catalog/sql|reindex          元数据查询/重建（仅 root）
//	GET|PUT        /buckets                      列桶/建桶（按 S3 策略授权）
//	DELETE         /buckets/:bucket              删桶（按 S3 策略授权）
//	GET            /buckets/:bucket/objects      列对象（按 S3 策略授权）
//	GET|PUT|DELETE /buckets/:bucket/objects/*object  对象读写删（按 S3 策略授权）

// 鉴权、root 校验与逐操作策略授权都在中间件里完成，处理器只关心业务。
func (h *Handler) RegisterAdminRoutes(g *gin.RouterGroup) {
	g.Use(h.adminAuth)

	h.adminRoute(g, "/whoami", map[string]gin.HandlerFunc{
		http.MethodGet: func(c *gin.Context) { h.adminWhoami(c.Writer, adminSessionOf(c)) },
	})

	// 用户/策略管理只允许 root，避免普通用户提权。
	rootOnly := g.Group("", h.requireRoot)
	h.adminRoute(rootOnly, "/users", map[string]gin.HandlerFunc{
		http.MethodGet:    adminHTTP(h.adminUsers),
		http.MethodPut:    adminHTTP(h.adminUsers),
		http.MethodDelete: adminHTTP(h.adminUsers),
	})
	h.adminRoute(rootOnly, "/policies", map[string]gin.HandlerFunc{
		http.MethodGet:    adminHTTP(h.adminPolicies),
		http.MethodPut:    adminHTTP(h.adminPolicies),
		http.MethodDelete: adminHTTP(h.adminPolicies),
	})
	h.adminRoute(rootOnly, "/attach", map[string]gin.HandlerFunc{
		http.MethodPut: adminHTTP(h.adminAttach),
	})
	h.adminRoute(rootOnly, "/detach", map[string]gin.HandlerFunc{
		http.MethodPut: adminHTTP(h.adminDetach),
	})
	h.adminRoute(rootOnly, "/catalog/search", map[string]gin.HandlerFunc{
		http.MethodGet: adminHTTP(h.adminCatalogSearch),
	})
	h.adminRoute(rootOnly, "/catalog/stats", map[string]gin.HandlerFunc{
		http.MethodGet: adminHTTP(h.adminCatalogStats),
	})
	h.adminRoute(rootOnly, "/catalog/sql", map[string]gin.HandlerFunc{
		http.MethodPost: adminHTTP(h.adminCatalogSQL),
	})
	h.adminRoute(rootOnly, "/catalog/status", map[string]gin.HandlerFunc{
		http.MethodGet: adminHTTP(h.adminCatalogStatus),
	})
	h.adminRoute(rootOnly, "/catalog/reindex", map[string]gin.HandlerFunc{
		http.MethodPost: adminHTTP(h.adminCatalogReindex),
	})

	h.adminRoute(g, "/presign", map[string]gin.HandlerFunc{
		http.MethodGet: adminWithSession(h.adminPresign),
	})
	h.adminRoute(g, "/versions", map[string]gin.HandlerFunc{
		http.MethodGet: adminWithSession(h.adminObjectVersions),
	})

	// bucket/object 操作按当前身份的 S3 策略逐操作授权。
	buckets := g.Group("/buckets", h.adminBucketAuth)
	h.adminRoute(buckets, "", map[string]gin.HandlerFunc{
		http.MethodGet: adminHTTP(h.adminListBuckets),
		http.MethodPut: adminHTTP(h.adminCreateBucket),
	})
	h.adminRoute(buckets, "/:bucket", map[string]gin.HandlerFunc{
		http.MethodDelete: func(c *gin.Context) { h.adminDeleteBucket(c.Writer, c.Request, c.Param("bucket")) },
	})
	h.adminRoute(buckets, "/:bucket/objects", map[string]gin.HandlerFunc{
		http.MethodGet: func(c *gin.Context) { h.adminListObjects(c.Writer, c.Request, c.Param("bucket")) },
	})
	h.adminRoute(buckets, "/:bucket/objects/*object", map[string]gin.HandlerFunc{
		http.MethodGet:    adminObject(h.adminGetObject),
		http.MethodPut:    adminObject(h.adminPutObject),
		http.MethodDelete: adminObject(h.adminDeleteObject),
	})
}

// adminRoute 为一条路径注册全部标准方法：命中的方法交给 fn，
// 其余方法注册为 405，避免落到 NoRoute 得到 404。
func (h *Handler) adminRoute(g *gin.RouterGroup, path string, handlers map[string]gin.HandlerFunc) {
	for _, method := range adminMethods {
		if fn, ok := handlers[method]; ok {
			g.Handle(method, path, fn)
			continue
		}
		g.Handle(method, path, adminMethodNotAllowed)
	}
}

// adminHTTP 把 net/http 风格的处理器适配成 gin.HandlerFunc。
func adminHTTP(fn func(http.ResponseWriter, *http.Request)) gin.HandlerFunc {
	return func(c *gin.Context) { fn(c.Writer, c.Request) }
}

// adminWithSession 把需要登录身份的处理器适配成 gin.HandlerFunc。
func adminWithSession(fn func(http.ResponseWriter, *http.Request, adminSession)) gin.HandlerFunc {
	return func(c *gin.Context) { fn(c.Writer, c.Request, adminSessionOf(c)) }
}

// adminObject 把 bucket/object 处理器适配成 gin.HandlerFunc，从路径参数取 bucket 与 key。
func adminObject(fn func(http.ResponseWriter, *http.Request, string, string)) gin.HandlerFunc {
	return func(c *gin.Context) {
		object := strings.TrimPrefix(c.Param("object"), "/")
		fn(c.Writer, c.Request, c.Param("bucket"), object)
	}
}

// adminMethodNotAllowed 返回 405，与处理器内部的默认分支保持一致（无响应体）。
func adminMethodNotAllowed(c *gin.Context) {
	c.Writer.WriteHeader(http.StatusMethodNotAllowed)
}

// adminAuth 校验 Basic 凭据并把会话写入 gin.Context；失败时直接结束请求。
func (h *Handler) adminAuth(c *gin.Context) {
	if h.IAM == nil {
		writeJSONStatus(c.Writer, http.StatusInternalServerError, map[string]string{"error": "iam not configured"})
		c.Abort()
		return
	}
	sess, ok := h.adminSession(c.Request)
	if !ok {
		WriteError(c.Writer, c.Request, ErrAccessDenied)
		c.Abort()
		return
	}
	c.Set(adminSessionKey, sess)
}

// requireRoot 拒绝非 root 会话。
func (h *Handler) requireRoot(c *gin.Context) {
	if !adminSessionOf(c).Root {
		writeAdminForbidden(c.Writer)
		c.Abort()
	}
}

// adminBucketAuth 把管理端 bucket/object 路由映射为 S3 action + resource，
// 再按当前身份的策略逐操作授权。rest 从实际请求路径还原，保持与
// adminBucketAction 单测一致的口径。
func (h *Handler) adminBucketAuth(c *gin.Context) {
	rest := strings.TrimPrefix(c.Request.URL.Path, adminPrefix+"/buckets")
	action, resource, routed := adminBucketAction(c.Request.Method, rest, c.Request.URL.Query())
	if !routed {
		// 路由已经限定到具体形态，这里只是兜底，避免下层宽松解析绕过授权。
		http.NotFound(c.Writer, c.Request)
		c.Abort()
		return
	}
	sess := adminSessionOf(c)
	if !h.IAM.IsAllowed(sess.AccessKey, action, resource) {
		h.Logger.Warn("[gos3: admin-access-denied]",
			"access-key", sess.AccessKey, "action", action, "resource", resource)
		WriteError(c.Writer, c.Request, ErrAccessDenied)
		c.Abort()
	}
}

// adminSessionOf 取当前请求的管理端会话（adminAuth 保证存在）。
func adminSessionOf(c *gin.Context) adminSession {
	if v, ok := c.Get(adminSessionKey); ok {
		if sess, ok := v.(adminSession); ok {
			return sess
		}
	}
	return adminSession{}
}
