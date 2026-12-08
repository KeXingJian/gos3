package server

import (
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/kxj/gos3/internal/api"
)

// allMethods 是 HTTP 的标准方法集合，与 gin 内部使用的集合一致。
var allMethods = []string{
	http.MethodGet, http.MethodPost, http.MethodPut, http.MethodPatch,
	http.MethodHead, http.MethodDelete, http.MethodConnect, http.MethodOptions,
	http.MethodTrace,
}

// 本文件把声明式路由表（routes.go）编译成 gin 路由，并把请求交给对应操作。
//
// 请求处理链路：
//
//	gin 引擎 -> 中间件链（tracing/recoverer/requestID/accessLog/auth）
//	         -> resolve() 按路由表解析出「命中的操作 + S3 目标」
//	         -> op.handle 调用 internal/api 的 S3 接口
//
// auth 中间件与最终分发都用同一个 resolve()，因此
// 「鉴权用的权限」与「实际执行的操作」永远来自同一张表，不会走偏。

// newRouter 构建 gin 引擎，作为 HTTP 接入层的唯一路由入口。
//
// 路由表见 routes.go；公开路径（健康检查 / 内置 UI / 管理接口）见 registerPublicRoutes。
func (s *Server) newRouter(skew time.Duration) *gin.Engine {
	r := newEngine()
	r.Use(s.tracing(), s.recoverer(), s.requestID(), s.accessLog(), s.auth(skew))
	s.registerRoutes(r)
	return r
}

// newEngine 按项目约定创建 gin 引擎。
func newEngine() *gin.Engine {
	// 关闭 gin 的调试输出（路由表打印），服务端只需要结构化日志。
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	// 尾部不补斜杆,否则那会破坏签名校验（重定向后客户端不会重新签名），故关闭。
	r.RedirectTrailingSlash = false
	// 不能开启 gin 的 HandleMethodNotAllowed：它会对每个 HTTP 方法的路由树各做一次
	// 查找，并把回溯记录追加到长度上限为 maxSections（路由中最多的 '/' 数）的切片里。
	// 静态路由与根级通配路由共存时（如 "/healthz/"），每个方法树都会追加一条记录，
	// 切片越界 panic，且发生在中间件之前、无法被兜底捕获。
	// 因此改为在路由表里显式注册全部标准方法，由表驱动地返回 405。
	r.HandleMethodNotAllowed = false
	return r
}

// registerRoutes 注册全部路由（不含中间件，便于单测直接验证路由表）。
func (s *Server) registerRoutes(r *gin.Engine) {
	r.NoRoute(func(c *gin.Context) {
		api.WriteError(c.Writer, c.Request, api.ErrNoSuchBucket)
	})
	s.registerPublicRoutes(r)
	s.registerS3Routes(r)
}

// registerPublicRoutes 注册公开路径（不参与 S3 签名鉴权）。
// 这些路径不是 S3 协议的一部分，没有子资源概念，因此不走路由表，直接挂在 gin 上。
func (s *Server) registerPublicRoutes(r *gin.Engine) {
	r.Any("/healthz", func(c *gin.Context) {
		s.api.Health(c.Writer, c.Request)
	})
	// gin 不允许 catch-all 与同层静态路由共存，故统一用 catch-all 再按参数分流：
	// /minio/health/ready、/minio/health/cluster 有专用语义，其余按存活检查处理。
	r.Any("/minio/health/*p", func(c *gin.Context) {
		switch strings.TrimPrefix(c.Param("p"), "/") {
		case "ready":
			s.api.HealthReady(c.Writer, c.Request)
		case "cluster":
			s.api.HealthCluster(c.Writer, c.Request)
		default:
			s.api.Health(c.Writer, c.Request)
		}
	})
	r.Any("/ui", func(c *gin.Context) {
		s.api.ServeUI(c.Writer, c.Request)
	})
	r.Any("/ui/", func(c *gin.Context) {
		s.api.ServeUI(c.Writer, c.Request)
	})
	r.Any("/gos3/admin/*p", func(c *gin.Context) {
		s.api.ServeAdmin(c.Writer, c.Request)
	})
}

// registerS3Routes 把路由表编译成 gin 路由。
//
// 表里出现过的「方法 + 路径」注册为真实路由；其余标准方法注册为 405
// （gin 的 HandleMethodNotAllowed 会 panic，见 newEngine 的注释）。
func (s *Server) registerS3Routes(r *gin.Engine) {
	for _, spec := range s3Routes {
		supported := make(map[string]bool, len(spec.ops))
		for _, o := range spec.ops {
			supported[o.method] = true
		}
		for _, method := range allMethods {
			if supported[method] {
				r.Handle(method, spec.path, s.dispatch())
				continue
			}
			r.Handle(method, spec.path, s.methodNotAllowed)
		}
	}
}

// dispatch 是所有 S3 路由共用的处理器：解析出命中的操作后交给它执行。
func (s *Server) dispatch() gin.HandlerFunc {
	return func(c *gin.Context) {
		o, t, ok := resolve(c)
		if !ok {
			// 该「方法 + 路径 + 子资源」组合没有对应操作。
			api.WriteError(c.Writer, c.Request, api.ErrMethodNotAllowed)
			return
		}
		if t.bucket == "" && o.scope != scopeRoot {
			// 路径以 "//" 开头等导致 bucket 名为空。
			api.WriteError(c.Writer, c.Request, api.ErrInvalidBucketName)
			return
		}
		o.handle(s, c.Writer, c.Request, t)
	}
}

// methodNotAllowed 返回 S3 风格的 405 错误。
func (s *Server) methodNotAllowed(c *gin.Context) {
	api.WriteError(c.Writer, c.Request, api.ErrMethodNotAllowed)
}

// resolve 按路由表解析本次请求命中的操作与 S3 目标。
//
// 鉴权中间件与最终分发都调用它，保证两边看到的是同一张表的同一行。
func resolve(c *gin.Context) (op, s3Target, bool) {
	spec, ok := specOf(c.FullPath())
	if !ok {
		return op{}, s3Target{}, false
	}
	t := targetOf(c)
	ops := spec.ops
	if spec.fallback != nil && t.object == "" {
		// "/{bucket}/" 与 "/{bucket}" 等价。
		ops = spec.fallback
	}
	o, ok := matchOp(ops, c.Request.Method, c.Request.URL.Query())
	if !ok {
		return op{}, t, false
	}
	return o, t, true
}

// specOf 按 gin 路径模板取路由描述。
func specOf(fullPath string) (routeSpec, bool) {
	for _, spec := range s3Routes {
		if spec.path == fullPath {
			return spec, true
		}
	}
	return routeSpec{}, false
}

// targetOf 从 gin 的路由参数还原 S3 目标。
func targetOf(c *gin.Context) s3Target {
	return s3Target{bucket: c.Param("bucket"), object: objectKey(c)}
}

// objectKey 从 gin 的 catch-all 参数还原 S3 object key。
// gin 的 *object 以 "/" 开头（如 "/a/b.txt"），去掉该前导斜杠即为 key；
// "/bucket/" 对应空 key，即 bucket 级操作。
func objectKey(c *gin.Context) string {
	return strings.TrimPrefix(c.Param("object"), "/")
}
