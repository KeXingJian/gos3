package server

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/kxj/gos3/internal/api"
	"github.com/kxj/gos3/internal/sign"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// tracing 提取上游 W3C trace context 并开启服务端 span。
func (s *Server) tracing() gin.HandlerFunc {
	tracer := otel.Tracer("gos3/http")
	propagator := otel.GetTextMapPropagator()
	return func(c *gin.Context) {
		ctx := propagator.Extract(c.Request.Context(), propagation.HeaderCarrier(c.Request.Header))
		ctx, span := tracer.Start(ctx, "HTTP "+c.Request.Method, trace.WithSpanKind(trace.SpanKindServer))
		defer span.End()

		c.Request = c.Request.WithContext(ctx)
		c.Next()

		status := c.Writer.Status()
		span.SetAttributes(
			attribute.String("http.request.method", c.Request.Method),
			attribute.String("url.path", c.Request.URL.Path),
			attribute.Int("http.response.status_code", status),
		)
		if status >= http.StatusInternalServerError {
			span.SetStatus(codes.Error, http.StatusText(status))
		}
	}
}

// recoverer 兜底 panic，返回 S3 风格的 500 错误。
func (s *Server) recoverer() gin.HandlerFunc {
	return func(c *gin.Context) {
		defer func() {
			if rec := recover(); rec != nil {
				s.logger.Error("[gos3: panic-recovered]", "path", c.Request.URL.Path, "panic", rec)
				api.WriteError(c.Writer, c.Request, api.ErrInternalError)
				// 中断剩余处理器，避免 panic 后续链路继续写响应体。
				c.Abort()
			}
		}()
		c.Next()
	}
}

// requestID 生成请求 ID，写入 x-amz-request-id 响应头与请求上下文。
func (s *Server) requestID() gin.HandlerFunc {
	return func(c *gin.Context) {
		id := newRequestID()
		c.Header("x-amz-request-id", id)
		c.Request = c.Request.WithContext(api.WithRequestID(c.Request.Context(), id))
		c.Next()
	}
}

// accessLog 记录访问日志。健康检查（心跳）请求降级为 Debug，避免周期刷屏。
func (s *Server) accessLog() gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		c.Next()
		ctx := c.Request.Context()
		log := s.logger.InfoContext
		if isHealthPath(c.Request.URL.Path) {
			log = s.logger.DebugContext
		}
		log(ctx, "[gos3: request]",
			"method", c.Request.Method,
			"path", c.Request.URL.Path,
			"status", c.Writer.Status(),
			"duration", time.Since(start).String(),
			"request-id", api.GetRequestID(ctx),
		)
	}
}

// auth 校验 S3 签名并按 IAM 策略鉴权。公开路径（健康检查/UI/管理接口）跳过。
//
// 需要的 IAM 权限直接取自路由表命中的那一行（见 routes.go），
// 与最终执行的操作同源，不会出现「鉴权放行 A、实际执行 B」的错位。
func (s *Server) auth(skew time.Duration) gin.HandlerFunc {
	return func(c *gin.Context) {
		r := c.Request
		if isPublicPath(r.URL.Path) {
			c.Next()
			return
		}
		res, err := s.authenticate(r, skew)
		if err != nil {
			s.writeAuthError(c.Writer, r, err)
			c.Abort()
			return
		}
		if o, t, ok := resolve(c); ok {
			action, resource := o.action, iamResource(o.scope, t)
			if !s.iam.IsAllowed(res.Credentials.AccessKey, action, resource) {
				s.logger.Warn("[gos3: access-denied]", "path", r.URL.Path, "access-key", res.Credentials.AccessKey, "action", action)
				api.WriteError(c.Writer, r, api.ErrAccessDenied)
				c.Abort()
				return
			}
		}
		// 没有匹配到操作时不做鉴权：该请求最终只会得到 405，不产生副作用。
		if res.Streaming {
			r.Body = sign.NewChunkedReader(r.Body, res.SigningKey, res.Scope, res.AmzDate, res.Signature)
			r.ContentLength = -1
		}
		c.Next()
	}
}

func (s *Server) authenticate(r *http.Request, skew time.Duration) (sign.Result, error) {
	if r.Header.Get("Authorization") != "" {
		return sign.VerifyHeader(r, s.iam, time.Now(), skew)
	}
	if r.URL.Query().Get("X-Amz-Algorithm") != "" {
		return sign.VerifyQuery(r, s.iam, time.Now(), 7*24*time.Hour)
	}
	return sign.Result{}, sign.ErrMissingAuth
}

func (s *Server) writeAuthError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, sign.ErrSignature):
		api.WriteError(w, r, api.ErrSignatureDoesNotMatch)
	case errors.Is(err, sign.ErrRequestExpired):
		api.WriteError(w, r, api.ErrRequestTimeTooSkewed)
	case errors.Is(err, sign.ErrAccessDenied):
		api.WriteError(w, r, api.ErrInvalidAccessKeyID)
	case errors.Is(err, sign.ErrMissingAuth), errors.Is(err, sign.ErrInvalidAuth):
		api.WriteError(w, r, api.ErrAccessDenied)
	case errors.Is(err, sign.ErrUnsupportedPayload):
		api.WriteError(w, r, api.ErrNotImplemented)
	default:
		s.logger.Warn("[gos3: auth-failed]", "path", r.URL.Path, "error", err.Error())
		api.WriteError(w, r, api.ErrAccessDenied)
	}
}

func newRequestID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return hex.EncodeToString([]byte(time.Now().Format(time.RFC3339Nano)))
	}
	return hex.EncodeToString(b[:])
}
