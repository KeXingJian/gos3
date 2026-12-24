package server

import (
	"log/slog"
	"net/http"
	"strings"

	"github.com/kxj/gos3/internal/api"
	"github.com/kxj/gos3/internal/config"
	"github.com/kxj/gos3/internal/iam"
	"github.com/kxj/gos3/internal/store"
)

type Server struct {
	api     *api.Handler
	iam     *iam.Store
	logger  *slog.Logger
	handler http.Handler
}

func New(cfg config.Config, st store.Store, iamStore *iam.Store, logger *slog.Logger, healthReporter api.HealthReporter) *Server {
	h := &api.Handler{
		Store:         st,
		IAM:           iamStore,
		ClusterHealth: healthReporter,
		Region:        cfg.Region,
		OwnerID:       cfg.OwnerID,
		RootUser:      cfg.RootUser,
		RootPass:      cfg.RootPass,
		Logger:        logger,
	}
	// -catalog 启用时，cli 传入的 store 已被 catalog.Indexed 包装；
	// 管理端据此拿到只读查询能力。未启用时 Catalog 保持 nil。
	if c, ok := st.(api.CatalogService); ok {
		h.Catalog = c
	}
	s := &Server{
		api:    h,
		iam:    iamStore,
		logger: logger,
	}
	s.handler = s.newRouter(cfg.MaxSkew)
	return s
}

func (s *Server) Handler() http.Handler {
	return s.handler
}

// SetIAMReplicator 注入 IAM 复制器（单机模式不注入，保持 nil）。
// 管理端写操作在本地落盘后，会通过它把变更推送到集群其他节点。
func (s *Server) SetIAMReplicator(r api.IAMReplicator) {
	s.api.IAMReplicator = r
}

func isPublicPath(path string) bool {
	if isHealthPath(path) {
		return true
	}
	if strings.HasPrefix(path, "/gos3/admin/") {
		return true
	}
	return path == "/ui" || path == "/ui/"
}

// isHealthPath 判断是否为存活/就绪/集群健康检查路径。
func isHealthPath(path string) bool {
	return path == "/healthz" || strings.HasPrefix(path, "/minio/health/")
}
