package catalog

import (
	"time"

	"github.com/kxj/gos3/internal/metrics"
)

// observeBackend 记录存储后端服务端执行时间（catalog_backend 指标）。
// PostgreSQL 后端在 SQL 内用 clock_timestamp() 测服务端耗时；
// LSM 后端在 kvStore 方法里直接计时。两者都不含压测端/客户端网络等待。
func observeBackend(op, ks string, d time.Duration) {
	metrics.Observe("catalog_backend", map[string]string{"op": op, "ks": ks}, d)
}

// addBackendCount 给同一 backend series 附带计数（如 flush/commit 分摊的写入数）。
func addBackendCount(op, ks, field string, n uint64) {
	if n == 0 {
		return
	}
	metrics.Add("catalog_backend", map[string]string{"op": op, "ks": ks}, field, n)
}
