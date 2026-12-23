package config

import (
	"os"
	"time"
)

const (
	DefaultAddress = ":9000"
	DefaultRegion  = "us-east-1"

	DefaultOwnerID = "02d6176db174dc93cb1b899f7c6078f08654445fe8cf1b6ce98d8855f66bdbf4"
)

type Config struct {
	Address           string
	DataDir           string
	DataDirs          []string
	DataShards        int
	ParityShards      int
	GRPCAddress       string
	Advertise         string
	Peers             []string
	Region            string
	RootUser          string
	RootPass          string
	OwnerID           string
	IAMDir            string
	ScanInterval      time.Duration
	MaxSkew           time.Duration
	ReadHeaderTimeout time.Duration
	ShutdownTimeout   time.Duration

	// VersioningDefault 是新建 bucket 的默认版本控制状态（默认 Enabled，即默认开启版本控制）。
	// 取值与 store.Versioning* 一致：Enabled / Suspended / ""（关闭）。
	VersioningDefault string

	// Catalog 启用元数据索引（默认 false，显式开启）
	Catalog bool
	// CatalogDir 索引目录（默认 <主数据目录>/.catalog）
	CatalogDir string
	// CatalogEngine 存储引擎实现（引擎级对照实验的自变量）：
	// "" / "lsm"（默认，LSM：跳表 memtable + 多层 SSTable + compaction + 布隆过滤器）
	// 或 "btree"（B+ 树：页式磁盘树 + 页缓存 + checkpoint）。
	CatalogEngine string
	// CatalogPGDSN 是 PostgreSQL 后端连接串（-catalog-engine=pg 时必填）
	CatalogPGDSN string
	// CatalogMetaWhitelist 允许建二级索引的 user-meta key（小写、不含 x-amz-meta- 前缀）
	CatalogMetaWhitelist []string
	// CatalogTagWhitelist 允许建二级索引的 tag key
	CatalogTagWhitelist []string
	CatalogReconcile    time.Duration
	// CatalogSnapDocs 是快照触发阈值（自上次快照以来的 WAL 记录数）。
	CatalogSnapDocs int
	// CatalogNoBloom 关闭 SSTable 的布隆过滤器（仅用于消融实验：
	// 在同一套 LSM 引擎内部测量布隆过滤器的净收益）。
	CatalogNoBloom bool

	// Metrics 上报到 InfluxDB 的配置（URL 为空 = 禁用上报）
	MetricsInfluxURL    string
	MetricsInfluxToken  string
	MetricsInfluxOrg    string
	MetricsInfluxBucket string
	// MetricsRound 是打进所有指标点的轮次标签（对照实验区分同一引擎的多轮）。
	MetricsRound string
}

func Default() Config {
	return Config{
		Address:           DefaultAddress,
		GRPCAddress:       ":9001",
		Region:            DefaultRegion,
		RootUser:          envOr("GOS3_ROOT_USER", "minioadmin"),
		RootPass:          envOr("GOS3_ROOT_PASSWORD", "minioadmin"),
		OwnerID:           DefaultOwnerID,
		ScanInterval:      time.Minute,
		MaxSkew:           15 * time.Minute,
		ReadHeaderTimeout: 10 * time.Second,
		ShutdownTimeout:   10 * time.Second,
		Catalog:           true,
		CatalogPGDSN:      envOr("GOS3_CATALOG_PG_DSN", ""),
		// 新建 bucket 默认开启版本控制：对象被覆盖后旧版本仍可回溯，
		// 避免「误覆盖即丢数据」。需要旧行为时用 -versioning-default 显式关闭。
		VersioningDefault: "Enabled",

		MetricsInfluxOrg:    envOr("GOS3_INFLUX_ORG", "spring-watch"),
		MetricsInfluxBucket: envOr("GOS3_INFLUX_BUCKET", "metrics"),
		MetricsInfluxToken:  envOr("GOS3_INFLUX_TOKEN", "sw-token-2024"),
	}
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
