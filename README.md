# gos3

一个用 Go 编写的**最小化、S3 兼容对象存储服务**，定位相当于"迷你版 MinIO"，用于学习 Go 语言与对象存储系统设计。

- 模块名：`github.com/kxj/gos3`
- Go 版本：`1.26`
- 入口：`main.go` → `internal/cli.Main`

## 特性

- **S3 API 兼容**：桶、对象、分片上传、对象版本化、批量删除、生命周期过期、预签名 URL
- **默认开启版本控制**：新建 bucket 默认 `Enabled`，覆盖写不会丢旧版本（可用 `-versioning-default` 调整）
- **SigV4 签名**：请求签名校验 + streaming chunk 解码 + 预签名 GET
- **多种存储后端**：
  - 单目录文件系统（`store.FS`）
  - Reed-Solomon 纠删码（`store.Erasure`，容忍盘 / 节点丢失）
- **元数据检索（Catalog）**：对标 MinIO AIStor 的 Metadata Search，为对象元数据建立主键 + 二级索引，支持按 contentType / 大小 / 修改时间 / tag / user-meta 检索；WAL + 快照持久化，可全量重建；管理端提供 `search` / `stats` / `status` / `reindex` API
- **分布式集群**：节点间 gRPC 通信，对等发现，全局磁盘装配
- **IAM 鉴权**：用户 / 策略管理、跨节点复制、内置 Web 控制台
- **可观测性**：OpenTelemetry 链路追踪（HTTP / gRPC / 存储三层 span），日志携带 `trace_id` / `span_id`
- **后台任务**：生命周期扫描、过期分片上传清理、盘健康探测 + 最小自愈

## 快速开始

### 构建

```bash
make build            # 生成静态二进制 gos3
make test             # 运行全部测试
make vet              # 静态检查
```

或直接使用 Go 构建：

```bash
CGO_ENABLED=0 go build -o gos3 .
```

### 单机运行

```bash
# 单盘文件系统后端
./gos3 server /tmp/gos3-data

# 多盘纠删码后端（4 盘，自动推导 data/parity 布局）
./gos3 server /tmp/d1 /tmp/d2 /tmp/d3 /tmp/d4
```

默认账号：`minioadmin / minioadmin`（可用环境变量 `GOS3_ROOT_USER` / `GOS3_ROOT_PASSWORD` 覆盖）。

用 `mc` 访问：

```bash
mc alias set local http://127.0.0.1:9000 minioadmin minioadmin
mc mb local/demo
mc cp ./file.txt local/demo/file.txt
mc ls local/demo
```

### 分布式运行

至少需要两个节点，每个节点声明自己的 gRPC 地址和对端：

```bash
# 节点 1
./gos3 server -address :9000 -advertise node1:9001 -peers node2:9001 /data/d1 /data/d2

# 节点 2
./gos3 server -address :9000 -advertise node2:9001 -peers node1:9001 /data/d1 /data/d2
```

纠删码布局跨所有节点的磁盘计算，单个节点整机宕机后，存活节点可用校验片重建对象。

### Docker

```bash
docker compose up -d --wait gos3    # 单节点 4 盘纠删码
```

### Docker（4 节点分布式集群）

`docker-compose-cluster.yml`：4 个节点 × 每节点 1 块盘 = 全局 4 盘，纠删码自动推导为 **RS 2+2**（2 数据 + 2 校验）。

```bash
docker compose -f docker-compose-cluster.yml up -d --wait

# 任选节点接入（宿主机端口 19000/19002/19004/19006 对应 node1~node4）
mc alias set g http://127.0.0.1:19000 minioadmin minioadmin
mc mb g/demo && mc cp ./file.txt g/demo/

# 宿主机直接看某个节点的分片文件（数据目录是 bind mount）
ls -R ./.node1-data/d1/.data

docker compose -f docker-compose-cluster.yml down        # 停容器，保留数据目录
rm -rf ./.node*-data                                   # 连数据一起清掉
```

| 节点 | S3 端口 | gRPC 端口 | 数据目录（bind mount 到 `/data`） |
| --- | --- | --- | --- |
| node1 | 19000 | 19001 | `./.node1-data` |
| node2 | 19002 | 19003 | `./.node2-data` |
| node3 | 19004 | 19005 | `./.node3-data` |
| node4 | 19006 | 19007 | `./.node4-data` |

> 数据目录用 bind mount 而不是 Docker named volume，宿主机可直接查看分片文件；
> 需要换位置时用 `GOS3_NODE1_DIR` 等环境变量覆盖。

容错语义（`read quorum = 2`，`write quorum = 3`）：

| 存活节点 | 在线盘 | 可读 | 可写 |
| --- | --- | --- | --- |
| 4 | 4 | ✅ | ✅ |
| 3（挂 1 节点） | 3 | ✅ | ✅ |
| 2（挂 2 节点） | 2 | ✅ | ❌ |
| 1（挂 3 节点） | 1 | ❌ | ❌ |

> 端口可用 `GOS3_NODE1_PORT` 等环境变量覆盖；多套集群同时跑请加 `-p <project-name>`。

## 命令行

```
gos3 server [flags] <data-dir> [data-dir...]
gos3 version
gos3 help
```

| Flag | 默认值 | 说明 |
| --- | --- | --- |
| `-address` | `:9000` | HTTP 监听地址 |
| `-region` | `us-east-1` | 区域名 |
| `-root-user` | `minioadmin` | root 访问密钥（`GOS3_ROOT_USER`） |
| `-root-password` | `minioadmin` | root 密钥（`GOS3_ROOT_PASSWORD`） |
| `-data-shards` | `0`（自动） | 纠删码数据分片数 |
| `-parity-shards` | `0`（自动） | 纠删码校验分片数 |
| `-grpc-address` | `:9001` | 节点间 gRPC 监听地址 |
| `-advertise` | — | 其他节点访问本节点的 gRPC 地址 |
| `-peers` | — | 逗号分隔的对端 gRPC 地址（分布式模式） |
| `-scan-interval` | `1m` | 生命周期扫描间隔 |
| `-versioning-default` | `Enabled` | 新建 bucket 的默认版本控制状态（`Enabled`/`Suspended`/`Disabled`） |
| `-catalog` | `false` | 启用元数据索引 |
| `-catalog-dir` | `<data-dir>/.catalog` | 索引目录 |
| `-catalog-meta-whitelist` | — | 逗号分隔的 user-meta key（小写、不含 `x-amz-meta-` 前缀） |
| `-catalog-tag-whitelist` | — | 逗号分隔的 tag key |
| `-catalog-engine` | `lsm` | 存储引擎：`lsm`（跳表 memtable + 多层 SSTable + compaction + 布隆过滤器）/ `btree`（页式 B+ 树） |
| `-catalog-snap-docs` | `1000000` | 快照触发阈值（自上次快照以来的 WAL 记录数） |
| `-catalog-no-bloom` | `false` | 关闭 SSTable 布隆过滤器（**仅用于消融实验**：在同套 LSM 内部量化布隆的净收益） |

端口约定：S3 服务 `9000`，节点间 gRPC `9001`。

## S3 API 支持

**桶级（`/{bucket}`）**

| 操作 | 方法 / 参数 |
| --- | --- |
| ListBuckets | `GET /` |
| CreateBucket | `PUT /{bucket}` |
| HeadBucket | `HEAD /{bucket}` |
| DeleteBucket | `DELETE /{bucket}` |
| ListObjects | `GET /{bucket}` |
| ListObjectVersions | `GET /{bucket}?versions` |
| DeleteObjects | `POST /{bucket}?delete` |
| GetBucketVersioning | `GET /{bucket}?versioning` |
| SetBucketVersioning | `PUT /{bucket}?versioning` |
| GetBucketLifecycle | `GET /{bucket}?lifecycle` |
| SetBucketLifecycle | `PUT /{bucket}?lifecycle` |
| DeleteBucketLifecycle | `DELETE /{bucket}?lifecycle` |

**对象级（`/{bucket}/{object}`）**

| 操作 | 方法 / 参数 |
| --- | --- |
| PutObject | `PUT` |
| GetObject | `GET` |
| HeadObject | `HEAD` |
| DeleteObject | `DELETE` |
| CreateMultipartUpload | `POST ?uploads` |
| UploadPart | `PUT ?uploadId=&partNumber=` |
| CompleteMultipartUpload | `POST ?uploadId=` |
| AbortMultipartUpload | `DELETE ?uploadId=` |
| ListParts | `GET ?uploadId=` |
| ListMultipartUploads | `GET /{bucket}?uploads` |

**健康检查**

| 路径 | 说明 |
| --- | --- |
| `/healthz` | 存活探针 |
| `/minio/health/ready` | 就绪探针 |
| `/minio/health/cluster` | 集群健康详情 |

### 版本控制（默认开启）

新建 bucket 的版本控制状态默认是 `Enabled`，即**默认开启版本控制**：

- 覆盖写同一个 key 会生成新版本，旧版本仍可按 `versionId` 读回，不会因误覆盖丢数据；
- `PUT`/`GET` 响应带 `x-amz-version-id`，`GET /{bucket}?versions` 列出全部历史版本；
- 删除对象生成删除标记（delete marker），最新版本不可见但历史版本仍保留，需按版本号永久删除。

用 `-versioning-default` 调整新建 bucket 的默认状态：

```bash
# 恢复旧行为：新建 bucket 不带版本控制
./gos3 server -versioning-default Disabled /tmp/gos3-data

# 挂起态：对象用 "null" 版本号并覆盖写，不产生新版本
./gos3 server -versioning-default Suspended /tmp/gos3-data
```

单个 bucket 也可以随时改：`PUT /{bucket}?versioning` 传 `Status` 为 `Enabled` / `Suspended`。

端到端校验（对运行中的服务跑一遍 SigV4 签名请求，覆盖建桶、版本状态、覆盖写、
旧版本回读、删除标记）：

```bash
node scripts/verify-versioning-default.mjs   # 默认端口 127.0.0.1:19099，按需改脚本里的 HOST
```

## 管理接口与控制台

内置 Web 控制台：`http://127.0.0.1:9000/ui`（登录后可视化创建用户、绑定策略、管理桶，预签名 URL 一键生成）。

管理 API 位于 `/gos3/admin/*`（HTTP Basic 鉴权，用户 / 策略管理仅限 root）：

```
GET  /gos3/admin/whoami                 当前身份
GET|PUT|DELETE /gos3/admin/users        用户管理
GET|PUT|DELETE /gos3/admin/policies     策略管理
PUT  /gos3/admin/attach                 绑定策略
PUT  /gos3/admin/detach                 解绑策略
GET  /gos3/admin/presign                预签名下载 URL
GET  /gos3/admin/catalog/search         元数据检索（仅 root）
GET  /gos3/admin/catalog/stats          元数据聚合（仅 root）
GET  /gos3/admin/catalog/status         索引状态（仅 root）
POST /gos3/admin/catalog/reindex        全量重建索引（仅 root）
     /gos3/admin/buckets...             桶 / 对象管理（按策略授权）
```

对象级管理接口支持版本化语义（与 S3 的 `versionId` 一致）：

| 接口 | 参数 | 说明 |
| --- | --- | --- |
| `GET /gos3/admin/buckets/{bucket}/objects` | `versions=true` | 列出全部历史版本（含删除标记），需 `s3:ListBucketVersions` |
| `GET /gos3/admin/buckets/{bucket}/objects/{object}` | `versionId=` | 下载指定版本，不带则取最新版本 |
| `DELETE /gos3/admin/buckets/{bucket}/objects/{object}` | `versionId=` | 只删指定版本，不带则删当前对象（版本化桶产生删除标记） |
| `GET /gos3/admin/presign` | `versionId=` | 签发指向指定版本的预签名 URL |
| `GET\|PUT\|DELETE /gos3/admin/buckets/{bucket}/objects/{object}` | `tagging=true`、`versionId=` | 对象标签子资源，需 `s3:Get/Put/DeleteObjectTagging` |

控制台的 Buckets 页勾选「历史版本」即可查看同一 key 的全部版本、逐版本下载 / 分享 / 删除。

**对象标签**：对象列表的 `Tags` 列直接显示标签徽标（悬停看完整 `key=value`）；
点行内 `Tags` 按钮打开编辑弹窗，按 `key=value` 逐行填写即可增删改。
标签**按版本独立存储**（与 S3 一致），所以在「Versions」面板里选历史版本编辑时，
只会改到那个版本，不影响最新版本。保存是**整体覆盖**语义 —— 弹窗里删掉的标签会一并清空，
点 `Clear all` 可一次清空全部标签。

## 可观测性

通过 `GOS3_OTEL_EXPORTER` 选择导出器：

- `stdout`（默认）：trace 输出到标准输出
- `otlp`：导出到 OTLP gRPC 收集器（如 Jaeger / Tempo）

`docker-compose-influxdb.yaml` 提供了 InfluxDB 作为指标后端参考。

`-metrics-influx-org` / `-metrics-influx-bucket` / `-metrics-influx-token` 可显式指定上报目标
（从 WSL 启动 Windows 二进制时环境变量不会自动透传，实验脚本一律用 flag）。

### 存储引擎对照实验（LSM vs B+ 树）

比较的是**完整存储引擎**，不是内存表：

| | LSM 后端 | B+ 树后端 |
|---|---|---|
| 内存结构 | 跳表 memtable | 页缓存（LRU） |
| 磁盘结构 | 多层 SSTable | 页链（4KB 定长页） |
| 合并策略 | compaction（size-tiered） | 页分裂 |
| 加速结构 | 块索引 + 布隆过滤器 | 页目录 + 页内二分 |
| 删除语义 | 墓碑 | 物理删除 |
| 持久化 | WAL + 快照 + MANIFEST | WAL + 快照 + MANIFEST |

两套后端共用同一份 WAL 格式、同一套查询规划与 SQL 子集，
因此差异可归因到「存储引擎结构」这一个变量上。

```bash
# ① 论文主证据：进程内微基准（纳秒分辨率，可做显著性检验）
make bench-unit GO=/mnt/d/.jdks/go1.27.1/bin/go.exe

# ② 冒烟（1 分钟，验证链路）：每引擎 1 轮
ROUNDS=2 COUNT=500 CONCURRENCY=4 DURATION=5s SNAP_DOCS=200 ./scripts/run-bench.sh

# ③ 正式数据：docker ABBA 多轮（首次需 build，之后 SKIP_BUILD=1 复用）
docker compose -f docker-compose-bench.yaml --profile lsm --profile btree build
ROUNDS=4 BENCH_COUNT=5000 BENCH_CONCURRENCY=8 BENCH_DURATION=10s \
  ./scripts/run-bench-docker.sh

# ④ 只重算统计 / 自检
node scripts/bench-stats.mjs --run-id <run-id> --out report.md
node scripts/bench-stats.mjs --selftest
```

切换存储引擎：`-catalog-engine lsm|btree`；让快照轮转在实验中触发：`-catalog-snap-docs 20000`；
多轮打标：`-metrics-round <run-id>-r<i>`（或环境变量 `GOS3_ROUND`，flag 优先）。

**行为等价性是实验前提**：`internal/catalog/engine_equivalence_test.go`
逐条比对两套引擎的索引状态、恢复结果与查询结果 ——
只有等价，性能差异才谈得上归因。

完整的「实验设计 + 结构说明 + 局限性」见
[docs/catalog-engine-comparison.md](docs/catalog-engine-comparison.md)。

## 元数据索引（Catalog）

可选开启（`-catalog`），对标 MinIO AIStor 的 **Catalog / Metadata Search**：以 sidecar 元数据为唯一真相，旁挂建立索引，按对象属性检索，替代逐目录遍历。

启动示例（user-meta 白名单决定哪些自定义元数据进二级索引）：

```bash
./gos3 server -catalog -catalog-meta-whitelist owner,project /tmp/gos3-data
```

**已实现**

- 主键 + 二级索引：`contentType`、修改时间、大小分档、`tag`（S3 Object Tagging per-version）、`user-meta`（白名单 key）
  - `user-meta` 必须通过 `-catalog-meta-whitelist` 显式开启，否则只索引系统字段
  - Tagging API 支持 GET/PUT/DELETE，并在 sidecar 中随对象版本持久化
- WAL + 快照 + MANIFEST 持久化，崩溃（kill -9）后恢复已 fsync 的记录，支持全量重建
- 写路径异步投递（write-behind），队列满自动降级计数；后台定时 fsync 兜底低写入速率
- 查询 API：`search`（过滤 + 分页）、`stats`（聚合）、`status`、`reindex`、`sql`（受限 SQL 子集）
- 控制台 root 用户可打开 Metadata Catalog 筛选页；多节点节点本地索引默认每 5 分钟从共享 sidecar 全量 reconcile

**查询示例**

```bash
BASE=http://127.0.0.1:9000/gos3/admin/catalog
AUTH=minioadmin:minioadmin

# 按 bucket / 前缀 / 类型 / 大小检索；默认只返回最新版本、不含删除标记
curl -u "$AUTH" "$BASE/search?bucket=photos&prefix=2026/&contentType=image/jpeg&minSize=1048576&limit=50"

# user-meta / tag 等值过滤
curl -u "$AUTH" "$BASE/search?bucket=photos&meta.owner=alice&tag.env=prod"

# 按 contentType 聚合
curl -u "$AUTH" "$BASE/stats?bucket=photos&groupBy=contentType"

# 索引状态 / 从 sidecar 全量重建
curl -u "$AUTH" "$BASE/status"
curl -u "$AUTH" -X POST "$BASE/reindex"
```

分页：把响应中的 `nextToken` 原样作为 `token` 参数传回。索引重建会改变 `gen`，旧 token 返回 `409`，需要重新发起查询。搜索响应头 `X-Gos3-Catalog-Scan` 表示扫描方式：`index`（命中二级索引）、`bucket`（bucket 内主键扫描）或 `full`（全量扫描）。`versions=true` 可包含历史版本，`deleteMarkers=true` 可包含删除标记。

SQL 示例：

```bash
curl -u "$AUTH" -H 'Content-Type: application/json' -d '{"query":"SELECT key,size FROM S3Object WHERE bucket = '\''photos'\'' AND key LIKE '\''2026/%'\'' LIMIT 100"}' "$BASE/sql"
```

SQL 仅是元数据 DSL，允许 SELECT projection/count、AND 比较、前缀 LIKE、IN；非通用 SQL 引擎。控制台筛选页仅 root 可见。多节点仍保留节点本地索引，靠定期 sidecar 全量重建最终对账，尚无实时事件复制。

## 项目结构

```
main.go                 入口
internal/
  cli/                  子命令解析、启动流程、后台循环
  config/               运行时配置与默认值
  auth/                 凭证存储
  sign/                 SigV4 校验、streaming chunk、预签名
  server/               路由与中间件链
  api/                  S3 处理器、Admin API、内置 UI
  store/                Store 接口 + FS / Erasure 实现
  erasure/              Reed-Solomon 编解码
  disk/                 Disk 抽象（Local / Remote，gRPC）
  cluster/              gRPC 磁盘服务、对等发现、磁盘装配
  lock/                 命名空间锁（单机 / 分布式）
  iam/                  用户、策略、鉴权、快照
  iamsync/              节点间 IAM 复制
  lifecycle/            生命周期模型与过期判定
  catalog/              元数据索引引擎（WAL + 快照 + 索引）
  heal/                 最小自愈队列
  health/               盘健康探测 + 集群健康视图
  telemetry/            OpenTelemetry 初始化
  format/               磁盘格式（format.json）
  version/              版本信息
docs/                   架构设计文档
scripts/                E2E 验证脚本
```

## 文档

| 文档 | 内容 |
| --- | --- |
| [docs/architecture-summary.md](docs/architecture-summary.md) | 架构总结与包职责 |
| [docs/runtime-architecture.md](docs/runtime-architecture.md) | 运行时架构 |
| [docs/cluster-architecture.md](docs/cluster-architecture.md) | 集群架构 |
| [docs/routing-architecture.md](docs/routing-architecture.md) | HTTP 接入层：声明式路由表（路由 / 鉴权 / 处理器同源） |
| [docs/cluster-communication.md](docs/cluster-communication.md) | 集群通信 |
| [docs/metadata-catalog.md](docs/metadata-catalog.md) | 元数据目录设计 |
| [docs/catalog-architecture.md](docs/catalog-architecture.md) | 元数据存储引擎架构 |
| [docs/catalog-storage-engine.md](docs/catalog-storage-engine.md) | 引擎层深挖 |
| [docs/file-metadata-reference.md](docs/file-metadata-reference.md) | 文件元数据参考 |
| [docs/catalog-engine-comparison.md](docs/catalog-engine-comparison.md) | 存储引擎对照：LSM vs B+ 树（结构说明 + 等价性验证 + 局限性） |
| [docs/internal-package-guide.md](docs/internal-package-guide.md) | internal 包职责说明（逐文件说明非测试源文件的作用） |

## 测试与验证

```bash
make test            # 单元测试
make verify-docker   # 单机端到端验证（Docker）
make verify-dist     # 分布式端到端验证（2 节点，含节点宕机重建）
```

验证套件用 `mc` + `curl` 覆盖 SigV4 签名、CRUD、分片上传、预签名、纠删恢复、版本化、IAM、生命周期等 30+ 项。

## 已知限制

- 纠删码为**整对象、内存内**编解码，超大对象受内存限制，gRPC 分片消息上限 128 MiB
- 纠删码布局（盘数、数据 / 校验片）启动时固定，未持久化到 `format.json`
- 单个纠删码分片不得超过 128 MiB，即对象大小 ≤ `128 MiB × dataShards`（RS 2+2 下约 256 MiB）；超出会被 gRPC 消息上限拒绝
- IAM 为最终一致复制（全量快照 + 修订号，最后写入者胜）
- 生命周期仅支持 `Expiration`（Days / Date）
- 分片上传暂存仅落在第一个全局盘
- `ListObjectVersions` 不支持 `version-id-marker`
- 仅支持 path-style 寻址，无 virtual-host 风格
- Catalog 索引仍为节点本地内存态，使用定时全量 reconcile（默认 5 分钟）而非实时事件复制；reconcile 有可见性延迟且重建会使旧分页 token 失效
- Catalog 未实现 `CatalogMaxDocs` / 换用磁盘 KV，文档数达到千万级时内存会吃紧

更多细节见 [docs/architecture-summary.md](docs/architecture-summary.md) 的"已知限制"一节。
