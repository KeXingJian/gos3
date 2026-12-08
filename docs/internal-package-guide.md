# gos3 · internal 包职责说明

> 本文逐一说明 `internal/` 下每个**非测试**源文件的作用。
> 范围：`internal/` 下所有 `.go`（排除 `_test.go`）、`.proto` 文件；不含 `api/ui/index.html`（内置静态管理页）与各 `*.pb.go`（protoc 自动生成，单独说明）。

## 0. 总览

`internal/` 是 gos3 的全部实现（Go 的 `internal` 规则保证它不被外部模块导入）。

```mermaid
flowchart TD
    CLI["cmd / internal/cli<br/>启动装配"] --> SRV["internal/server<br/>HTTP 路由"]
    SRV --> API["internal/api<br/>S3 + 管理端处理器"]
    API --> SIGN["internal/sign<br/>SigV4 验签"]
    API --> IAM["internal/iam<br/>用户与策略"]
    API --> ST["internal/store<br/>存储抽象"]
    API --> CAT["internal/catalog<br/>元数据索引"]

    ST --> ER["internal/store/erasure.go<br/>纠删码后端"]
    ST --> FS["internal/store/fs.go<br/>单盘后端"]
    ER --> DISK["internal/disk<br/>Disk 抽象"]
    ER --> HEAL["internal/heal<br/>分片重建队列"]
    ER --> CL["internal/store/changelog.go<br/>变更日志"]

    DISK --> LOCAL["internal/disk/local.go"]
    DISK --> REMOTE["internal/disk/remote.go<br/>gRPC 转发"]
    REMOTE --> PSRV["internal/disk/server.go"]

    CLI --> CLU["internal/cluster<br/>组网"]
    CLU --> PEER["internal/peer<br/>节点控制面"]
    CLU --> LOCK["internal/lock<br/>命名空间锁"]
    CLI --> HEAL2["internal/health<br/>盘健康探测"]
    CLI --> FMT["internal/format<br/>布局固化"]
    CLI --> MET["internal/metrics"]
    CLI --> TEL["internal/telemetry"]
    CLI --> LIFE["internal/lifecycle"]
```

### 分层速查

| 层 | 包 | 一句话 |
|---|---|---|
| 接入层 | `cli` `server` `api` `sign` | 启动装配、HTTP 路由、S3 协议、签名校验 |
| 元数据/权限 | `iam` `iamsync` `catalog` `lifecycle` | 用户策略、跨节点复制、元数据索引、过期规则 |
| 存储层 | `store` `disk` `erasure` `format` | 抽象、落盘、纠删码、布局固化 |
| 集群层 | `cluster` `peer` `lock` `health` `heal` | 组网、节点控制面、分布式锁、健康与自愈 |
| 支撑层 | `config` `metrics` `telemetry` `version` `auth` | 配置、指标、链路追踪、版本号、凭据类型 |

---

## 1. cli —— 启动装配

### `internal/cli/cli.go`（661 行）

整个进程的**唯一装配点**：解析配置 → 选存储后端 → 可选套 Catalog → 建 IAM → 建 HTTP 服务 → 拉起后台任务 → 优雅关闭。

关键函数：

| 符号 | 作用 |
|---|---|
| `runServer` | 主流程；按 `cfg.Peers` 是否为空分流「单机模式 / 分布式模式」 |
| `buildStore` | 选择存储后端并组装健康探测 + 修复队列，返回 `storeStack` |
| `storeStack` | 汇总 `store`/`erasure`/`monitor`/`healer`/`health`/`cluster` 六个组件 |
| `layout` | 由磁盘总数与用户指定的分片数推导 `dataShards`/`parityShards` |
| `cleanupLoop` | 每 6 小时清理超过 24h 未完成的分片上传 |
| `lifecycleLoop` | 按 `ScanInterval` 周期执行对象生命周期规则 |

**后台任务清单**（`cli.go:311-328`）：

- `iamSyncer.Run` —— IAM 状态周期对账（仅分布式）
- `cleanupLoop` / `lifecycleLoop` —— 过期上传清理、生命周期规则
- `monitor.Run` —— 盘健康探测（15s 周期）
- `healer.Run` —— 最小自愈队列消费（2s 周期）

**存储后端选择逻辑**（`buildStore`）：

```mermaid
flowchart TD
    A["buildStore"] --> B{"len Peers == 0?"}
    B -- 是 --> C{"len DataDirs == 1?"}
    C -- 是 --> D["store.FS<br/>单盘文件系统"]
    C -- 否 --> E["store.Erasure<br/>本地多盘纠删码"]
    B -- 否 --> F["cluster.Build<br/>组网 → 全局磁盘列表"]
    F --> G["store.Erasure<br/>分布式纠删码"]
```

---

## 2. server / api —— HTTP 接入

### `internal/server/server.go`（67 行）

HTTP 服务的骨架：持有 `config`、存储后端、IAM 存储、健康视图；提供 `Handler()` 返回对外的 `http.Handler`。

### `internal/server/routes.go`（226 行）

**声明式路由表**（详见 [routing-architecture.md](routing-architecture.md)）。
3 张操作表 —— `rootOps`（`/`）、`bucketOps`（`/{bucket}`）、`objectOps`（`/{bucket}/{key}`），
每行声明「HTTP 方法 + 必需的查询参数 + IAM 权限 + 落到的 S3 接口」：

```go
bucketOp(http.MethodGet, "s3:GetLifecycleConfiguration", (*api.Handler).GetBucketLifecycle, "lifecycle"),
bucketOp(http.MethodGet, "s3:ListBucket", (*api.Handler).ListObjects),
```

匹配规则：同一路径下按表内顺序，取第一行「方法相同且查询参数齐全」的；
因此更具体的子资源写在前面。鉴权中间件与最终分发都调用同一个 `resolve()`，
保证「放行的权限」与「执行的操作」永远来自同一行。

### `internal/server/router.go`（180 行）

基于 **gin** 的路由装配。`newRouter` 装配 gin 引擎与中间件链，`registerRoutes` 注册全部路由：

| 路由 | 说明 |
|---|---|
| `GET /` | `ListBuckets` |
| `ANY /healthz`、`ANY /minio/health/*` | 健康检查（公开） |
| `ANY /ui`、`ANY /ui/` | 内置管理页（公开） |
| `ANY /gos3/admin/*` | 管理接口（公开，内部走 Basic 鉴权） |
| `/:bucket` | bucket 级操作（`?location` `?versioning` `?lifecycle` `?versions` `?uploads` `?delete` 等子资源） |
| `/:bucket/*object` | object 级操作（`?tagging` `?uploadId` `?partNumber` `?uploads` 等子资源） |

S3 路径按路由表自动编译：表里出现过的「方法 + 路径」注册真实路由，
其余标准方法注册为 405。

两处 gin 的行为需要显式关闭/绕开：

- `RedirectTrailingSlash=false`：S3 中 `/bucket` 与 `/bucket/` 等价，gin 默认的 301 会破坏签名校验。
- `HandleMethodNotAllowed=false`：gin 会为每个 HTTP 方法的路由树各查一次，并把回溯记录追加到
  长度上限为 `maxSections`（路由中最多的 `/` 数）的切片里；静态路由与根级通配路由共存时
  （如 `/healthz/`）会切片越界 panic，且发生在中间件之前、无法被兜底捕获。
  改为在路由表里显式注册全部标准方法并自行返回 405。

### `internal/server/middleware.go`（153 行）

HTTP 中间件链，由 `newRouter` 依次装配（外层到内层）：

| 中间件 | 作用 |
|---|---|
| `tracing` | 注入 trace 上下文（配合 `internal/telemetry`） |
| `recoverer` | panic 恢复，避免单请求打挂整个进程 |
| `requestID` | 生成/透传请求 ID（错误响应里回给客户端，便于排障） |
| `accessLog` | 访问日志 + 耗时统计 |
| `auth` | SigV4 验签；所需权限取自路由表命中的那一行，失败走 `writeAuthError` 返回 S3 错误码 |

响应状态码直接取 gin 的 `c.Writer.Status()`，不再需要自定义的 `responseWriter` 包装类型。

### `internal/api/handler.go`

**S3 协议处理器全集**。每个方法对应一个 S3 操作，**只做业务、不判断子资源**
（子资源由路由表分发）：

- Bucket 级：`ListBuckets` `CreateBucket` `HeadBucket` `DeleteBucket` `SetBucketVersioning`
- Bucket 子资源：`GetBucketLocation` `GetBucketVersioning` `GetBucketLifecycle` `SetBucketLifecycle` `DeleteBucketLifecycle` `ListObjectVersions` `ListMultipartUploads`
- Object 级：`ListObjects` `PutObject` `GetObject` `HeadObject` `DeleteObject` `DeleteObjects` `ListObjectVersions`
- 标签：`GetObjectTagging` `PutObjectTagging` `DeleteObjectTagging`
- 分片上传：`CreateMultipartUpload` `UploadPart` `ListParts` `CompleteMultipartUpload` `AbortMultipartUpload` `ListMultipartUploads`
- 健康：`Health` `HealthReady` `HealthCluster`

文件内定义三个**依赖接口**（避免 api 包反向依赖具体实现）：

| 接口 | 实现方 | 用途 |
|---|---|---|
| `HealthReporter` | `health.Cluster` | 集群健康视图；nil 时视为恒健康 |
| `IAMReplicator` | `iamsync.Syncer` | 把 IAM 变更推给其他节点；nil = 单机 |
| `CatalogService` | `catalog.Indexed` | 元数据检索；nil = 未启用 `-catalog`，返回 503 |

### `internal/api/response.go`（219 行）

S3 XML 响应体构造：`Owner` 结构、ListBuckets/ListObjects/ListObjectVersions 等响应类型。

### `internal/api/errors.go`（77 行）

S3 错误响应映射：内部错误 → HTTP 状态码 + S3 错误码（`NoSuchKey` `NoSuchBucket` 等）；并提供请求 ID 的 context 存取。

### `internal/api/admin.go`（341 行）

管理端 `/gos3/admin/*` 分发。使用 HTTP Basic 鉴权，两级权限：

- `root` —— 全部接口
- 普通 IAM 用户 —— 只能 `whoami`，以及按其 S3 策略逐操作授权的 buckets/objects/presign
- `users`/`policies`/`attach`/`detach` —— **仅 root**，避免普通用户提权

### `internal/api/admin_objects.go`（327 行）

管理端 bucket/对象浏览与预签名 URL 生成：

- `GET /gos3/admin/buckets` —— 列 bucket
- `GET /gos3/admin/buckets/{bucket}/objects` —— 列对象（`?versions=true` 列版本，分页用 `limit`/`marker`）
- `GET|DELETE /gos3/admin/buckets/{bucket}/objects/{object}` —— 查看/删除单个对象
- `GET /gos3/admin/presign?bucket=&object=[&versionId=][&expires=秒]` —— 用当前登录身份签发临时下载链接（默认 3600s，上限 7 天）

### `internal/api/admin_catalog.go`（375 行）

管理端元数据检索：`/gos3/admin/catalog/search` `stats` `sql` `status` `reindex`。
`reindex` 是**人工触发**的 sidecar 全量重建。

### `internal/api/ui.go`（24 行）

内置简易管理页面。用 `//go:embed ui/index.html` 把静态 HTML 打进二进制，`GET /ui` 公开访问。

---

## 3. sign —— SigV4 签名

### `internal/sign/v4.go`（359 行）

AWS Signature Version 4 的**服务端验签**：`VerifyHeader`（Authorization 头）与 `VerifyQuery`（预签名 URL）。
校验内容：AccessKey 存在性、签名比对、时间偏移（`MaxSkew`）、预签名有效期（最长 7 天）。

### `internal/sign/presign.go`（54 行）

客户端侧：生成预签名 GET URL。`PresignGetURLWithQuery` 会把 `versionId` 等额外参数一并写入并参与签名。

### `internal/sign/chunked.go`（113 行）

`aws-chunked` 流式上传的签名支持：包装 reader 按 chunk 逐段计算签名，使流式上传也能通过验签。

---

## 4. iam / iamsync —— 身份与策略

### `internal/auth/credentials.go`（20 行）

最小凭据类型：`Credentials{AccessKey, SecretKey}` 与 `Store` 接口。

### `internal/iam/iam.go`（290 行）

用户与策略的**权威存储**：`Store` 负责 users/policies 的增删改查、持久化到 `users.json`/`policies.json`、维护修订号。

### `internal/iam/policy.go`（81 行）

S3 策略文档结构：`Policy` / `Statement`（Action/Resource/Condition），以及按操作匹配的授权判断。

### `internal/iam/snapshot.go`（217 行）

IAM 状态的**全量快照**与修订号。修订号单独存 `revision` 文件，不进 `users.json`，避免破坏既有格式。
快照也是节点间复制的载荷。

### `internal/iamsync/syncer.go`（125 行）

集群节点间复制 IAM 状态，模型是「状态型 + 最后写入者胜」：

- 管理写操作后立即把全量快照推给所有在线 peer（`Replicate`）
- 后台周期对账（`Sync`）先推后拉，覆盖「写时对端离线」「节点后加入」
- 修订号大者覆盖，相等则并集合并，保证最终收敛

---

## 5. store —— 存储抽象与两个后端

### `internal/store/store.go`（221 行）

`Store` 接口定义（全量 S3 存储语义）与 `ObjectInfo`/`VersionInfo` 等 DTO，以及 `Option`（版本控制默认值、变更日志目录）。

### `internal/store/fs.go`（1560 行）

**单盘文件系统后端**。对象布局：

```
<root>/.meta/<bucket>/<object>.json       # sidecar 元数据（版本列表）
<root>/.data/<bucket>/<object>/<versionID> # 数据
<root>/.multipart/<bucket>/<uploadID>/    # 分片上传暂存区
<root>/.tmp/                               # 写入临时文件
```

元数据是**单份**（不冗余）；纠删码后端的元数据才是全盘冗余 + quorum 归约。

### `internal/store/erasure.go`（1850 行）

**纠删码后端**（本地多盘与分布式共用）。核心是 `putBytes` 的**两阶段写**：

1. 分片先写临时路径 `.tmp/...`
2. 达到写法定人数后逐盘 `Rename` 提交
3. 再提交元数据（`writeMetaAll`）
4. 任一阶段不足则回滚，**旧版本数据与元数据始终可读**

其它关键函数：

| 符号 | 作用 |
|---|---|
| `scheduleHeal` | 读路径发现缺分片 → 入 `heal.Queue`（**唯一**入队入口） |
| `Rebuild` | 实现 `heal.Rebuilder`：Decode → Encode → 只写回目标盘 |
| `recordChange` | 向变更日志追加一条摘要（供 Catalog 增量对账） |

单盘上的布局（本地多盘与分布式布局一致）：

```
.meta/<bucket>/<object>.json                 # sidecar 元数据（全盘冗余）
.data/<bucket>/<object>/<dataID>/part.<n>    # 对象第 n 个 part 的分片
.tmp/...                                      # 两阶段写的临时文件
.multipart/<bucket>/<uploadID>/              # 分片上传暂存区
.gos3.sys/format.json                         # 布局固化文件（见 internal/format）
.gos3.sys/health-probe-<node>                 # 健康探针文件
.gos3.sys/gos3.log                            # 进程日志（写在主数据目录下，随 docker 卷保留）
```

### `internal/store/quorum.go`（268 行）

**法定人数归约**——纠删码后端的正确性核心：

- `ReadQuorum` / `WriteQuorum` —— 读/写法定人数（data==parity 时写 quorum 需 +1）
- `pickQuorumMeta` —— 按「最新版本签名（versionID+modTime）」分组，只有达到读 quorum 的签名才是权威值
- `readMetaQuorum` —— 并行读所有盘的元数据做归约；**绝不返回单盘上的可疑值**
- `walkMetasQuorum` —— 列举同理，逐 key 归约，未达 quorum 的跳过并打 `list-skip-unquorum`

### `internal/store/changelog.go`（306 行）

**元数据变更日志**：append-only 的摘要流水账（每行一条 JSON），供 Catalog 增量对账。
把对账代价从 O(对象总数) 压到 O(变更数)。放在节点本地 `<data-dir-0>/.changelog`，**不进纠删码布局**（可重建的派生数据）。

---

## 6. catalog —— 元数据索引引擎

对对象命名空间与系统/用户元数据建**二级索引**，支持按属性检索。索引是旁挂派生数据，以 sidecar 为唯一真相。

### 分层

```mermaid
flowchart TD
    API["api/admin_catalog.go"] --> ST["store.go<br/>Indexed 装饰器"]
    ST --> ENG["engine.go<br/>Engine 编排"]
    ENG --> Q["query.go / sql.go / list.go<br/>查询与聚合"]
    ENG --> WAL["wal.go<br/>预写日志"]
    ENG --> SNAP["snapshot.go<br/>快照"]
    ENG --> REC["reconcile.go<br/>增量对账"]
    ENG --> IDX["index.go<br/>逻辑索引层"]
    IDX --> BE["backend.go<br/>kvStore 抽象"]
    BE --> LSM["lsm_store.go<br/>LSM 后端"]
    BE --> BT["btree_store.go<br/>B+ 树后端"]
    LSM --> OM["omap.go<br/>跳表 memtable"]
    BT --> PAGE["页文件 + 页缓存"]
    LSM --> BLOOM["bloom.go<br/>布隆过滤器"]
```

### 文件职责

| 文件 | 行数 | 作用 |
|---|---|---|
| `doc.go` | 62 | `Doc` 索引文档（与一个对象版本一一对应）、主键编码 |
| `store.go` | 335 | `Indexed` 装饰器：**写路径同步建索引**（对象落盘 → WAL fsync → 异步 apply）；对账循环 |
| `engine.go` | 756 | 引擎编排：seq 分配、WAL 追加、apply 队列、快照、恢复、全量重建 |
| `backend.go` | 157 | `kvStore` 抽象与 `Keyspace` 键空间定义 —— **逻辑层与物理层的边界** |
| `index.go` | 276 | 逻辑索引层：主键 + 5 个二级索引（CT / time / size / tag / meta），`IsLatest` 维护 |
| `query.go` | 551 | 查询层：`Filter` / `Search` / `Stats`，扫描模式（index / bucket / full） |
| `sql.go` | 468 | 类 SQL 查询解析（`ParseSQL`）与执行 |
| `list.go` | 96 | 从索引列对象（带 delimiter 分组与 marker 分页），供管理端浏览 |
| `reconcile.go` | 394 | **增量对账**：变更日志增量 + 扫描兜底；游标连续性校验与降级 |
| `wal.go` | 543 | WAL：分段、组提交 fsync、封口、截断、重放 |
| `snapshot.go` | 86 | 快照原子写（tmp + fsync + rename） |
| `manifest.go` | 79 | MANIFEST：gen、已持久化 seq、快照与后端文件清单、对账游标 |
| `codec.go` | 394 | 记录/快照的序列化编码 + CRC 校验 |
| `lsm_store.go` | 1223 | **LSM 后端**：跳表 memtable + 多层 SSTable + compaction + 布隆过滤器 |
| `btree_store.go` | 859 | **B+ 树后端**：页式磁盘存储 + 页缓存 + checkpoint（对照实验的另一端） |
| `omap.go` | 172 | 基于 skip list 的有序 map（LSM 的 memtable 实现） |
| `ordered.go` | 33 | `iterator` 接口与 `orderedMap` 抽象 |
| `bloom.go` | 160 | 标准布隆过滤器（m 位位图 + k 哈希），只假阳性不假阴性 |
| `mem_store.go` | 93 | 纯内存后端，**仅供单测**（不是对照实验的一端） |

### `lsm_store.go` vs `btree_store.go`

引擎级对照实验的**唯一变量**：

```mermaid
flowchart LR
    subgraph LSM["LSM 后端"]
        M1["memtable（跳表）"] -->|"flush"| L0["L0 SSTable"]
        L0 --> C1["compaction"] --> L1["L1 SSTable"]
    end
    subgraph BT["B+ 树后端"]
        P1["页缓存"] -->|"checkpoint"| F1["页文件（可原地更新）"]
    end
```

WAL、查询规划、API、记录编码全部共用，差异只来自后端实现。

---

## 7. disk —— 磁盘抽象

### `internal/disk/disk.go`（40 行）

`Disk` 接口：屏蔽本地目录与远程节点的差异，使纠删码层无需关心分片落在本机还是别的节点。

### `internal/disk/local.go`（146 行）

本地磁盘实现（实际是本地目录），提供 `ReadFile`/`WriteFile`/`Rename`/`DeleteFile`/`ListDir` 等。

### `internal/disk/remote.go`（121 行）

远程磁盘：所有操作经 gRPC 转发到对端，由对端的 `disk.Server` 落到真实本地盘。请求带 `DriveUuid` 做盘身份校验。

### `internal/disk/server.go`（200 行）

`DiskService` 的 gRPC 服务端，代表一个节点，持有本节点的若干磁盘。

### `internal/disk/disk.proto`（72 行）

磁盘数据面协议定义（`ReadFile`/`WriteFile`/`Rename`/`DeleteFile`/`ListDir`/`Stat`/`Walk`）。

---

## 8. cluster / peer / lock —— 集群

### `internal/cluster/cluster.go`（319 行）

**组建集群**：启动本节点 gRPC 服务 → 发现并连接 peer → 按确定性顺序（advertise 地址排序）聚合全局磁盘列表 → 校验/固化布局 → 后台探测 peer 存活。

### `internal/peer/peer.proto`（57 行）

节点级控制面协议：`Info`（成员信息/布局摘要）、`Health`（存活）、`GetIAM`/`ApplyIAM`（IAM 复制）。

### `internal/peer/manager.go`（228 行）

维护到每个 peer 的单条 gRPC 连接与在线状态，周期探测（失败标记 offline，恢复标记 online）。

### `internal/peer/server.go`（121 行）

`PeerService` 服务端：回答成员信息与存活状态。

### `internal/lock/lock.proto`（29 行）

分布式锁协议：`Lock`/`Unlock`/`Refresh`（含续期）。

### `internal/lock/server.go`（327 行）

节点本地锁表：授予/释放/续期资源锁，**1 分钟未续期自动过期**（防死锁）；并把锁表暴露为 gRPC 服务。

### `internal/lock/client.go`（261 行）

上层使用的 `DRWMutex`：向所有在线节点并发请求，**凑够法定人数**才算持锁成功。
`NewSingleNode` 是单机降级版（进程内互斥，但走同一代码路径）。

---

## 9. format / erasure —— 布局与编码

### `internal/format/format.go`（336 行）

**布局固化与一致性校验**。每块盘根目录存一份 `format.json`：

- 部署 ID（所有节点/所有盘一致）
- 本盘 UUID（`This`）
- 全局盘布局（`Sets`：集合 → 槽位 的盘 UUID 排列）

有了它，所有节点能从同一份持久化布局推导出完全一致的盘顺序与盘身份。
`LayoutHash()` 供跨节点快速比对；`FindDiskIndex` 由盘 UUID 反查槽位。

### `internal/erasure/erasure.go`（63 行）

Reed-Solomon 编解码器封装（`Encode`/`Decode`），底层要求 `dataShards>=1 且 parityShards>=1`。

---

## 10. health / heal —— 健康与自愈

### `internal/health/health.go`（298 行）

- `Monitor` —— 每 15s 对每块盘做「写 2KiB 探针 → 读回校验 → 删除」，维护 online/faulty 状态。
  探针文件名带节点 ID，避免多节点共用路径互相 rename/delete 造成「假坏盘」。
- `Cluster` —— 汇总盘状态、读写法定人数、peer 状态，供 `/minio/health/*` 端点使用。

### `internal/heal/heal.go`（159 行）

**最小自愈**：读路径发现缺分片 → 入队 → 后台 worker 用其余盘重建并写回。

- 带去重与重试上限（5 次）的内存队列
- 目标盘离线时任务保持排队，**不消耗重试次数**
- 按计划不做：bitrot 深度扫描、MRF 持久化、rebalance

---

## 11. 其余支撑包

### `internal/config/config.go`（94 行）

全部配置项与默认值（`Default()`），含 CLI flag 与环境变量两种入口。

### `internal/metrics/metrics.go`（241 行）

进程内指标聚合：延迟直方图桶（就地算 p50/p95/p99）、计数、gauge。服务端与压测端共用。

### `internal/metrics/influx.go`（209 行）

把聚合快照编码成 line protocol 推送到 InfluxDB 2.x，周期上报 + 全局 tag。

### `internal/telemetry/telemetry.go`（71 行）

OpenTelemetry 链路追踪初始化（`Setup`）与上下文注入。

### `internal/lifecycle/lifecycle.go`（63 行）

生命周期规则：配置结构（`Configuration`/`Rule`/`Filter`/`Expiration`）、`Validate` 校验，
以及 `Expired(key, modTime, now)` —— 判断某对象是否已超过保留天数该被清理。

### `internal/version/version.go`（13 行）

版本号（构建时注入）。

---

## 12. `*.pb.go` —— protoc 自动生成

以下文件**不要手工修改**，改 `.proto` 后重新生成：

| 文件 | 对应 proto |
|---|---|
| `disk/disk.pb.go` `disk/disk_grpc.pb.go` | `disk/disk.proto` |
| `peer/peer.pb.go` `peer/peer_grpc.pb.go` | `peer/peer.proto` |
| `lock/lock.pb.go` `lock/lock_grpc.pb.go` | `lock/lock.proto` |

`.pb.go` 包含消息结构、序列化代码与 gRPC 客户端/服务端桩代码。

---

## 13. 依赖关系速查

| 包 | 依赖（包内） | 被依赖 |
|---|---|---|
| `store` | `disk`, `lifecycle`, `heal`, `lock` | `api`, `catalog`, `server` |
| `catalog` | `store`, `metrics` | `api` |
| `api` | `store`, `iam`, `sign`, `catalog`, `lifecycle` | `server` |
| `server` | `api`, `sign`, `iam`, gin | `cli` |
| `disk` | gRPC | `store`, `cluster` |
| `peer` | gRPC | `cluster` |
| `lock` | gRPC | `store`, `cluster` |
| `cluster` | `disk`, `peer`, `lock`, `format` | `cli` |
| `health` | `disk` | `cli`, `api` |
| `heal` | — | `cli`, `store` |

---

## 14. 阅读路线建议

| 目标 | 建议顺序 |
|---|---|
| 理解整体流程 | `cli/cli.go` → `server/server.go` → `api/handler.go` |
| 理解数据怎么落盘 | `store/erasure.go`（`putBytes`）→ `store/quorum.go` → `disk/local.go` |
| 理解元数据索引 | `catalog/doc.go` → `catalog/store.go` → `catalog/engine.go` → `catalog/backend.go` |
| 理解分布式 | `cluster/cluster.go` → `format/format.go` → `peer/manager.go` → `lock/client.go` |
| 理解一致性 | `store/quorum.go` → `catalog/reconcile.go` → `catalog/wal.go` |

---

## 相关文档

- [docs/cluster-architecture.md](cluster-architecture.md) —— 集群架构
- [docs/cluster-communication.md](cluster-communication.md) —— 集群通信
- [docs/catalog-architecture.md](catalog-architecture.md) —— 元数据索引架构
- [docs/catalog-storage-engine.md](catalog-storage-engine.md) —— 引擎层深挖
- [docs/catalog-engine-comparison.md](catalog-engine-comparison.md) —— LSM vs B+ 树对照
