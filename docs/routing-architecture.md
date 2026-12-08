# gos3 路由架构（声明式路由表）

> 面向习惯 Java/Spring 的读者。
> 目标：**一张表说清「怎么路由、要什么权限、做什么」**，读表即可读懂整个接入层。

---

## 1. 为什么要重整：路由知识散落在三处

改造前，HTTP 接入层（`internal/server`）里「请求该走哪个 S3 接口」这件事，
被**重复写在了三个地方**：

| # | 位置 | 写法 | 规模 |
|---|---|---|---|
| 1 | `server.go` 的 `route()` | 手写 `if/switch`，按方法 + 查询参数层层判断 | ~130 行 |
| 2 | `api/handler.go` 的 `ListObjects()` | 又在里面判了一次 `?location` / `?versioning` | 2 个分支 |
| 3 | `server.go` 的 `actionAndResource()` | 为了鉴权，把同样的映射**再抄一遍** | ~70 行 |

问题不在于「行数多」，而在于**三份副本会走偏**。实际已经走偏了一处：

> `POST /{bucket}?delete`（批量删除对象）在鉴权时被映射成 `s3:ListBucket`。
> 结果：**只授予 `s3:ListBucket` 的只读用户，也能删掉对象**。

对 Java 开发者来说最难受的也正是这点：Spring 里 `@GetMapping("/{bucket}")` 一眼就知道路由到哪，
而这里的「路由」藏在三层 switch 的组合里，想知道 `GET /b/o?tagging` 到底走哪个接口，
必须同时读完 `route()` 和 `ListObjects()`。

---

## 2. 重整后的形态：一张表

现在 `internal/server/routes.go` 里有**唯一一张路由表**，28 行声明，每行一个操作。

```go
// bucketOps 是 bucket 级（/{bucket}）的操作表。
var bucketOps = []op{
	// GET：子资源 location / versioning / lifecycle / versions / uploads，缺省列举对象。
	bucketOp(http.MethodGet, "s3:GetLifecycleConfiguration", (*api.Handler).GetBucketLifecycle, "lifecycle"),
	bucketOp(http.MethodGet, "s3:ListBucketVersions",          (*api.Handler).ListObjectVersions,   "versions"),
	bucketOp(http.MethodGet, "s3:ListBucketMultipartUploads",  (*api.Handler).ListMultipartUploads, "uploads"),
	bucketOp(http.MethodGet, "s3:GetBucketLocation",           (*api.Handler).GetBucketLocation,    "location"),
	bucketOp(http.MethodGet, "s3:GetBucketVersioning",         (*api.Handler).GetBucketVersioning,  "versioning"),
	bucketOp(http.MethodGet, "s3:ListBucket",                  (*api.Handler).ListObjects),
	// PUT：子资源 versioning / lifecycle，缺省建桶。
	bucketOp(http.MethodPut, "s3:PutBucketVersioning", (*api.Handler).SetBucketVersioning, "versioning"),
	bucketOp(http.MethodPut, "s3:PutLifecycleConfiguration", (*api.Handler).SetBucketLifecycle, "lifecycle"),
	bucketOp(http.MethodPut, "s3:CreateBucket", (*api.Handler).CreateBucket),
	// ...
}
```

### 2.1 怎么读这一行（对照 Spring）

```go
bucketOp(http.MethodGet, "s3:GetLifecycleConfiguration", (*api.Handler).GetBucketLifecycle, "lifecycle")
```

| Go 写法 | Spring 对应 | 含义 |
|---|---|---|
| `http.MethodGet` | `@GetMapping` 的 method | HTTP 方法 |
| `"s3:GetLifecycleConfiguration"` | `@PreAuthorize` | 这条路由需要的 IAM 权限 |
| `(*api.Handler).GetBucketLifecycle` | 被注解的方法 | 实际执行的 S3 接口 |
| `"lifecycle"` | `params = "lifecycle"` | 命中的查询参数（子资源） |

一行读完 = **怎么匹配 + 要什么权限 + 做什么**，不用再跳进别的文件。

### 2.2 表里只有 3 张

| 表 | 覆盖路径 | 含义 |
|---|---|---|
| `rootOps` | `/` | 列 bucket |
| `bucketOps` | `/{bucket}` | bucket 级：建桶/删桶/列举/版本/生命周期/分片列表/批量删除 |
| `objectOps` | `/{bucket}/{key}` | object 级：读写删/HEAD/标签/分片上传 |

> `key` 可含 `/`（如 `a/b/c.txt`），这是 S3 的常规用法，路由用 catch-all 段 `*object` 接住。

---

## 3. 匹配算法：按表内顺序，第一条命中者胜

和 Spring 的「最具体的映射优先」是同一个思路，但实现更直白——**就是从上往下扫**：

```
命中的条件 = ① HTTP 方法相同  且  ② 该行要求的查询参数全部出现在请求里
```

所以：

* **更具体的子资源必须写在更前面**。例如 `?tagging` 排在 `?uploadId` 前面，
  `GET /b/o?tagging` 才落到 `GetObjectTagging` 而不是 `ListParts`。
* **不带参数的行放在同方法的最后**，表示「该方法缺省行为」。
* 扫完都没命中 → `405 MethodNotAllowed`。

### 3.1 三个真实例子

| 请求 | 命中行（按表序） | 结果 |
|---|---|---|
| `GET /b/o` | `GetObject`（无参数行，兜底） | 取对象内容 |
| `GET /b/o?uploadId=u1` | `ListParts`（要求 `uploadId`） | 列分片 |
| `GET /b/o?uploadId=u1&partNumber=1` | `ListParts` | 仍是列分片；`partNumber` 是**操作参数**不是子资源 |

> **区分「子资源」与「操作参数」**：
> 子资源决定**走哪个接口**（`?tagging` / `?uploadId` / `?lifecycle` …，写在表里）；
> 操作参数是**传给该接口的实参**（`versionId` / `uploadId` / `partNumber`），
> 由 `internal/api` 的处理器自己从查询串里读。

### 3.2 「不支持的组合」也写进表里

`tagging` 子资源只支持 GET/PUT/DELETE。表里显式写了一行：

```go
objectNotAllowed(http.MethodHead, "s3:GetObject", "tagging"),   // HEAD ?tagging -> 405
objectNotAllowed(http.MethodPost, "s3:PutObject", "tagging"),   // POST ?tagging -> 405
```

这样「哪些方法支持哪些子资源」是**表里看得见的规则**，而不是靠「匹配不上就 405」的隐式兜底。

---

## 4. 鉴权：权限和路由来自同一行

改造前，鉴权要算「这个请求需要什么权限」，得单独跑一遍 `actionAndResource()`——
又是一份和路由重复的映射表。

现在**中间件和分发器调用同一个 `resolve()`**，拿到的是同一条 `op`：

```mermaid
flowchart LR
    C[客户端请求] --> G[gin 引擎]
    G --> M[中间件链]
    M --> R["resolve()<br/>按路由表解析"]
    R --> O["命中的 op 行<br/>action + scope + handle"]
    O --> I["iam.IsAllowed<br/>(action, resource)"]
    O --> H["op.handle<br/>internal/api 的 S3 接口"]

    style O fill:#e8f4ff,stroke:#3b82f6,stroke-width:2px
```

于是「鉴权放行的」和「实际执行的」**不可能走偏**——它们本来就是同一行。

权限资源串由 `scope` 决定：

| scope | 资源串 | 例子 |
|---|---|---|
| `scopeRoot` | `*` | `GET /` → `s3:ListAllMyBuckets` |
| `scopeBucket` | `arn:aws:s3:::bucket` | `GET /b` → `s3:ListBucket` |
| `scopeObject` | `arn:aws:s3:::bucket/key` | `GET /b/o` → `s3:GetObject` |

> **顺带修掉的老问题**：`POST /{bucket}?delete` 现在声明 `s3:DeleteObject`，
> 不再误用 `s3:ListBucket`。这条修复有专门的回归测试
> （`TestBatchDeleteNeedsDeleteObject`：只读用户批量删除必须 403）。

---

## 5. 请求全链路

```mermaid
sequenceDiagram
    participant C as 客户端
    participant G as gin 引擎
    participant M as auth 中间件
    participant T as 路由表 routes.go
    participant I as internal/api
    participant P as IAM 存储

    C->>G: GET /b/o?tagging
    G->>M: 鉴权中间件
    M->>T: resolve(方法, 查询参数, 目标)
    T-->>M: op{action:s3:GetObjectTagging, scope:object, handle:GetObjectTagging}
    M->>P: IsAllowed(accessKey, s3:GetObjectTagging, arn:aws:s3:::b/o)
    P-->>M: 允许
    M->>G: 放行
    G->>T: resolve(...)（同一张表、同一行）
    T-->>G: 同上
    G->>I: GetObjectTagging(w, r, "b", "o")
    I-->>C: 200 XML Tagging
```

注意 `auth` 中间件与最终分发**各调一次 `resolve()`**——不是重复劳动，而是刻意为之：
两边读同一张表的同一行，权限与行为天然一致。`resolve()` 只是一次线性查表，开销可忽略。

---

## 6. 文件职责

| 文件 | 行数 | 职责 |
|---|---|---|
| `internal/server/routes.go` | 226 | **路由表本体**：3 张操作表 + 匹配算法 + 权限资源串 |
| `internal/server/router.go` | 180 | 把表编译成 gin 路由；公开路径；`resolve()`；分发 |
| `internal/server/middleware.go` | 153 | tracing / recoverer / requestID / accessLog / auth |
| `internal/server/server.go` | 67 | `Server` 结构、`New()`、`isPublicPath` |
| `internal/api/handler.go` | — | S3 接口实现（**只看业务，不看子资源**） |

### 6.1 分层原则

> **路由层决定「走哪个接口」，协议层只管「把这件事做完」。**

改造后 `internal/api` 里每个方法只做一件事，不再有「进来先看查询参数决定我该干嘛」：

* `ListObjects` 只列举对象（原来还兼管 `?location` / `?versioning`）；
* `?location` → 新增 `Handler.GetBucketLocation`；
* `?versioning` → 新增 `Handler.GetBucketVersioning`；
* `?lifecycle` / `?versions` / `?uploads` / `?tagging` / `?delete` 等原本就在路由层判定，位置不变。

好处：**新增子资源时只改表，不用碰 api 包**；api 包也不再需要知道 HTTP 路由的存在。

---

## 7. 怎么加一条新路由（cookbook）

假设要加「S3 兼容的 `GET /{bucket}?acl`（查桶 ACL）」：

1. **写接口**（`internal/api/handler.go`）：

   ```go
   // GetBucketACL 返回 bucket 的 ACL。
   // GET /{bucket}?acl
   // 权限：s3:GetBucketAcl
   func (h *Handler) GetBucketACL(w http.ResponseWriter, r *http.Request, bucket string) { ... }
   ```

2. **加一行表**（`internal/server/routes.go`，放在同方法更具体的位置）：

   ```go
   bucketOp(http.MethodGet, "s3:GetBucketAcl", (*api.Handler).GetBucketACL, "acl"),
   ```

3. **完事**。路由注册、405 兜底、IAM 鉴权、资源串拼装全部自动生效。

> 对比改造前：要在 `route()` 加分支、要在 `actionAndResource()` 加分支、
> 还要确认两边的判断顺序一致 —— 漏一处就是权限绕过。

---

## 8. 过程中踩到的三个 gin 坑

这三个都不是「写法不对」，而是**默认行为与 S3 语义冲突**，记下来免得再踩：

### 8.1 `RedirectTrailingSlash` 必须关

gin 默认把 `/bucket` 301 重定向到 `/bucket/`。S3 里这两个路径等价，
而 301 会让客户端**用旧 URL 的签名去打新 URL** → 验签失败。

处理：`r.RedirectTrailingSlash = false`，改由 `objectKey()` 把空 key 归一化成 bucket 级操作。

### 8.2 `HandleMethodNotAllowed` 会 panic（v1.12.0）

gin 开启 `HandleMethodNotAllowed` 后，会为**每个 HTTP 方法的路由树各查一次**，
并把回溯记录追加到长度上限为 `maxSections`（= 所有路由中最多的 `/` 数，这里是 3）的切片里。
静态路由与根级通配路由共存时（如 `GET /healthz/`），每棵方法树都追加一条 → 切片越界：

```
panic: runtime error: slice bounds out of range [:4] with capacity 3
```

**这个 panic 发生在路由查找阶段、中间件之前，`recoverer` 兜不住**，会直接打挂请求。

处理：关掉该选项，改为**按表自动注册**——表里出现过的方法注册真实路由，
其余标准方法（PATCH/OPTIONS/CONNECT/TRACE）注册成 405。

### 8.3 catch-all 与同层静态路由不能共存

gin 里 `/minio/health/ready`（静态）与 `/minio/health/*p`（catch-all）不能同时注册，
会 panic。所以健康检查统一用 catch-all 接住，再按参数分流 ready / cluster / 其他。

---

## 9. 测试与回归

| 测试 | 守住什么 |
|---|---|
| `TestRouteTable` | 60+ 用例的路由矩阵：每个「方法 × 路径 × 子资源」的响应形态 |
| `TestRouteIAMAction` | 每条路由的 IAM 权限契约（改权限要求会立刻失败） |
| `TestBatchDeleteNeedsDeleteObject` | 只读用户不得批量删除对象（老 bug 的回归） |
| `TestRouterNoPanic` | 穷举 11 种方法 × 30 条路径，确保 gin 路由树不 panic |
| `TestSignedRequestEndToEnd` | 预签名 GET 取回内容、未签名被拒、请求 ID 透传 |
| `TestPanicRecovered` | gin 链路下处理器 panic 被兜底成 500 + S3 XML |

**改造前后的行为对等**用同一套路由矩阵分别跑「改造前的分发器」（从 git 取出的旧实现）
和「现在的路由表」，逐项比对结果一致。

---

## 10. 一句话总结

> 路由不再是一堆 if/switch，而是**一张可以像读 Spring 注解一样读的表**；
> 路由、鉴权、处理器写在同一行里，改一处即可，不会再走偏。
