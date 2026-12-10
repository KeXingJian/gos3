# gos3 持久化文件总览

> 目标：把 gos3 在磁盘上落下的**每一类文件**说清楚三件事——**存了什么（格式与内容示例）**、
> **谁写谁读（代码位置）**、**起什么作用（以及丢了会怎样）**。
>
> 适用范围：`internal/store`（FS / Erasure 两种后端）、`internal/format`、`internal/iam`、
> `internal/catalog`、`internal/health`、`internal/cli`。
>
> 代码基准：本文件与仓库当前实现一一对应，涉及的常量定义分别位于
> `internal/store/fs.go:24-31`、`internal/store/erasure.go:1769-1849`、
> `internal/format/format.go:27-35`、`internal/iam/snapshot.go:15`、
> `internal/catalog/manifest.go:10-19`、`internal/catalog/wal.go:120-122`、
> `internal/catalog/snapshot.go:10-12`、`internal/store/changelog.go:122-124`、
> `internal/cli/cli.go:159`。

---

## 1. 一句话总览

gos3 把「落盘的东西」分成 **5 大类**，分类依据是**丢了会不会丢数据**：

| 类别 | 目录/文件 | 是否权威 | 能否重建 | 副本策略 |
|---|---|---|---|---|
| **A. 对象数据与元数据** | `.meta/`、`.data/`、`.multipart/` | ✅ 权威真相 | ❌ 不能 | 纠删码后端全盘冗余 + quorum 归约 |
| **B. 集群布局锚点** | `.gos3.sys/format.json` | ✅ 权威 | ❌ 不能（可重新格式化，但盘身份会变） | 全盘一致 + 多数派校验 |
| **C. 可重建的派生索引** | `.catalog/`、`.changelog/` | ❌ 派生 | ✅ 可从 A 类重建 | 只写本地主数据目录，不进纠删码 |
| **D. 账号与桶配置** | `.iam/`、`.meta/<bucket>/.bucket.json`、`.meta/<bucket>/.lifecycle.json` | ✅ 权威 | ⚠️ 部分可重建（桶配置可回落到默认值） | IAM 走节点间复制；桶配置随元数据全盘冗余 |
| **E. 运行期痕迹** | `.gos3.sys/gos3.log`、`.gos3.sys/health-probe-*`、`.tmp/` | ❌ 痕迹 | ✅ 可重建 | 本地主数据目录 |

> **关键结论**：**只有 A 类和 B 类是「不能丢」的**。`.catalog/`（Catalog 索引）与 `.changelog/`
> （变更日志）本质是**加速器**，删掉它们只会让系统退化成「全量扫描对账」的性能，不影响数据正确性；
> 这也是代码里为什么把它们排除在纠删码布局之外（`internal/store/store.go:69-77`）。

---

## 2. 磁盘布局全景

### 2.1 目录树（纠删码后端，单盘视角）

```text
<data-dir-N>/                     # 一块盘 = 一个目录（本地多盘或分布式远端盘）
├── .gos3.sys/                    # 布局与运行期痕迹（系统目录，键空间独立）
│   ├── format.json               # 集群布局：部署 ID + 本盘 UUID + 全局盘顺序
│   ├── gos3.log                  # 进程日志（追加写，随 docker 卷保留）
│   └── health-probe-<node>       # 健康探针（临时存在，写→读→删）
├── .iam/                         # 账号与授权（节点间复制）
│   ├── users.json                # 用户凭据列表
│   ├── policies.json             # 策略文档
│   └── revision                  # 逻辑修订号（十进制纯文本）
├── .meta/                        # 元数据 sidecar（对象版本的唯一权威）
│   └── <bucket>/
│       ├── .bucket.json          # 桶版本控制配置
│       ├── .lifecycle.json       # 桶生命周期规则
│       └── <object>.json         # 对象版本列表（key 含 / 时嵌套目录）
├── .data/                        # 对象数据分片
│   └── <bucket>/<object>/<dataID>/part.<n>
├── .multipart/                   # 分片上传暂存区
│   └── <bucket>/<uploadID>/
│       ├── meta.json             # 上传会话元数据
│       ├── part.<n>.json         # 第 n 个 part 的元数据
│       └── part.<n>.<dataID>     # 第 n 个 part 的数据分片
├── .changelog/                   # 元数据变更日志（派生，追加写）
│   └── chg-000000.log            # 每行一条 JSON 摘要
├── .catalog/                     # Catalog 元数据索引（派生）
│   ├── MANIFEST                  # 目录唯一指针：gen / appliedSeq / 文件清单 / 对账游标
│   ├── wal-<gen>-<num>.wal       # 预写日志段（组提交 fsync）
│   ├── snap-<gen>.sst            # 索引快照
│   └── sst-<gen>-<ks>-<seq>.sst   # LSM 引擎的不可变有序表
└── .tmp/                         # 两阶段写的临时文件（提交后 rename 掉）
```

> `.catalog/`、`.changelog/`、`.iam/` 只落在**主数据目录**（`DataDirs[0]`，见 `internal/cli/cli.go:203,390`、`:154`），
> 不进入纠删码布局；`.meta/`、`.data/`、`.multipart/`、`.gos3.sys/` 则每块盘都有。

### 2.2 分类关系图

```mermaid
flowchart TB
    subgraph AUTH["权威数据（丢了就丢数据）"]
        F["A1 .gos3.sys/format.json<br/>集群布局锚点"]
        M["A2 .meta/&lt;bucket&gt;/&lt;object&gt;.json<br/>对象版本列表 sidecar"]
        D["A3 .data/&lt;bucket&gt;/&lt;obj&gt;/&lt;dataID&gt;/part.n<br/>纠删码分片"]
        U["A4 .multipart/.../meta.json + part.n.json<br/>分片上传暂存"]
    end
    subgraph CONF["配置与账号"]
        I["D1 .iam/users.json / policies.json / revision"]
        B["D2 .meta/&lt;bucket&gt;/.bucket.json"]
        L["D3 .meta/&lt;bucket&gt;/.lifecycle.json"]
    end
    subgraph DERIVED["可重建派生数据（丢了只掉性能）"]
        C["C1 .catalog/MANIFEST + WAL + SSTable"]
        G["C2 .changelog/chg-000000.log"]
    end
    subgraph TRACE["运行期痕迹"]
        P["E1 .gos3.sys/gos3.log"]
        H["E2 .gos3.sys/health-probe-&lt;node&gt;"]
        T["E3 .tmp/ 两阶段写临时文件"]
    end

    M -->|"每次变更追加摘要"| G
    G -->|"增量对账读增量"| C
    M -->|"全量重建的真相来源"| C
    D -->|"提交后元数据落盘"| M
    F -->|"决定分片槽位映射"| D
    C -->|"查询加速 List/属性筛选"| API["API / 管理端"]
    M -->|"List/Stat 权威值"| API
```

---

## 3. A 类：权威持久化

### A1. `.gos3.sys/format.json` —— 集群布局固化文件

| 项 | 内容 |
|---|---|
| 路径 | `<disk-root>/.gos3.sys/format.json`（每块盘一份） |
| 写入者 | `internal/format/format.go:113` `Save()` ← `initAll()`（首个节点初始化）/ `tryBootstrap()`（补齐未格式化盘） |
| 读取者 | `internal/format/format.go:94` `Load()`；`internal/cli` 启动时做 `Bootstrap` |
| 格式 | JSON（`Format` 结构体，`internal/format/format.go:44-58`） |
| 写方式 | `disk.WriteFile` → tmp + rename 原子替换（`internal/disk/local.go:46-56`） |

**内容示例**（取自本仓库 `.data/d1/.gos3.sys/format.json` 真实文件）：

```json
{
  "version": "1",
  "format": "xl",
  "id": "ecefa449-771e-42eb-b616-2f8fdf34fd99",
  "xl": {
    "version": "3",
    "this": "797b9650-28f7-474b-a02e-2bf8ecdec2ae",
    "sets": [
      [
        "797b9650-28f7-474b-a02e-2bf8ecdec2ae",
        "41e49362-3dec-4325-ad26-c535ea92a3e6",
        "d3eb5089-f7f0-4c0f-b5d7-09a691467d99",
        "73b135f0-99b8-4b61-9b56-e796adf932d2"
      ]
    ],
    "distributionAlgo": "SIPMOD"
  }
}
```

**字段含义**

| 字段 | 含义 |
|---|---|
| `id` | **部署 ID**：全集群所有节点、所有盘必须一致，是「这批盘属于同一次部署」的凭证 |
| `xl.this` | **本盘 UUID**：标识「我是集合里的第几块盘」 |
| `xl.sets` | **全局盘布局**：`集合 → 槽位 → 盘 UUID` 的有序数组。槽位顺序 = 分片映射顺序 |
| `xl.distributionAlgo` | 纠删码分片算法标识（当前固定 `SIPMOD`） |

**作用**

1. **让所有节点推导出完全一致的盘顺序**：分片槽位 → 物理盘的映射由此唯一确定，避免「成员配置非对称 → 分片映射错位 → 静默数据损坏」。
2. **启动一致性校验**：`Bootstrap` 逐盘比对 `id` 与 `LayoutHash()`（`Sets` 的 SHA-256），
   不一致直接返回 `ErrInconsistent`（**不重试**），并能识别「`-data-dirs` 顺序被改动」这类事故
   （盘内容合法但 `this` 不属于当前槽位）。
3. **多数派容错**：写入未达多数派时回滚已写盘的 format.json，避免留下「一半已格式化」的中间态
   （`internal/format/format.go:267-290`）。

---

### A2. `.meta/<bucket>/<object>.json` —— 对象元数据 sidecar

| 项 | 内容 |
|---|---|
| 路径 | `<disk-root>/.meta/<bucket>/<object>.json`（对象名含 `/` 时按路径嵌套） |
| 写入者 | `internal/store/erasure.go:1427` `writeMetaAll()`（**写到所有盘**）/ `internal/store/fs.go:1499` `writeJSONFile()`（FS 后端单份） |
| 读取者 | `internal/store/quorum.go:182` `readMetaQuorum()`（多盘并行读后按 quorum 归约）、`walkMetasQuorum()`（列举） |
| 格式 | JSON（`fsMeta` / `fsVersion`，`internal/store/fs.go:33-69`） |
| 写方式 | tmp + rename 原子替换；纠删码后端还做**两阶段写 + 失败回滚**（旧版本元数据始终可读） |

**内容示例**（按 `fsMeta` 结构还原的真实形态）：

```json
{
  "name": "reports/2026q1.csv",
  "versions": [
    {
      "versionId": "3f2a1b9c-0d1e-4a5b-8c7d-9e0f1a2b3c4d",
      "size": 20480,
      "etag": "9f86d081884c7d659a2feaa0c55ad015",
      "contentType": "text/csv",
      "userMetadata": {
        "owner": "kxj"
      },
      "tags": {
        "env": "prod"
      },
      "modTime": "2026-12-07T08:29:25.123456789Z",
      "dataId": "b1e20bc742688e71eb066b45ad101230",
      "parts": [
        {
          "number": 1,
          "size": 20480,
          "etag": "9f86d081884c7d659a2feaa0c55ad015"
        }
      ]
    },
    {
      "versionId": "null",
      "deleteMarker": true,
      "size": 0,
      "etag": "",
      "contentType": "",
      "modTime": "2026-12-07T09:10:00.000000000Z"
    }
  ]
}
```

**字段含义**

| 字段 | 含义 |
|---|---|
| `versions[]` | **该对象的全部版本**（含删除标记），按新到旧排列，第 0 个是最新版 |
| `versionId` | 版本号；`"null"` 表示未开启版本控制时的版本 |
| `deleteMarker` | 该版本是**删除标记**（对象被删但仍可回溯） |
| `dataId` | 该版本数据的存储键。**每次写入都分配新的 DataID**，覆盖写是「先写新、提交后再删旧」，不存在同路径覆盖窗口 |
| `parts[]` | 对象由哪些 part 组成。**为空 = 历史布局**：整个对象是一块分片文件；非空时数据目录里是 `part.<n>` 文件 |
| `modTime` | 该版本的修改时间（RFC3339，纳秒精度） |

**作用**

1. **对象元数据的唯一权威真相**：版本列表、`IsLatest`、删除标记、ETag、user-meta、tags 全在这里。
2. **Catalog 的对账基准**：Catalog 索引是派生数据，对账时以 sidecar 为准（`internal/catalog/reconcile.go:57-59`）。
3. **纠删码后端靠它做 quorum 归约**：每块盘都有一份完整元数据，读取时按「最新版本签名（versionID+modTime）」分组，
   达到读 quorum 的签名才是权威值——**绝不返回单盘上的可疑值**（`internal/store/quorum.go:106-113`）。

---

### A3. `.data/<bucket>/<object>/<dataID>/part.<n>` —— 对象数据分片

| 项 | 内容 |
|---|---|
| 路径 | 纠删码：`<disk-root>/.data/<bucket>/<object>/<dataID>/part.<n>`；FS 单盘后端：`<root>/.data/<bucket>/<object>/<versionID>`（整块一块文件） |
| 写入者 | `internal/store/erasure.go:1364-1380` `putBytes()`（先写 `.tmp/...` 再 rename 提交）、`stageAndCommitPart()` |
| 读取者 | `readVersionData()` → `Decode` 重组；缺分片时进 `heal.Queue` 触发 `Rebuild` 修复 |
| 格式 | **原始纠删码分片字节**（不是可读文件），分片大小 = `ceil(size / dataShards)` 量级 |

**内容示例**（二进制。**单盘上的 `part.1` 是对象的第 1 个纠删码分片，不是完整对象**；
只有把 N 块盘上的同名分片凑齐才能还原出原始字节）：

```text
# d1 上的第 1 个分片（dataShards=2 / parityShards=2 时，每盘约持有 1/2 对象 + 校验位）
$ ls -l .data/d1/gos3-verify/large.bin/b1e20bc742688e71eb066b45ad101230/
-rw-r--r-- 1 root root 5242880 Dec  7 16:31 part.1
```

```text
# FS 单盘后端没有分片，整块对象就是一个文件（文件名用 versionID）
$ ls -l .data/gos3-verify/large.bin/
-rw-r--r-- 1 root root 5242880 Dec  7 16:31 3f2a1b9c-0d1e-4a5b-8c7d-9e0f1a2b3c4d
```

> 说明：`gos3` **不做对象级压缩与加密**（全仓库无 compress/encrypt 相关代码），
> 分片就是明文数据按纠删码算法切分后的字节。
> 对象内容里的 `x-amz-meta-*` 全部记录在 A2 的 sidecar 里，不在数据分片里。

**作用**

1. **存放真正的用户数据**（唯一一份业务数据）。
2. **两阶段写保证原子性**：先写 `.tmp/` 临时路径 → 达到写 quorum → 逐盘 rename 提交 → 再提交元数据；
   任一阶段不足则回滚，**旧版本数据与元数据始终可读**（`internal/store/erasure.go:1364-1430`）。
3. **配合自愈**：`Rebuild` 用其余分片解码重算缺失分片，只写回目标盘（`internal/store/erasure.go:1585-1610`）。

---

### A4. `.multipart/<bucket>/<uploadID>/*` —— 分片上传暂存区

| 项 | 内容 |
|---|---|
| 路径 | `<disk-root>/.multipart/<bucket>/<uploadID>/` |
| 写入者 | `NewMultipartUpload` / `PutObjectPart` / `CompleteMultipartUpload`（`internal/store/erasure.go:800-1140`） |
| 读取者 | `ListObjectParts`、`CompleteMultipartUpload`（回读 part 元数据）、`CleanupStaleUploads`（过期清理） |
| 格式 | JSON + 数据分片，同 A2/A3 |
| 写方式 | part 元数据 tmp+rename；part 数据 `.tmp/part.<n>.<dataID>` → rename |

**内容示例**

`meta.json`（上传会话，`fsUploadMeta`，`internal/store/fs.go:75-83`）：

```json
{
  "bucket": "gos3-verify",
  "object": "big.bin",
  "uploadId": "7f3c1a90-2b4d-4e5f-8a9b-0c1d2e3f4a5b",
  "contentType": "application/octet-stream",
  "userMetadata": {
    "source": "sdk"
  },
  "initiated": "2026-12-07T08:30:11.000000000Z",
  "versioningEnabled": true
}
```

`part.<n>.json`（单个 part，`fsPartMeta`，`internal/store/fs.go:85-93`）：

```json
{
  "partNumber": 2,
  "etag": "1ca0d6a374d4bba03e2648eb81c68993",
  "size": 5242880,
  "modTime": "2026-12-07T08:31:02.000000000Z",
  "dataId": "070e4a4c3c2d3672601a757db5e3cdb7"
}
```

数据文件：`<uploadID>/part.<n>.<dataID>`（该盘持有的分片字节）。

**作用**

1. **承载未完成的多段上传**：会话元数据 + 每个 part 的元数据 + part 数据分片。
2. **`dataId` 与文件名绑定**：每次写 part 生成新 DataID，完成上传时 rename 到对象数据目录，
   保证「同名 part 反复重传」不会互相覆盖。
3. **过期回收**：`CleanupStaleUploads(olderThan)` 清掉僵尸上传目录（`internal/store/erasure.go:1219`）。

---

## 4. B/C/D/E 类其余文件

### B 类补充：`.gos3.sys/health-probe-<node>` —— 健康探针

| 项 | 内容 |
|---|---|
| 路径 | `<disk-root>/.gos3.sys/health-probe-<node>`（文件名带节点 ID，避免多节点互相踩） |
| 写入者 | `internal/health/health.go:109` `probeDisk()`：写 → 读回校验长度 → 删除 |
| 格式 | 约 2 KiB 固定填充：`bytes.Repeat([]byte("gos3-health-check"), 128)` |
| 生命周期 | **瞬时存在**，探测结束即删除；留在盘上说明上次探测异常中断 |

**作用**：判定磁盘是否真的可读可写（而不是「进程还活着」）。放在 `.gos3.sys/` 下是因为该目录
**不参与对象命名空间列举**，探针文件不会被 ListObjects 当成对象扫出来。

### C1. `.catalog/MANIFEST` —— Catalog 目录的唯一指针

| 项 | 内容 |
|---|---|
| 路径 | `<catalog-dir>/MANIFEST`（默认 `<data-dir-0>/.catalog`） |
| 写入者 | `internal/catalog/manifest.go:66` `writeManifest()`（tmp + rename 原子写） |
| 读取者 | `internal/catalog/engine.go` 恢复流程；`readManifest()` |
| 格式 | JSON，`schemaVersion` 当前为 **3**；版本不匹配 → 判定不兼容 → **触发全量重建** |

**内容示例**（本仓库 `.data/d1/.catalog/MANIFEST` 真实内容）：

```json
{
  "schemaVersion": 3,
  "gen": 1,
  "appliedSeq": 0,
  "snapshotFile": "snap-1.sst",
  "engine": "lsm",
  "reconcile": {
    "changeSeq": 0,
    "lastFullScan": 0
  }
}
```

**字段含义**

| 字段 | 含义 |
|---|---|
| `gen` | 索引代次。每次快照/重建 +1，文件名里带 gen 的文件（`snap-<gen>.sst`、`wal-<gen>-*.wal`）据此判定归属 |
| `appliedSeq` | 已持久化（应用到索引）的最大 seq，恢复时用它判断 WAL 从哪继续重放 |
| `snapshotFile` | 当前快照文件名 |
| `engine` | 写入该 manifest 的后端类型（`lsm` / `btree`）。恢复时不一致 → 说明目录被另一种引擎写过 → 全量重建 |
| `files` | 后端已持久化的文件清单（LSM 的 SSTable 列表 / B+ 树的页文件）。恢复**按清单加载**，不扫目录——目录里可能有上次重建遗留的孤儿文件 |
| `reconcile.changeSeq` | 已对账到的变更日志 seq，重启不重复扫描已处理的增量 |
| `reconcile.lastFullScan` | 上次全量校验时间（Unix 纳秒） |

### C1b. `.catalog/wal-<gen>-<num>.wal` —— 预写日志段

| 项 | 内容 |
|---|---|
| 路径 | `<catalog-dir>/wal-<gen>-<num>.wal`，`gen` = 索引代次，`num` = 6 位段号 |
| 写入者 | `internal/catalog/wal.go:211` `AppendDurable()` → 组提交 fsync（leader/follower） |
| 读取者 | `Wal.Replay()`（`internal/catalog/wal.go:508`） |
| 格式 | **二进制**，每条记录：`[seq uvarint][crc32 u32 LE][op u8][docLen uvarint][doc bytes]` |

`doc` 的字段顺序固定（`internal/catalog/codec.go:131-158`）：
`bucket, key, versionId, etag, contentType`（长度前缀字符串）→ `flags`（bit0 = IsLatest，bit1 = DeleteMarker）
→ `size`（zigzag varint）→ `modTime`（Unix 纳秒，zigzag varint）→ `seq`（uvarint）
→ `userMeta` map → `tags` map（键排序编码，保证字节可复现）。

**内容示例**（用 `strings` 从真实 WAL 里捞出的可读片段，能看到明文字段）：

```text
$ strings .data/d1/.catalog/wal-1-000000.wal | head -5
gos3-verify
small.txt
b1e20bc742688e71eb066b45ad101230
91c5e093a4ee450897fa1e996fe2e95e
text/plain
```

**作用与语义**

| 机制 | 说明 |
|---|---|
| 组提交 fsync | 第一个等待者当 leader 做 flush+fsync，其余等待者共享同一次 fsync —— N 条并发写通常只产生 1~2 次 fsync |
| 段封口 | 达到 `SegBytes`（默认 64 MiB）或 `SegDocs`（默认 100000）滚动到新段；封口前必须先 fsync，否则新旧段 seq 会交错 |
| 快照后回收 | `TruncateThrough(maxSeq)` **按段内容（lastSeq）** 判定回收，而不是按段号 —— 异步 apply 时可能有「已落 WAL 未进快照」的记录，按段号删会丢数据 |
| 损坏 vs 截断 | crc 不匹配 → `ErrCRC` → 触发全量重建；尾部残缺（torn tail）→ 静默停止，忽略尾部 |

### C1c. `.catalog/snap-<gen>.sst` —— 索引快照

| 项 | 内容 |
|---|---|
| 路径 | `<catalog-dir>/snap-<gen>.sst` |
| 写入者 | `internal/catalog/snapshot.go:16` `writeSnapshotAtomic()`（tmp + fsync + rename） |
| 读取者 | `readSnapshot()` —— 恢复内存索引 |
| 格式 | `[seq uvarint][docLen uvarint][doc]...` 记录流 + **20 字节尾部**：`[docs u64 LE][maxSeq u64 LE][crc32 u32 LE]`（crc 覆盖全部记录区） |

**作用**：把内存索引整体序列化落盘，作为**重启恢复的起点**——恢复 = 读快照 + 重放快照之后的 WAL 段。
尾部 crc 用于检测快照损坏；`docs` 与实际读到的记录数不一致会直接报错。

### C1d. `.catalog/sst-<gen>-<ks>-<seq>.sst` —— LSM 不可变有序表（仅 LSM 引擎）

| 项 | 内容 |
|---|---|
| 路径 | `<catalog-dir>/sst-<gen>-<ks>-<seq>.sst`；compaction 后为 `sst-<gen>-l<level>-<ks>-<seq>.sst` |
| 写入者 | `internal/catalog/lsm_store.go:899,1093` `sstWriter.finish()` |
| 读取者 | `openSSTable()` |
| 格式 | `[记录区][布隆段][块索引][footer 49 字节]` |

`footer` 布局（`internal/catalog/lsm_store.go:230-241`）：
`magic(4)="SST1"` + `entries(u64)` + `ks(u8)` + `bloomOff(u64)` + `bloomLen(u64)` + `indexOff(u64)` + `indexLen(u64)` + `crc(u32)`。

**作用**：LSM 后端的落盘层。布隆过滤器覆盖**全部**键（只允许假阳性，假阴性会丢数据）；
`-catalog-no-bloom` 消融实验下整段不写（`bloomLen=0`），读路径跳过过滤。

> B+ 树引擎（`-catalog-engine=btree`）对应两个文件：`btree.page`（页式磁盘树，含页缓存）与
> `btree.checkpoint`（页目录，形如 `gen=1` + 若干 `page=3 first=a1b2` 行，用于恢复时重建页链）。

### C2. `.changelog/chg-<000000>.log` —— 元数据变更日志

| 项 | 内容 |
|---|---|
| 路径 | `<data-dir-0>/.changelog/chg-%06d.log`（段号 6 位） |
| 写入者 | `internal/store/changelog.go:189` `Append()`（追加写，bufio 缓冲，`Sync()` 可显式刷盘） |
| 读取者 | `ReadSince(since)`（`internal/store/changelog.go:251`）→ Catalog 增量对账 |
| 格式 | **每行一条 JSON**（`ChangeRecord`，`internal/store/changelog.go:46-62`） |

**内容示例**（按 `ChangeRecord` 结构还原）：

```json
{"seq":123,"op":"put","bucket":"gos3-verify","key":"small.txt","versionId":"b1e20bc742688e71eb066b45ad101230","modTime":1765086565123456789,"size":12,"etag":"91c5e093a4ee450897fa1e996fe2e95e"}
{"seq":124,"op":"del","bucket":"gos3-verify","key":"old.txt","versionId":"null","modTime":1765086565999888777}
```

**作用**：把 Catalog 对账从 **O(对象总数)** 降到 **O(变更数)**。

- 每次元数据变更追加一条**摘要**（不是全量字段），对账时对「疑似变更」的对象回查 sidecar 拿权威值；
- **append-only**：只追加，崩溃最多丢尾部；
- **有界**：超过 `MaxRecords`（默认 100000）滚动切段，保留最近若干段；
- **派生数据**：丢了不影响正确性，对账会退回全量扫描；游标不连续（`ErrCursorGap`）也会退回全量。

### D1. `.iam/users.json` / `.iam/policies.json` / `.iam/revision` —— 账号与授权

| 文件 | 写入者 | 格式 | 写方式 |
|---|---|---|---|
| `users.json` | `internal/iam/iam.go:260` `saveUsersLocked()` | JSON 数组（`User`） | tmp + rename，权限 `0600` |
| `policies.json` | `internal/iam/iam.go:268` `savePoliciesLocked()` | JSON 对象（`Policy` → `Statement`） | tmp + rename，`0600` |
| `revision` | `internal/iam/snapshot.go:210` `saveRevLocked()` | **十进制纯文本**，如 `4` | tmp + rename，`0600` |

**内容示例**

`users.json`（本仓库 `.data/d1/.iam/users.json` 真实内容，用户被清空后是空数组）：

```json
[]
```

有用户时形如：

```json
[
  {
    "accessKey": "app-user",
    "secretKey": "app-secret",
    "policies": ["readonly"],
    "status": "enabled"
  }
]
```

`policies.json`（本仓库 `.data/d1/.iam/policies.json` 真实内容）：

```json
{
  "readonly": {
    "Version": "2012-10-17",
    "Statement": [
      {
        "Effect": "Allow",
        "Action": [
          "s3:GetObject",
          "s3:ListBucket",
          "s3:ListAllMyBuckets"
        ],
        "Resource": [
          "arn:aws:s3:::gos3-verify-iam",
          "arn:aws:s3:::gos3-verify-iam/*",
          "*"
        ]
      }
    ]
  }
}
```

`revision`（真实内容：`4`）：

```text
4
```

**作用**

1. **用户凭据与策略的持久化**：SigV4 校验、`IsAllowed` 授权判断的数据来源。
2. **revision = 逻辑修订号**：任何本地变更 +1；跨节点复制时「大者胜、相等则并集」，
   修订号**故意不写进 users.json/policies.json**，避免破坏已有文件格式。
3. **节点间状态复制**：`Snapshot`（`revision + users + policies`）既是落盘格式，也是节点间复制载荷
   （`internal/iamsync`）。

### D2. `.meta/<bucket>/.bucket.json` —— 桶版本控制配置

| 项 | 内容 |
|---|---|
| 路径 | `<disk-root>/.meta/<bucket>/.bucket.json` |
| 写入者 | `MakeBucket` / `SetBucketVersioning`（`internal/store/fs.go:185-331`；纠删码后端 `writeBucketVersioning` 写到所有盘） |
| 格式 | JSON（`fsBucketConfig`） |

**内容示例**：

```json
{"versioning":"Enabled"}
```

取值：`Enabled` / `Suspended` / `""`（Disabled）。**新建 bucket 默认 `Enabled`**（`internal/config/config.go:81`），
避免「误覆盖即丢数据」；用 `-versioning-default` 可改。

> 写入顺序很讲究：**先落版本控制配置，再对外宣告 bucket 存在**；配置写失败则回滚目录，
> 保证「MakeBucket 要么成功要么没建」的原子性（`internal/store/fs.go:196-200`）。

### D3. `.meta/<bucket>/.lifecycle.json` —— 桶生命周期规则

| 项 | 内容 |
|---|---|
| 路径 | `<disk-root>/.meta/<bucket>/.lifecycle.json` |
| 写入者 | `SetBucketLifecycle`（`internal/store/fs.go:356`；纠删码后端写到所有盘） |
| 格式 | JSON（`lifecycle.Configuration`，`internal/lifecycle/lifecycle.go:12-32`） |

**内容示例**：

```json
{
  "Rules": [
    {
      "ID": "expire-logs",
      "Status": "Enabled",
      "Filter": { "Prefix": "logs/" },
      "Expiration": { "Days": 30 }
    },
    {
      "ID": "expire-tmp",
      "Status": "Enabled",
      "Filter": { "Prefix": "tmp/" },
      "Expiration": { "Date": "2026-12-31T00:00:00Z" }
    }
  ]
}
```

**作用**：定义对象的过期规则（按天 `Days` 或按日期 `Date`），由 `internal/lifecycle` 周期扫描执行。
`Days <= 0` 且 `Date` 为空是非法规则（`ErrInvalidExpiration`）。

### E1. `.gos3.sys/gos3.log` —— 持久化进程日志

| 项 | 内容 |
|---|---|
| 路径 | `<data-dir-0>/.gos3.sys/gos3.log`（`internal/cli/cli.go:159`） |
| 写入者 | `openLogFile()` → `os.OpenFile(path, O_CREATE\|O_WRONLY\|O_APPEND, 0644)` |
| 格式 | `slog` TextHandler，与 stdout 同时输出（`io.MultiWriter`） |

**内容示例**（本仓库 `.data/d1/.gos3.sys/gos3.log` 真实行）：

```text
time=2026-12-07T08:29:25.253Z level=INFO msg="[gos3: format-init]" deployment=ecefa449-771e-42eb-b616-2f8fdf34fd99 drives=4 layout=63ae88179a12d7388a5f9d2a9d2efe0079a8fc5e82c63646562b6c86741d808f
time=2026-12-07T08:29:25.263Z level=INFO msg="[gos3: erasure-ready]" disks=4 data-shards=2 parity-shards=2 ids=local/0,local/1,local/2,local/3
```

**作用**：日志随 docker 卷保留，容器重建后仍可回查启动、格式化、纠删码就绪等关键事件。
打不开时退化为「只写 stdout」，不影响服务启动。

### E2. `.tmp/` —— 两阶段写临时文件

| 项 | 内容 |
|---|---|
| 路径 | FS 后端：`<root>/.tmp/put-*`、`complete-*`；纠删码后端：`<数据目录>/.tmp/part.<n>`、`<uploadDir>/.tmp/part.<n>.<dataID>` |
| 写入者 | `os.CreateTemp`（FS）/ `WriteFile` 到 `.tmp` 路径（纠删码） |
| 格式 | 与目标文件完全相同（提交时 rename，**不重新编码**） |

**作用**：所有写入的**提交前暂存区**。rename 是同文件系统内的原子操作，
因此「写 tmp → fsync → rename」构成标准的两阶段提交，保证不会读到半截文件。
磁盘上的残留 `.tmp` 文件说明上次进程在提交中途被杀，属于可安全清理的垃圾。

---

## 5. 权威性 / 冗余矩阵

| 文件 | 权威？ | 副本数 | 写 quorum | 丢了的后果 | 能否重建 |
|---|---|---|---|---|---|
| `.gos3.sys/format.json` | ✅ | 每盘 1 份，内容一致 | 多数派（写盘数 ≥ N/2+1） | 启动直接失败（`ErrInconsistent`），需人工介入 | 需重新格式化（盘身份会变） |
| `.meta/<bucket>/<object>.json` | ✅ | 纠删码后端 = 全部盘 | 写 quorum | 达读 quorum 仍可用；低于则对象不可见 | ❌ |
| `.data/.../part.<n>` | ✅ | 纠删码分片（data+parity） | 写 quorum | 达 data+parity 可解码；缺分片触发 heal | ❌ |
| `.multipart/...` | ✅（未完成上传） | 全部盘 | 写 quorum | 未完成的上传丢失（已完成对象不受影响） | ❌ |
| `.meta/<bucket>/.bucket.json` | ✅ | 全部盘 | 写 quorum | 回落为服务端默认版本控制状态 | ⚠️ 可回落 |
| `.meta/<bucket>/.lifecycle.json` | ✅ | 全部盘 | 写 quorum | 生命周期规则丢失（不再自动过期） | ❌ |
| `.iam/users.json` | ✅ | 每节点 1 份（节点间复制） | 单份原子写 | 该节点无法校验非 root 凭据 | ⚠️ 需重建 root |
| `.iam/policies.json` | ✅ | 每节点 1 份（节点间复制） | 单份原子写 | 授权判定失效（只剩 root） | ⚠️ |
| `.iam/revision` | ✅ | 每节点 1 份 | 单份原子写 | 复制时可能误判新旧（可由内容兜底推回 rev=1） | ✅ 可推算 |
| `.catalog/MANIFEST` | ❌ 派生 | 1 份（主数据目录） | — | 索引退化为「重建」 | ✅ 全量重建 |
| `.catalog/wal-*.wal` | ❌ 派生 | 1 份 | — | 未 apply 的索引事件丢失 → 对账补齐 | ✅ |
| `.catalog/snap-*.sst` | ❌ 派生 | 1 份 | — | 回退到更早的 WAL 重放 | ✅ |
| `.catalog/sst-*.sst` | ❌ 派生 | 1 份 | — | 索引重建 | ✅ |
| `.changelog/chg-*.log` | ❌ 派生 | 1 份 | — | 对账退回全量扫描（慢，不丢数据） | ✅ |
| `.gos3.sys/gos3.log` | ❌ 痕迹 | 1 份 | — | 只影响排障 | ✅ |
| `.gos3.sys/health-probe-*` | ❌ 痕迹 | 瞬时 | — | 无 | ✅ |
| `.tmp/*` | ❌ 痕迹 | 瞬时 | — | 无（可清理） | ✅ |

---

## 6. 运维速查：备份 / 迁移该带哪些文件

| 场景 | 必带 | 可丢（会自愈） | 可丢（有代价） |
|---|---|---|---|
| **整盘冷备** | `.meta/`、`.data/`、`.multipart/`、`.gos3.sys/format.json` | `.tmp/`、`health-probe-*` | `.catalog/`、`.changelog/`（重建变慢）、`gos3.log` |
| **换机迁移（保持盘身份）** | 上述 + `.iam/` | 同上 | 同上 |
| **只备份账号配置** | `.iam/users.json`、`.iam/policies.json`、`.iam/revision` | — | — |
| **重建索引** | `.meta/`、`.data/` | `.catalog/` 全部 | `.changelog/`（对账退化为全量） |

### 恢复时的三个坑（代码里已处理）

1. **`.tmp` 残留**：`gos3` 启动不主动清理 `.tmp`，需要运维定期清理（它们永远不会被读到）。
2. **`format.json` 的 `this` 与启动顺序不匹配**：会报 `ErrInconsistent: drive X holds uuid Y (slot Z), but is used at slot N`
   —— 说明 `-data-dirs` 顺序变了，**不要**直接改文件，应按原顺序启动。
3. **MANIFEST 的 `engine` 与 `-catalog-engine` 不一致**：会触发全量重建（不会丢数据，只是慢）。

---

## 7. 相关文档

| 文档 | 侧重 |
|---|---|
| `docs/internal-package-guide.md` | 各 Go 包的职责与关键函数 |
| `docs/catalog-architecture.md` | Catalog 索引的分层与数据流 |
| `docs/catalog-storage-engine.md` | LSM / B+ 树两种存储引擎的细节 |
| `docs/cluster-architecture.md` | 集群拓扑、format.json 布局、盘级文件表 |
| `docs/cluster-communication.md` | 节点间 gRPC 协议与 quorum 语义 |
| `README.md` | 启动参数与目录约定 |
