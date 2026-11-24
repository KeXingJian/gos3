# LSM（跳表）vs B+ 树 · 对照实验方法与合理性说明

> 对应实现：`internal/catalog`（`omap` 跳表 / `btreeMap` B+ 树封装）+
> `cmd/bench`（负载生成器）+ `scripts/run-bench-docker.sh` / `scripts/run-bench.sh`（编排）+
> `scripts/bench-stats.mjs`（统计汇总）。
>
> 本文回答两件事：**这次实验到底在比什么**，以及**为什么改造后的结论可以被采信**。

---

## 0. 一句话结论

本实验比较的是**元数据索引的内存有序表**（手写跳表 vs 封装 `tidwall/btree`），
不是「LSM 存储引擎 vs B+ 树存储引擎」——两边的 WAL、快照、MANIFEST、恢复、查询规划**完全共用**。
因此结论只能落在「内存有序结构对索引读写路径的影响」上，不能外推成「LSM 与 B+ 树的整体优劣」。

---

## 1. 单变量控制：改了什么、没改什么

```mermaid
flowchart TB
  subgraph 共用["两轮完全共用的代码（噪声隔离）"]
    WAL["段式 WAL<br/>组提交 + 段轮转"]
    SNAP["全量快照 + MANIFEST<br/>原子写入 / 截断"]
    REC["恢复：manifest → 快照 → WAL 重放"]
    Q["查询规划 / 分页 / SQL 子集"]
    ST["存储数据面<br/>纠删码 + sidecar 元数据"]
  end
  subgraph 变量["唯一变量：orderedMap 实现"]
    SL["omap<br/>手写跳表 p=1/2<br/>maxLevel=32"]
    BT["btreeMap<br/>tidwall/btree v2 Map<br/>NoPrefix=true"]
  end
  IFACE["orderedMap 接口<br/>Get / Upsert / Delete / Len / Seek"]
  SL --> IFACE
  BT --> IFACE
  IFACE --> IDX["memoryIndex<br/>主键 + 5 个二级索引"]
  IDX --> WAL
  IDX --> SNAP
  IDX --> Q
  SNAP --> REC
  IDX --> ST
```

| 位置 | 代码 | 说明 |
| --- | --- | --- |
| 接口定义 | `internal/catalog/ordered.go` | `Get/Upsert/Delete/Len/Seek` 五个方法 |
| 注入点 | `internal/catalog/engine.go` 的 `orderedMapFactory()` | `Engine == "btree"` 走 B+ 树，否则跳表 |
| 开关 | `-catalog-engine lsm\|btree` | 默认 `lsm` |

**行为等价性有三重保障**：

1. `TestBtreeMemoryIndexApplySearch`：同一批事件分别 apply 到两套索引，比对 `Len`、`Scanned`、文档顺序；
2. `TestSearchIndexFastPathPagination` / `TestSearchSizeIndexStillSorted`：分页顺序、慢路径重排语义一致；
3. 两轮实验的 `docs` 计数、`dropped=0`、查询 `scanned` 量级基本一致（见报告「主结果表」）。

---

## 2. 改造前的问题（为什么原实验不能下结论）

| # | 问题 | 证据 | 后果 |
| --- | --- | --- | --- |
| 1 | 索引在写路径上是**异步旁路** | `Indexed.PutObject` 先落盘返回，再 `enqueue`；队列 65536、实测峰值仅 63 | PUT 关键路径上根本没调用有序表，端到端写延迟差异**不可归因** |
| 2 | 数据自证漂移 | LSM 轮 seed 的 5s p50 从 19.4 ms 涨到 93.7 ms（4.8×）；同轮吞吐 3734→751 | 轮内漂移**大于**跨引擎差异（1.4×） |
| 3 | 固定顺序、单轮 | 脚本 `run_round lsm` / `run_round btree` 各一次 | 引擎效应与顺序/热缓存效应完全混淆，n=1 无统计意义 |
| 4 | 查询层稀释变量 | index 分支对**全部命中**物化 + `sort.Slice` + 每候选 `docPK()` 分配 | 一次查询扫 4 万条、排 4 万条，延迟由共用代码支配 |
| 5 | 慢路径从未触发 | `SnapDocs=1_000_000`，实测仅 6.8 万条；WAL 段 64 MB / 10 万条 | 快照、轮转、截断、恢复一次没跑到 |
| 6 | 不幂等 | `docker compose down` 不带 `-v`；本地版数据目录不清 | 第二轮带着上一轮 6.8 万 docs 起跑 |
| 7 | 桶不一致 | `run-bench.sh` 未设 `GOS3_INFLUX_BUCKET`，写入 `metrics`；看板只读 `metrics_lsm/metrics_btree` | 图表看不到数据 |
| 8 | 分位数被二次平均 | 看板对 `dur_p50_ms` 求 `mean()` | 得到「分位数的均值」，p99 严重失真 |
| 9 | 负载覆盖窄 | 只有 seed / put / query（5 类混合） | 点查、负查询、删除、覆盖写全未覆盖 |

---

## 3. 改造内容（逐项对应上表）

### 3.1 查询层：让有序结构真正决定扫描成本

`internal/catalog/query.go` 的 index 分支改为按「候选是否已按主键有序」分两条路径
（`candidates()` 现在返回 `(scan, iter, ordered)`）：

```mermaid
flowchart LR
  A[Filter] --> B{选索引}
  B -->|主键前缀 / contentType / meta / tag| C[有序候选]
  B -->|时间范围 / 大小分档| D[时间序或分档序候选]
  C --> E[Seek 定位<br/>顺序前进<br/>扫够 limit+1 即停]
  E --> F[直接出结果]
  D --> G[物化命中集]
  G --> H[按主键排序]
  H --> F
```

- 新增 `pkCompare(d, pk)`：按字段逐段比较、**不拼接主键切片**，语义等价于 `bytes.Compare(docPK(d), pk)`；
  由 `TestPkCompareMatchesDocPK` 全组合校验。
- 新增分段计时：`gos3_catalog` 增加 `op=search_scan` / `op=search_sort`，`scan_mode` 保留；
  这样「扫描花了多少」与「排序花了多少」可以分开看，不再混成一个数。
- `TestSearchIndexFastPathStopsEarly` 断言 1000 条命中、limit=10 时 `Scanned <= 11`，
  防止后续改动把早停退化成全量扫描。

### 3.2 引擎状态：补上写放大与空间占用

`catalog.Status` 新增 `diskBytes / snapBytes / snapshots / heapBytes / pendingWal / sinceSnapUp / engine`，
并由 server 侧 gauge 上报（`disk_bytes`、`snap_bytes`、`snapshots`、`heap_bytes`、`pending_wal`、`since_snap`）。

两套引擎共用持久化代码，所以 **磁盘字节几乎只由文档数决定**：它的用途是校验
「两轮数据规模是否可比」，而不是证明结构优劣。真正反映有序结构内存开销的是堆内存，
但 heap 受 GC 时机影响，只能作量级参考。

### 3.3 快照路径可触发

新增 `-catalog-snap-docs`（默认 1,000,000，保持生产行为不变）。
实验中设为 20000，使 5 万条 seed 期间快照轮转、WAL 截断真正跑到；
报告里 `snapshots > 0` 即为该路径已覆盖的证据。

### 3.4 指标分辨率

`internal/metrics` 的直方图桶在亚毫秒段加密（`0.0025 … 0.05` 之间增加到 11 个边界）。
原来的 `[0.025, 0.05]` 一个桶横跨 2 倍，两侧 apply 都落在同一桶，
报出的 0.0398 vs 0.0328 只是桶内插值，不构成测量。

同时修掉一个静默失败：`Flusher.Logf` 为 `nil` 时写失败完全无声，
现在 server 侧会把 flush 失败打到 WARN 日志。

### 3.5 负载：补三类对有序结构敏感的负载

`cmd/bench`：

- 查询按 `qtype` 分组打 tag：`content_type / size_range / time_range / prefix / pointget / negative / sql`；
  原来五类查询成本差一个数量级却共用一个 `op=query` 分位数。
- 新增 `pointget`（主键等值定位）与 `negative`（命中为空的负查询，看 Seek 定位与早停）。
- 新增 `delete` 阶段（并发删除已 seed 的对象）：删除要摘主键 + 摘 4 个二级索引 + `promoteLatest` 范围扫，
  是两套结构差异最大的操作。
- 管理端 `search` 补 `key=` 等值参数（点查走主键前缀，不再靠 prefix 近似）。

### 3.6 编排：多轮交替 + 冷启动 + 结果落盘

```mermaid
flowchart TD
  A[开始] --> B[构建镜像]
  B --> C{轮次 i = 1..N<br/>顺序 ABBA}
  C --> D[删除本引擎数据卷<br/>冷启动]
  D --> E[启动 server<br/>-catalog-engine=lsm/btree<br/>-catalog-snap-docs=20000]
  E --> F[seed 灌库]
  F --> G[put / query / delete]
  G --> H[GET catalog/status<br/>docs/disk/heap]
  H --> I[停本轮服务<br/>保留 InfluxDB 指标卷]
  I --> C
  C -->|N 轮结束| J[按 run-id + round 分组]
  J --> K[中位数 / IQR / Mann-Whitney U]
  K --> L[report.md]
```

关键点：

- **ABBA 交替**：`lsm, btree, btree, lsm, …`，让「先跑/后跑」的位置因素在两引擎间均衡；
  报告第二节直接对比奇数轮 vs 偶数轮，量化位置效应。
- **冷启动**：每轮前删本引擎数据卷（`gos3-bench_bench-<engine>-data`），保留 InfluxDB 指标卷。
- **round tag**：`<run-id>-r<i>`，写入 InfluxDB 与 bench 客户端；统计脚本按 `--run-id` 过滤，
  避免历史批次的数据混进同一轮（混批会把「一轮」的时间跨度拉长，吞吐被算成几十分之一）。
- **资源限额**：server 4 CPU / 2G，bench 2 CPU / 1G，InfluxDB 1 CPU / 512M，避免压测端与指标库抢核。
- **结果落盘**：`bench-results/<timestamp>/`（docker）或 `bench-results-local/<timestamp>/`（本地），
  含 `plan.txt`、逐轮日志、`report.md`。

### 3.7 统计：从「看两条曲线」到「可证伪的检验」

`scripts/bench-stats.mjs`（仅用 Node 内置能力，无第三方依赖）：

| 步骤 | 做法 | 为什么 |
| --- | --- | --- |
| 每轮吞吐 | Σ`count` ÷ 本轮时间跨度 | `count` 是每个 flush 间隔的增量，求和即总量 |
| 每轮平均延迟 | Σ`dur_sum_ms` ÷ Σ`count` | 精确均值；避免「分位数再求平均」 |
| 跨轮汇总 | 中位数 + IQR | 小样本抗离群点，并给出离散度 |
| 显著性 | Mann-Whitney U（双侧） | 不假设正态；组合数 ≤ 50 万时**精确枚举**（含 ties），否则带并列校正的正态近似 |
| 判读 | 同时要求 `p < 0.05` **且** 效应量 > IQR | 防止把环境漂移读成引擎优势 |
| 位置效应 | 同引擎奇数轮 vs 偶数轮 | 检查 ABBA 是否把顺序偏差摊平 |
| 数据充分性 | 无 round tag / 轮次不足 / 单引擎 | 显式告警，避免单轮数据被当成结论 |

自检：`node scripts/bench-stats.mjs --selftest`（MWU 与中位数/IQR 的已知答案）。

---

## 4. 实验矩阵（建议写进论文）

| 维度 | 取值 | 目的 |
| --- | --- | --- |
| 引擎 | `lsm`（跳表）/ `btree` | 唯一变量 |
| 轮次 | 4（ABBA），可扩到 6/8 | 统计检验 |
| 对象数 | 5 万 / 20 万 | 观察结构规模效应 |
| 并发 | 1 / 16 / 64 | 区分单线程结构成本与锁竞争 |
| 负载 | seed、put、query（7 类）、delete | 覆盖写/读/删 |
| 快照阈值 | 2 万 | 让 LSM 慢路径真正跑到 |

**主证据必须是进程内微基准**（同进程、同数据、纳秒分辨率、可跑 `benchstat`）：

```bash
go test ./internal/catalog -run '^$' \
  -bench 'BenchmarkOrderedMap|BenchmarkIndex' -benchmem -count=10 \
  | tee bench.txt
benchstat bench.txt
```

覆盖：`Upsert`（顺序/随机）、`Get`、`SeekScan`、`Delete`、
`IndexApply`、`IndexSearch`（命中）、`IndexSearchMiss`（负查）、`IndexSearchTimeRange`（慢路径）、`IndexDelete`。

docker 端到端只作为**辅助证据**：回答「这个差异在真实请求链路里被放大还是稀释」。

---

## 5. 结论该怎么写（安全表述模板）

> 在单机容器环境（5 万对象、16 并发、30 s、对象 1 KB–64 KB、ABBA 交替 4 轮）下，
> 将元数据索引的内存有序表由手写跳表替换为 `tidwall/btree` 封装后：
> ① 功能等价（apply/search 结果逐条一致，两轮 `dropped=0`，`docs` 差异 < 3%）；
> ② 进程内微基准显示 orderedMap 单点写/定位存在 X% 差异（`benchstat` 给出 p 值）；
> ③ 端到端 PUT 差异不显著（p = …，效应量 < IQR），**原因是索引写入为异步旁路，
>    不进入 PUT 关键路径**——这一点本身即为「write-behind 索引的写放大代价」的实证；
> ④ 索引查询延迟主要由查询层的扫描与排序决定，快路径改造后 `scanned` 降至 limit+1，
>    结构差异才开始体现在 `search_scan` 分段计时上；
> ⑤ 快照轮转（`snapshots > 0`）在各轮均被触发，WAL 截断与恢复路径已覆盖。

**不要写**：

- ❌「LSM 写吞吐比 B+ 树低 N%」——索引不在写路径。
- ❌「B+ 树写性能优于 LSM，与理论相反」——先看位置效应表，很可能是环境漂移。
- ❌「本实验验证了 LSM 顺序写优势」——没有多层 SSTable、没有 compaction，
  顺序写优势的载体（归并）在本实现中不存在。

---

## 6. 复现命令

```bash
# docker 版（推荐，正式数据）
ROUNDS=6 ./scripts/run-bench-docker.sh

# 本地版（快速迭代，复用同一个 InfluxDB 容器）
ROUNDS=4 ./scripts/run-bench.sh

# 只重算统计（不重跑实验）
node scripts/bench-stats.mjs --run-id <run-id> --out report.md

# 进程内微基准
go test ./internal/catalog -run '^$' -bench 'BenchmarkOrderedMap|BenchmarkIndex' \
  -benchmem -count=10 | tee bench.txt && benchstat bench.txt
```

---

## 7. 遗留限制（必须写进论文「局限性」）

1. 本实现是**退化 LSM**（单层全量快照），无多层 SSTable 与 compaction，
   因此不能代表完整 LSM 的读放大/写放大特性；
2. **适配层开销会伪装成数据结构差异**（本次踩过，已修）：`btreeMap.Seek` 最初用
   `iter.Pull2` 把 push 式 `iter.Seq2` 拉成游标，每个迭代器一个 goroutine + channel，
   实测单次定位 1.2 µs / 9 次分配，把 B+ 树本身 0.06 µs 的定位成本完全盖住；
   中途改成 `IndexOf`+`LookupAt` 按下标步进，又变成「每前进一条一次 O(log n)」，
   5 万条顺序扫比跳表慢 44%。现为「首元素 `Seek` 定位 + 按窗（128 条）`Ascend` 续取」：
   定位 O(log n)、消费 O(1)/条、无 goroutine，与真实 B+ 树叶级游标同构。
   论文中应写明：**跨实现的比较必须先把适配层拉到同一成本量级**，否则测的是包装而不是结构；
3. `tidwall/btree` v2 准确说是 counting **B-tree**（值不只在叶子），
   与教科书 B+ 树有差异，论文中应写明；
4. 容器环境的绝对延迟受宿主 IO 与 Docker Desktop 影响，**只应比较同一批次内的相对差异**；
5. 索引为节点本地、异步旁路，本次未测多节点 reconcile 期间的查询退化。

---

## 8. 怎么开启对照测试（三种入口）

### 8.1 一分钟冒烟（验证链路通不通）

```bash
# 前置：docker 可用（InfluxDB 用容器，gos3 用本机二进制）
ROUNDS=2 COUNT=500 CONCURRENCY=4 DURATION=5s SNAP_DOCS=200 \
  ./scripts/run-bench.sh
```

看三件事：`== round … engine=lsm/btree` 各出现一次、每轮 `errors=0`、
末尾 `报告已写入 bench-results-local/<ts>/report.md`。

### 8.2 进程内微基准（论文主证据，最先跑这个）

```bash
# WSL：用 Windows 版 Go
make bench-unit GO=/mnt/d/.jdks/go1.27.1/bin/go.exe
# 或在 Windows 终端直接
go test ./internal/catalog -run '^$' -bench 'BenchmarkOrderedMap|BenchmarkIndex' -benchmem -count=10 | tee bench.txt
```

产出 `bench.txt`，是「跳表 vs B+ 树」最干净的数字来源（纳秒分辨率、可做显著性检验）。

### 8.3 正式数据（docker 编排，ABBA 多轮）

```bash
# 首次或代码有改动：先构建镜像
docker compose -f docker-compose-bench.yaml --profile lsm --profile btree build

# 每次跑实验：复用镜像，4 轮 ABBA
ROUNDS=4 BENCH_COUNT=5000 BENCH_CONCURRENCY=8 BENCH_DURATION=10s \
  ./scripts/run-bench-docker.sh

# 想跑到显著（每引擎 ≥4 轮 / 共 8 轮）
ROUNDS=8 BENCH_COUNT=50000 BENCH_CONCURRENCY=16 BENCH_DURATION=30s \
  ./scripts/run-bench-docker.sh
```

> 若构建报 `failed to update builder last activity time: permission denied`，
> 用工作区里的 docker 配置目录绕过：
> `DOCKER_CONFIG=$PWD/.docker-build-config docker compose -f docker-compose-bench.yaml build`

### 8.4 只重算统计 / 不看图直接出结论

```bash
node scripts/bench-stats.mjs --run-id <run-id> --out report.md
node scripts/bench-stats.mjs --selftest    # 统计实现自检
```

### 8.5 关键环境变量

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `ROUNDS` | 4 | 总轮次，顺序按 ABBA 自动排；**每引擎样本数 = ROUNDS/2** |
| `BENCH_COUNT` / `COUNT` | 50000 / 50000 | 每轮 seed 对象数 |
| `BENCH_CONCURRENCY` / `CONCURRENCY` | 16 / 16 | 每阶段并发 |
| `BENCH_DURATION` / `DURATION` | 30s / 30s | put/query/delete 时长 |
| `BENCH_PHASE` / `PHASE` | seed,put,query,delete | 阶段列表 |
| `BENCH_SNAP_DOCS` / `SNAP_DOCS` | 20000 / 20000 | 快照触发阈值（调小才能跑到轮转） |
| `SKIP_BUILD` | 0 | `1` = 复用已有镜像 |

### 8.6 判读门槛（别急着下结论）

- 每引擎 ≥ 4 轮才能让 MWU 的最小可达 p 降到 0.05 以下；
- 报告里第二节「位置效应」若同量级于跨引擎差异 → 数据只能说「无法区分」；
- 论文里请引用 `docs/lsm-vs-btree-experiment-report.md` 的表述模板。
