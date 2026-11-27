# gos3 · 元数据存储引擎：引擎级对照（LSM vs B+ 树）

> 对应实现：`internal/catalog`
>   - `backend.go` —— 引擎抽象（`kvStore`）：**对照实验的唯一自变量**
>   - `lsm_store.go` —— LSM 后端：跳表 memtable + 多层 SSTable + compaction + 布隆过滤器
>   - `btree_store.go` —— B+ 树后端：页式磁盘树 + 页缓存 + checkpoint
>   - `bloom.go` —— 布隆过滤器
>   - `engine_equivalence_test.go` —— **行为等价性验证**（对照实验的前提）
>   - `bench_test.go` —— 引擎级微基准
>
> 复现命令见文末 §6。

---

## 0. 一句话结论：这次比的是什么

**比的是完整存储引擎，不是内存表。**

| | 旧版（已删除） | 本版 |
|---|---|---|
| 比较对象 | 内存有序表的两个实现（跳表 vs `tidwall/btree`） | **完整存储引擎**（LSM vs B+ 树） |
| 自变量位置 | `orderedMap` 接口的工厂 | `kvStore` 接口的工厂 |
| LSM 侧 | 只有 memtable | memtable + WAL + **多层 SSTable** + **compaction** + **布隆过滤器** + 块索引 |
| B+ 树侧 | 只有一个内存 B 树 | **页式磁盘树** + **页缓存** + **checkpoint** + 页分裂 |
| 结论适用范围 | 「内存有序结构对索引读写路径的影响」 | 「两种存储引擎结构在元数据负载下的差异」 |

旧版的问题（`docs/lsm-vs-btree-experiment.md` 与 `...-report.md` 已删除）：
两边**共用同一份 WAL、快照、恢复、查询规划**，只在内存表实现上不同 ——
那测的是「数据结构」，不是「存储引擎」，标题里的「LSM vs B+ 树」属于过度承诺。

---

## 1. 自变量：kvStore 抽象

```mermaid
flowchart TB
    subgraph LOGIC["逻辑索引层（两引擎共用）"]
        IX["memoryIndex<br/>主键 + 5 个二级索引<br/>apply / clearLatest / promoteLatest"]
        Q["query.go 查询规划<br/>选索引 / 分页 / SQL 子集"]
        W["wal.go 段式 WAL<br/>组提交 fsync / 段轮转 / 幂等重放"]
    end
    subgraph VAR["唯一自变量：物理存储后端"]
        LSM["LSM 后端<br/>跳表 memtable<br/>多层 SSTable + compaction<br/>块索引 + 布隆过滤器<br/>墓碑删除"]
        BT["B+ 树后端<br/>页链 + 页目录<br/>页缓存(LRU) + checkpoint<br/>页分裂 / 物理删除"]
    end
    IX --> LSM
    IX --> BT
    LSM -.-> W
    BT -.-> W
    Q --> IX
```

`kvStore` 接口（`backend.go`）只有 6 个方法：

```go
type kvStore interface {
    ks(ks Keyspace) ksHandle   // 取某个键空间的操作句柄
    Flush() ([]string, error)   // 内存态落盘，返回文件清单
    Recover(files []string) error
    Reset(gen uint64) error
    Close() error
    Stats() StoreStats
}
```

**为什么逻辑层与物理层要分开**：
`memoryIndex` 只知道「一个 Doc 落在哪些键空间、每个键空间的键如何编码」，
不知道「这些键在磁盘上怎么排」。于是两套引擎共用同一套
apply 语义、查询规划、分页游标、SQL 子集 —— 性能差异可以**直接归因到存储引擎结构**。

### 键空间（Keyspace）

逻辑索引有 6 个键空间：主键 + contentType / 时间 / 大小分档 / tag / user-meta。
物理键 = `键空间字节 + 逻辑键`，于是同一键空间的键在物理序上是**连续区间**，
两个后端都能「按键空间定位起点 + 遇到边界即停」。

---

## 2. LSM 后端

### 2.1 结构

```mermaid
flowchart LR
    M["memtable<br/>跳表（每键空间一个）"] -->|"flush"| L0["L0 SSTable<br/>不可变有序文件"]
    L0 -->|"size-tiered compaction"| L1["L1 SSTable"]
    L1 --> L2["L2 ..."]
    L0 -.-> BF["块索引 + 布隆过滤器<br/>（常驻内存）"]
```

- **memtable**：跳表（`omap.go`），每个键空间一个。
- **SSTable**：不可变有序文件，格式为
  `[记录区][布隆段][块索引段][footer]`，
  footer 含 `entries / ks / 各段偏移 / crc32(Castagnoli)`。
- **块索引**：每块的首键 + 偏移 + 长度，常驻内存；点查按块索引二分定位，
  只读命中的那一块。**这是写路径性能的关键**（见 §5.1）。
- **布隆过滤器**：每个 SSTable 一份，覆盖该文件全部键。
  点查先问过滤器，判定「一定不存在」就跳过整个文件的磁盘查找。
- **compaction**：size-tiered，层文件数超阈值时同层合并到下一层。
  **必须按键空间分组**（不同键空间的文件不能混在一个文件里）。
- **墓碑**：删除写墓碑而非物理删除 —— 被删的键可能仍存在于更旧的 SSTable 里，
  不写墓碑就会「复活」。

### 2.2 布隆过滤器（任务书要求 ④）

`bloom.go`：标准布隆过滤器，m 位位图 + k 个哈希（双重哈希派生）。
每键 10 位、k=7 时误判率约 1%。

> **关键正确性约束**：布隆过滤器必须覆盖文件的**全部**键，
> 不能只放块首键 —— 只放块首键会让同块内的其他键被误判为「不存在」，
> 造成点查**静默丢数据**（布隆只能假阳性，假阴性是 bug）。
>
> 这个坑在本项目真实发生过：早期版本只把块首键放进过滤器，
> 结果点查随机丢记录，且只在数据量大到跨块时才暴露。

过滤器只用于**跳过**，不用于直接返回命中，保证不丢结果。

---

## 3. B+ 树后端

### 3.1 结构：页链 + 页目录

```mermaid
flowchart LR
    D["页目录（常驻内存）<br/>边界键 → 页号"] --> P1["page 1"]
    D --> P2["page 2"]
    D --> P3["page 3"]
    P1 --> P2 --> P3
    P1 -.->|"页缓存 LRU<br/>超出即写回磁盘"| F[("btree.page")]
```

- **页**：4KB 定长页，格式 `[header][slot array][records...]`，
  页内记录按键升序，页内二分查找。
- **页链**：所有键按字节序排成一条链，页与页之间**区间不重叠**。
- **页目录**：每页的首键 + 页号，常驻内存（真实数据库的「索引页」角色），
  用于 O(log N) 定位起始页。
- **页缓存**：固定页数的 LRU 缓存，脏页淘汰时写回磁盘。
- **checkpoint**：记录页目录（边界键 + 页号）+ 已刷盘状态，恢复时据此重建页链。

### 3.2 为什么不用「内部页 + 孩子指针」的经典 B+ 树

经典 B+ 树要求父页手工维护 `keys[i] ↔ children[i]` 的对应关系。
这套不变式在分裂/插入时**极易错位**：一旦错位，下降路径就会走到错误的子树，
表现为「键随机丢失」—— 极难定位，普通功能测试也发现不了。

> 这个坑在本项目真实发生过：开发过程中先后出现过
> 「分隔键插错下标」「children 顺序被反转」「分裂后新页挂不回树上」
> 三类失配，均表现为随机丢键。

本实现改用**区间制**：每个叶子页覆盖一段连续键区间，
内部层的区间起点由**子页的实际首键派生**，而不是父页手工维护。
查找沿区间二分下降，键落在哪一页**唯一确定，不可能走错**。

代价：查找路径比经典 B+ 树多一次「读子页首键」的间接，
换来的是不变式只有一条（区间不重叠），且可被测试直接断言。

### 3.3 分裂必须按字节中点

页满时按**字节数的一半**切分，而不是「刚好超过上限的位置」。
后者会让右半几乎为空（每次分裂只搬走 1~2 条），产生大量碎页 ——
既浪费空间，也让页内二分退化成近似线性扫描。

> 这个坑也真实发生过：按上限位置切分时，20000 条数据产生了 2616 个页
> （其中 1224 个只有 1 条键）；改成按中点切分后，同样的数据只需 785 个页，
> **零个单键页**。

---

## 4. 行为等价性：对照实验的前提

`engine_equivalence_test.go` 是本实验的**科学前提**：
只有「同样的事件序列 apply 到两套引擎，得到的索引状态逐条一致」，
性能差异才能归因到存储引擎结构本身，而不是功能差异。

| 测试 | 验证内容 |
|---|---|
| `TestEngineEquivalenceApplyAndSearch` | 主键索引的内容与**顺序**逐条一致 |
| `TestEngineEquivalenceAfterFlush` | **刷盘 + 重新加载**后仍一致（恢复路径正确性） |
| `TestEngineEquivalenceDelete` | 删除后仍一致（墓碑 vs 物理删除的语义差异被抹平） |
| `TestEngineEquivalenceSecondaryIndex` | 5 个二级索引键空间逐条一致 |
| `TestEngineEquivalenceSearchResults` | 同一组查询（含分页、tag、meta、size、contentType）返回结果一致 |

> 这套测试在开发中抓出了多个真实缺陷：布隆过滤器漏收块内键、
> `Seq` 未持久化导致 `promoteLatest` 失效、`IsLatest` 变更只更新主键索引
> 而二级索引仍是旧指针（磁盘后端读回的是解码副本）等等。
> **没有等价性测试，这些缺陷会伪装成「性能差异」，让实验结论完全失真。**

---

## 5. 性能：写路径上的关键优化

### 5.1 LSM 点查必须用块索引二分

早期实现里，SSTable 迭代器从**第 0 块**开始逐块扫过去，
等于每次 Seek 都把整个文件读一遍。而写路径上每次 apply 都会
`clearLatest`（把同 key 的旧版本置为非最新）→ 触发一次 Seek。

实测（5000 条索引，200 次 clearLatest）：

| 实现 | 耗时 |
|---|---|
| 从第 0 块线性扫 | 1402 ms |
| 用块索引二分定位 | **11.5 ms**（122× 提速） |

### 5.2 页字节数必须增量维护

`pageBytesUsed()` 若每次插入都重算整页，是 O(页内键数)，
整体退化成 O(n²) —— 几万条数据就能让基准跑到分钟级。
改为增量维护（`btreePage.bytes`）后单次插入降到常数级。

---

## 6. 微基准

```bash
# 进程内微基准（论文主证据：同进程、同数据、纳秒分辨率）
go test ./internal/catalog -run '^$' -bench 'BenchmarkEngine' -benchmem -count=10 \
    | tee engine_bench.txt
benchstat -row .name -col .name engine_bench.txt
```

覆盖的基准：

| 基准 | 考察 |
|---|---|
| `BenchmarkEngineApply` | 写路径：一次写 = 主键 + 5 个二级索引 |
| `BenchmarkEnginePointGet` | 点查（命中） |
| `BenchmarkEnginePointGetMiss` | **负查询**（布隆过滤器的主战场） |
| `BenchmarkEngineScan` | 范围扫描（连续取 100 条） |
| `BenchmarkEngineFlush` | 刷盘（写放大的直接体现） |
| `BenchmarkEngineWriteAmp` | 每文档落盘字节数 / compaction 次数 |
| `BenchmarkEngineDelete` | 删除路径（墓碑 vs 物理删除） |
| `BenchmarkEngineRecovery` | 从磁盘恢复可查询状态 |
| `BenchmarkEngineSearch` / `SearchMiss` | 完整查询路径 |
| `BenchmarkEngineRandomWrite` | 随机写（覆盖写已存在的键） |

### 6.1 一次实测（参考值，非最终论文数据）

环境：AMD Ryzen 5 5500U / go1.27.1 windows-amd64，`-benchtime=100x`。

| 基准 | LSM | B+ 树 | 比值 | 备注 |
|---|---:|---:|---:|---|
| `Apply`（写路径） | 9.9 µs | 40.0 µs | **0.25×** | B+ 树更慢：页内插入要搬移记录 |
| `PointGet`（点查命中） | 32.5 µs | 9.2 µs | **3.5×** | LSM 需跨 memtable+SSTable；B+ 树页缓存命中 |
| `PointGetMiss`（负查询） | **0.93 µs** | 2.5 µs | **0.38×** | LSM 胜出：**布隆过滤器直接跳过整个文件** |
| `Scan`（取 100 条） | 2.71 ms | 9.6 µs | **282×** | LSM 每次扫描重建归并迭代器并读块 |
| `Flush`（刷盘） | 348 ms | 112 ms | 0.32× | LSM 含 compaction 重复写 |

> **这些数字是「当前实现」的，不是「LSM 与 B+ 树理论优劣」的结论**。
> 论文必须写明：LSM 的扫描项差距主要来自「每次查询重建归并迭代器 + 块读」的实现细节，
> 真实 LSM 用块缓存与 SSTable 迭代器复用可以显著改善；
> B+ 树的点查优势部分来自页缓存命中，取决于缓存大小与工作集。
> 正式结论需用 `-count=10` + `benchstat` 做显著性检验，并用 docker ABBA 多轮端到端复核。

---

## 7. 与任务书的对应

| 任务书要求（李哲部分） | 实现 | 状态 |
|---|---|---|
| ① 基于跳表实现有序内存表 | `omap.go` + `lsm_store.go` 的 memtable | ✅ |
| ② 内存表刷盘：达阈值序列化为快照并原子落盘 | `lsm_store.go` 的 `flushKeyspace` + `snapshot.go` | ✅ |
| ③ 快照轮转协议 | `engine.go` 的 `snapshotLocked`（封口 → 刷盘 → 截断 WAL → 原子写 MANIFEST） | ✅ |
| ④ 布隆过滤器 | `bloom.go`（每 SSTable 一份，覆盖全部键） | ✅ |
| ⑤ 性能测试 p50/p95/p99 | `internal/metrics` + `bench_test.go` + `cmd/bench` | ✅ |
| **额外（本次新增）** | **B+ 树后端**（页式磁盘树 + 页缓存 + checkpoint） | ✅ |

---

## 8. 已知限制（论文「局限性」必须写）

1. **B+ 树后端是页链而非多层 B+ 树**：保留了页式存储、页缓存、
   原地更新、checkpoint 这些「SQL 路线」的核心特征，
   但没有实现多级内部页，因此树高与查找代价与经典 B+ 树不同。
   论文中必须写明，不能声称「实现了 InnoDB 式的 B+ 树」。
2. **B+ 树后端无页合并**：只有分裂没有合并，删除多时空间不会回收。
3. **LSM 后端的 compaction 是 size-tiered**：未实现 leveled，
   也未实现多线程 compaction。
4. **布隆过滤器只在 LSM 后端**：B+ 树后端靠页内二分，无需额外过滤器，
   这是两种结构的固有差异，不是不公平。
5. **单节点**：两套后端都是节点本地的，未测多节点 reconcile 期间的查询退化。
6. **未测崩溃窗口**：WAL 与后端文件的一致性边界只做了逻辑验证
   （等价性测试），未做故障注入。
