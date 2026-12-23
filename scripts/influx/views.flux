// gos3 LSM vs B+ 树对照实验 —— InfluxDB 视图（Flux 查询集）
//
// 用法：
//   - 自动：scripts/influx/apply-dashboard.sh（compose 的 influx-init 服务 / run-bench*.sh 会调用）
//     幂等导入 dashboard.json；打开 http://127.0.0.1:8086（admin / admin123456）
//     → Dashboards → `gos3 LSM vs B+ Tree` 即可看全部 11 张图。
//   - 手动：在 Data Explorer 里**一次只粘一段**（下面每个 union(...) 到 yield 是一段，
//     整份文件含多个 yield，不能直接作为一个 cell 的查询）；并确认右上角时间范围覆盖实验时间
//     （例如实验刚跑完选 Last 1 hour；只跑 seed 阶段时 op=put/query 的图为空属正常）。
//   - Flux 中 count/aggregateWindow(sum) 结果是 uint，与浮点数运算前需 float(v: r.count)。
//
// 说明：手写 B+ 树已替换为外部 PostgreSQL（服务端 engine tag 为 pg），
// 为兼容已有看板/统计脚本，仍写入 metrics_btree bucket；比较主口径看视图 12
//（catalog_backend 服务端执行时间，已排除 client/socket 传输等待）。
//
// 实验数据分两个 bucket：metrics_lsm / metrics_btree（由
// scripts/influx/init-buckets.sh 创建）。视图用 union 合并两桶，
// 靠 engine tag 区分（gos3 server / bench 上报时已带 engine=lsm|btree），
// 靠 round tag 区分同一引擎的多次重复（r1/r2/...，多轮交替实验用）。
//
// 数据模型（由 internal/metrics 上报，flush 间隔 5s）：
//   gos3_http      tags: engine, round, op(put_object|catalog_search|catalog_sql|catalog_stats)
//                  fields: count, dur_p50/p95/p99_ms, bytes, errors
//   gos3_catalog   tags: engine, round, op(apply|search|search_scan|search_sort), scan_mode(index|bucket|full)
//                  fields: count, dur_p50/95/99_ms, scanned, returned
//                  gauge : docs, applied_seq, gen, dropped, queue_len, queue_cap,
//                          disk_bytes, snap_bytes, snapshots, heap_bytes, pending_wal, since_snap
//   bench_client   tags: engine, round, op(seed|put|query|delete), qtype(仅 op=query:
//                        content_type|size_range|time_range|prefix|pointget|negative|sql)
//                  fields: count, dur_p50/p95/p99_ms, bytes, errors
//
// 三条统计纪律（改造前踩过的坑）：
//   1) count 是「每个 flush 间隔内的增量」，吞吐图必须 aggregateWindow(sum) 后再算速率；
//   2) **不要**对 dur_p*_ms 再求 mean —— 那是「分位数的均值」，不是总体分位数。
//      要对比延迟请用 sum(dur_sum_ms)/sum(count)（精确均值），或交给
//      scripts/bench-stats.mjs 做跨轮中位数 + IQR + Mann-Whitney U；
//   3) 同一引擎的多轮数据要用 round 分组，先看轮间离散度，再谈引擎差异。

// ─────────────────────────────────────────────────────────────
// 视图 1 · PUT 吞吐（对象上传 ops / 秒，按 engine 对比）
// ─────────────────────────────────────────────────────────────
union(tables: [
  from(bucket: "metrics_lsm") |> range(start: v.timeRangeStart, stop: v.timeRangeStop),
  from(bucket: "metrics_btree") |> range(start: v.timeRangeStart, stop: v.timeRangeStop),
])
  |> filter(fn: (r) => r._measurement == "bench_client")
  |> filter(fn: (r) => r._field == "count" and r.op == "put")
  |> aggregateWindow(every: 5s, fn: sum, createEmpty: false)
  |> map(fn: (r) => ({r with _value: float(v: r._value) / 5.0}))
  |> group(columns: ["engine"])
  |> yield(name: "put_ops_per_sec")

// ─────────────────────────────────────────────────────────────
// 视图 2 · PUT 平均延迟（ms，按 engine 对比）
//   用 dur_sum_ms / count 求精确均值，而不是对 p50/p95/p99 再求平均。
// ─────────────────────────────────────────────────────────────
union(tables: [
  from(bucket: "metrics_lsm") |> range(start: v.timeRangeStart, stop: v.timeRangeStop),
  from(bucket: "metrics_btree") |> range(start: v.timeRangeStart, stop: v.timeRangeStop),
])
  |> filter(fn: (r) => r._measurement == "bench_client" and r.op == "put")
  |> filter(fn: (r) => r._field == "count" or r._field == "dur_sum_ms")
  |> pivot(rowKey: ["_time"], columnKey: ["_field"], valueColumn: "_value")
  |> map(fn: (r) => ({r with _field: "mean_ms", _value: r.dur_sum_ms / float(v: r.count)}))
  |> group(columns: ["engine"])
  |> yield(name: "put_mean_latency")

// ─────────────────────────────────────────────────────────────
// 视图 3 · 查询吞吐，按 qtype 拆分（哪类查询在主导成本）
// ─────────────────────────────────────────────────────────────
union(tables: [
  from(bucket: "metrics_lsm") |> range(start: v.timeRangeStart, stop: v.timeRangeStop),
  from(bucket: "metrics_btree") |> range(start: v.timeRangeStart, stop: v.timeRangeStop),
])
  |> filter(fn: (r) => r._measurement == "bench_client")
  |> filter(fn: (r) => r._field == "count" and r.op == "query")
  |> aggregateWindow(every: 10s, fn: sum, createEmpty: false)
  |> group(columns: ["engine", "qtype"])
  |> yield(name: "query_ops_by_qtype")

// ─────────────────────────────────────────────────────────────
// 视图 4 · 查询平均延迟，按 qtype 拆分
//   pointget / negative 是对「有序结构定位能力」最敏感的两类。
// ─────────────────────────────────────────────────────────────
union(tables: [
  from(bucket: "metrics_lsm") |> range(start: v.timeRangeStart, stop: v.timeRangeStop),
  from(bucket: "metrics_btree") |> range(start: v.timeRangeStart, stop: v.timeRangeStop),
])
  |> filter(fn: (r) => r._measurement == "bench_client" and r.op == "query")
  |> filter(fn: (r) => r._field == "count" or r._field == "dur_sum_ms")
  |> pivot(rowKey: ["_time"], columnKey: ["_field"], valueColumn: "_value")
  |> map(fn: (r) => ({r with _field: "mean_ms", _value: r.dur_sum_ms / float(v: r.count)}))
  |> group(columns: ["engine", "qtype"])
  |> yield(name: "query_mean_latency_by_qtype")

// ─────────────────────────────────────────────────────────────
// 视图 5 · 索引 apply 延迟（唯一进入引擎写路径的环节）
//   注意：apply 是 write-behind 异步执行，它的差异**不会**直接体现在 PUT 延迟上。
// ─────────────────────────────────────────────────────────────
union(tables: [
  from(bucket: "metrics_lsm") |> range(start: v.timeRangeStart, stop: v.timeRangeStop),
  from(bucket: "metrics_btree") |> range(start: v.timeRangeStart, stop: v.timeRangeStop),
])
  |> filter(fn: (r) => r._measurement == "gos3_catalog" and r.op == "apply")
  |> filter(fn: (r) => r._field == "count" or r._field == "dur_sum_ms")
  |> pivot(rowKey: ["_time"], columnKey: ["_field"], valueColumn: "_value")
  |> map(fn: (r) => ({r with _field: "mean_ms", _value: r.dur_sum_ms / float(v: r.count)}))
  |> group(columns: ["engine"])
  |> yield(name: "index_apply_mean_ms")

// ─────────────────────────────────────────────────────────────
// 视图 6 · 索引扫描延迟，按 scan_mode 拆分（index / bucket / full）
//   改造后 index 分支走「Seek + 顺序前进 + 扫够即停」的 ordered 快路径。
// ─────────────────────────────────────────────────────────────
union(tables: [
  from(bucket: "metrics_lsm") |> range(start: v.timeRangeStart, stop: v.timeRangeStop),
  from(bucket: "metrics_btree") |> range(start: v.timeRangeStart, stop: v.timeRangeStop),
])
  |> filter(fn: (r) => r._measurement == "gos3_catalog" and r.op == "search_scan")
  |> filter(fn: (r) => r._field == "count" or r._field == "dur_sum_ms")
  |> pivot(rowKey: ["_time"], columnKey: ["_field"], valueColumn: "_value")
  |> map(fn: (r) => ({r with _field: "mean_ms", _value: r.dur_sum_ms / float(v: r.count)}))
  |> group(columns: ["engine", "scan_mode"])
  |> yield(name: "search_scan_mean_ms")

// ─────────────────────────────────────────────────────────────
// 视图 7 · 扫描放大量（scanned / returned）
//   用来证明 index 快路径确实早停：改造前这个比值会接近「命中总数 / limit」。
// ─────────────────────────────────────────────────────────────
union(tables: [
  from(bucket: "metrics_lsm") |> range(start: v.timeRangeStart, stop: v.timeRangeStop),
  from(bucket: "metrics_btree") |> range(start: v.timeRangeStart, stop: v.timeRangeStop),
])
  |> filter(fn: (r) => r._measurement == "gos3_catalog" and r.op == "search")
  |> filter(fn: (r) => r._field == "scanned" or r._field == "returned")
  |> aggregateWindow(every: 10s, fn: sum, createEmpty: false)
  |> pivot(rowKey: ["_time", "engine", "scan_mode"], columnKey: ["_field"], valueColumn: "_value")
  |> map(fn: (r) => ({r with _field: "scan_amp", _value: float(v: r.scanned) / float(v: r.returned)}))
  |> group(columns: ["engine", "scan_mode"])
  |> yield(name: "scan_amplification")

// ─────────────────────────────────────────────────────────────
// 视图 8 · 写放大与空间占用（两引擎共用持久化代码，差异只来自内存结构）
//   snapshots 应 > 0，说明快照轮转路径真的跑到（-catalog-snap-docs 调小后）。
// ─────────────────────────────────────────────────────────────
union(tables: [
  from(bucket: "metrics_lsm") |> range(start: v.timeRangeStart, stop: v.timeRangeStop),
  from(bucket: "metrics_btree") |> range(start: v.timeRangeStart, stop: v.timeRangeStop),
])
  |> filter(fn: (r) => r._measurement == "gos3_catalog")
  |> filter(fn: (r) => r._field == "disk_bytes" or r._field == "snap_bytes" or r._field == "heap_bytes")
  |> group(columns: ["engine", "_field"])
  |> yield(name: "space_usage")

// ─────────────────────────────────────────────────────────────
// 视图 10 · 索引规模增长（docs 曲线）
// ─────────────────────────────────────────────────────────────
union(tables: [
  from(bucket: "metrics_lsm") |> range(start: v.timeRangeStart, stop: v.timeRangeStop),
  from(bucket: "metrics_btree") |> range(start: v.timeRangeStart, stop: v.timeRangeStop),
])
  |> filter(fn: (r) => r._measurement == "gos3_catalog" and r._field == "docs")
  |> group(columns: ["engine"])
  |> yield(name: "docs")

// ─────────────────────────────────────────────────────────────
// 视图 11 · 每轮汇总（跨轮中位数 + IQR）——正式结论应引用这张
//   先用 median 聚合到「每引擎每指标」再 reduce，避免把 5s 窗口当成独立样本
//   （否则会把 1000 个时间点当 1000 次重复实验，p 值虚高）。
// ─────────────────────────────────────────────────────────────
union(tables: [
  from(bucket: "metrics_lsm") |> range(start: v.timeRangeStart, stop: v.timeRangeStop),
  from(bucket: "metrics_btree") |> range(start: v.timeRangeStart, stop: v.timeRangeStop),
])
  |> filter(fn: (r) => r._measurement == "bench_client" and (r.op == "put" or r.op == "query"))
  |> filter(fn: (r) => r._field == "count" or r._field == "dur_sum_ms")
  |> pivot(rowKey: ["_time", "round"], columnKey: ["_field"], valueColumn: "_value")
  |> map(fn: (r) => ({r with _field: "mean_ms", _value: r.dur_sum_ms / float(v: r.count)}))
  |> group(columns: ["engine", "op", "round"])
  |> mean()
  |> group(columns: ["engine", "op"])
  |> median()
  |> yield(name: "per_round_median")

// ─────────────────────────────────────────────────────────────
// 视图 12 · 后端服务端执行时间（主对比口径，排除 gos3↔PG 网络/socket 等待）
//   PG：每条 SQL 内 clock_timestamp() 返回服务端执行耗时；
//   LSM：计时包装在 kvStore 后端方法上。两边都不含客户端传输时间。
// ─────────────────────────────────────────────────────────────
union(tables: [
  from(bucket: "metrics_lsm") |> range(start: v.timeRangeStart, stop: v.timeRangeStop),
  from(bucket: "metrics_btree") |> range(start: v.timeRangeStart, stop: v.timeRangeStop),
])
  |> filter(fn: (r) => r._measurement == "catalog_backend")
  |> filter(fn: (r) => r._field == "count" or r._field == "dur_sum_ms")
  |> pivot(rowKey: ["_time", "engine", "op", "ks"], columnKey: ["_field"], valueColumn: "_value")
  |> map(fn: (r) => ({r with _field: "mean_ms", _value: r.dur_sum_ms / float(v: r.count)}))
  |> group(columns: ["engine", "op", "ks"])
  |> yield(name: "backend_server_mean_ms")
