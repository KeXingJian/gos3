// gos3 LSM vs B+ 树对照实验 —— InfluxDB 视图（Flux 查询集）
//
// 用法：打开 InfluxDB 控制台 http://127.0.0.1:8086（admin / admin123456），
// 进入 Data Explorer（或新建 Dashboard → Add Cell → 选 Flux / Script Editor），
// 把下面每一段查询粘进去即可看到对应图表。
//
// 两轮实验分别写入独立 bucket：metrics_lsm、metrics_btree（由
// scripts/influx/init-buckets.sh 创建）。视图用 union 合并两桶，
// 靠 engine tag 区分（gos3 server 上报时已带 engine=lsm|btree）。
//
// 数据模型（由 internal/metrics 上报，flush 间隔 5s）：
//   gos3_http      tags: engine, op(put_object|catalog_search|catalog_sql|catalog_stats)
//                  fields: count, dur_p50_ms, dur_p95_ms, dur_p99_ms, bytes, errors
//   gos3_catalog   tags: engine, op(apply|search), scan_mode(index|bucket|full)
//                  fields: count, dur_p50/95/99_ms, scanned, returned
//                  gauge: docs, applied_seq, gen, dropped, queue_len, queue_cap
//   bench_client   tags: engine, op(seed|put|query)
//                  fields: count, dur_p50/95/99_ms, bytes, errors
//
// 说明：count 是「每个 flush 间隔内的增量」，吞吐图用 aggregateWindow 求和；
// 延迟分位 dur_p*_ms 是服务端/压测端已算好的瞬时值，直接画线即可。

// ─────────────────────────────────────────────────────────────
// 视图 1 · PUT 吞吐（对象上传 ops / flush 间隔，按 engine 对比）
// ─────────────────────────────────────────────────────────────
union(tables: [
  from(bucket: "metrics_lsm") |> range(start: v.timeRangeStart, stop: v.timeRangeStop),
  from(bucket: "metrics_btree") |> range(start: v.timeRangeStart, stop: v.timeRangeStop),
])
  |> filter(fn: (r) => r._measurement == "bench_client")
  |> filter(fn: (r) => r._field == "count" and r.op == "put")
  |> aggregateWindow(every: 5s, fn: sum, createEmpty: false)
  |> group(columns: ["engine"])
  |> yield(name: "put_ops")

// ─────────────────────────────────────────────────────────────
// 视图 2 · PUT 延迟 p50/p95/p99（对象上传端到端，按 engine 对比）
// ─────────────────────────────────────────────────────────────
union(tables: [
  from(bucket: "metrics_lsm") |> range(start: v.timeRangeStart, stop: v.timeRangeStop),
  from(bucket: "metrics_btree") |> range(start: v.timeRangeStart, stop: v.timeRangeStop),
])
  |> filter(fn: (r) => r._measurement == "bench_client")
  |> filter(fn: (r) => r.op == "put")
  |> filter(fn: (r) => r._field =~ /^dur_p(50|95|99)_ms$/)
  |> group(columns: ["engine", "_field"])
  |> yield(name: "put_latency")

// ─────────────────────────────────────────────────────────────
// 视图 3 · 查询吞吐（qps / flush 间隔，按 engine 对比）
// ─────────────────────────────────────────────────────────────
union(tables: [
  from(bucket: "metrics_lsm") |> range(start: v.timeRangeStart, stop: v.timeRangeStop),
  from(bucket: "metrics_btree") |> range(start: v.timeRangeStart, stop: v.timeRangeStop),
])
  |> filter(fn: (r) => r._measurement == "gos3_catalog")
  |> filter(fn: (r) => r._field == "count" and r.op == "search")
  |> aggregateWindow(every: 5s, fn: sum, createEmpty: false)
  |> group(columns: ["engine"])
  |> yield(name: "query_ops")

// ─────────────────────────────────────────────────────────────
// 视图 4 · 查询延迟 p50/p95/p99（索引查询引擎内，按 engine 对比）
// ─────────────────────────────────────────────────────────────
union(tables: [
  from(bucket: "metrics_lsm") |> range(start: v.timeRangeStart, stop: v.timeRangeStop),
  from(bucket: "metrics_btree") |> range(start: v.timeRangeStart, stop: v.timeRangeStop),
])
  |> filter(fn: (r) => r._measurement == "gos3_catalog")
  |> filter(fn: (r) => r.op == "search")
  |> filter(fn: (r) => r._field =~ /^dur_p(50|95|99)_ms$/)
  |> group(columns: ["engine", "_field"])
  |> yield(name: "query_latency")

// ─────────────────────────────────────────────────────────────
// 视图 5 · 索引 apply 吞吐与延迟（内存有序结构写：跳表 vs B+ 树）
// ─────────────────────────────────────────────────────────────
union(tables: [
  from(bucket: "metrics_lsm") |> range(start: v.timeRangeStart, stop: v.timeRangeStop),
  from(bucket: "metrics_btree") |> range(start: v.timeRangeStart, stop: v.timeRangeStop),
])
  |> filter(fn: (r) => r._measurement == "gos3_catalog")
  |> filter(fn: (r) => r.op == "apply")
  |> filter(fn: (r) => r._field == "count" or r._field =~ /^dur_p(50|95|99)_ms$/)
  |> group(columns: ["engine", "_field"])
  |> yield(name: "apply")

// ─────────────────────────────────────────────────────────────
// 视图 6 · 索引滞后 / 背压（write-behind 队列长度与丢事件数）
// ─────────────────────────────────────────────────────────────
union(tables: [
  from(bucket: "metrics_lsm") |> range(start: v.timeRangeStart, stop: v.timeRangeStop),
  from(bucket: "metrics_btree") |> range(start: v.timeRangeStart, stop: v.timeRangeStop),
])
  |> filter(fn: (r) => r._measurement == "gos3_catalog")
  |> filter(fn: (r) => r._field == "queue_len" or r._field == "dropped")
  |> group(columns: ["engine", "_field"])
  |> yield(name: "catalog_lag")

// ─────────────────────────────────────────────────────────────
// 视图 7 · 索引规模增长（docs 曲线）
// ─────────────────────────────────────────────────────────────
union(tables: [
  from(bucket: "metrics_lsm") |> range(start: v.timeRangeStart, stop: v.timeRangeStop),
  from(bucket: "metrics_btree") |> range(start: v.timeRangeStart, stop: v.timeRangeStop),
])
  |> filter(fn: (r) => r._measurement == "gos3_catalog")
  |> filter(fn: (r) => r._field == "docs")
  |> group(columns: ["engine"])
  |> yield(name: "docs")

// ─────────────────────────────────────────────────────────────
// 视图 8 · 查询选择性（扫描候选数 scanned vs 实际返回 returned，按 scan_mode 分组）
// ─────────────────────────────────────────────────────────────
union(tables: [
  from(bucket: "metrics_lsm") |> range(start: v.timeRangeStart, stop: v.timeRangeStop),
  from(bucket: "metrics_btree") |> range(start: v.timeRangeStart, stop: v.timeRangeStop),
])
  |> filter(fn: (r) => r._measurement == "gos3_catalog")
  |> filter(fn: (r) => r.op == "search")
  |> filter(fn: (r) => r._field == "scanned" or r._field == "returned")
  |> aggregateWindow(every: 10s, fn: sum, createEmpty: false)
  |> group(columns: ["engine", "scan_mode", "_field"])
  |> yield(name: "selectivity")
