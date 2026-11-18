#!/usr/bin/env bash
# LSM vs B+ 树对照实验（docker compose 编排）。
#
# 顺序执行：先起 gos3-lsm 测完（seed/put/query）再起 gos3-btree 测，
# 两个 server 不同时运行，避免压测争抢 CPU/内存。
# 每轮指标写入独立 InfluxDB bucket（metrics_lsm / metrics_btree）。
#
# 依赖：docker compose（v2）。可调参数见 docker-compose-bench.yaml 顶部注释，
# 通过 BENCH_COUNT / BENCH_CONCURRENCY / BENCH_DURATION 等环境变量覆盖。
set -euo pipefail

COMPOSE_FILE="docker-compose-bench.yaml"
cd "$(cd "$(dirname "$0")/.." && pwd)"

echo "== build images =="
docker compose -f "$COMPOSE_FILE" build

run_round() {
  local profile="$1"   # lsm | btree
  local engine="$2"
  local server="gos3-$engine"
  local bench="bench-$engine"

  echo
  echo "== round: $engine =="
  # 起 InfluxDB + 当前引擎的 server，等健康
  docker compose -f "$COMPOSE_FILE" --profile "$profile" up -d --wait "$server" influxdb
  # 一次性跑压测（seed + put + query）
  docker compose -f "$COMPOSE_FILE" --profile "$profile" run --rm "$bench"
  # 收尾：只停当前轮（influxdb 数据在 named volume 里保留）
  docker compose -f "$COMPOSE_FILE" --profile "$profile" down
}

run_round lsm lsm
run_round btree btree

echo
echo "== done. 打开 http://127.0.0.1:8086（admin/admin123456）"
echo "   按 scripts/influx/views.flux 建 Dashboard（视图已按 metrics_lsm/metrics_btree 两桶 union）=="
