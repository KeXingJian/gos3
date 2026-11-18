#!/usr/bin/env bash
# LSM vs B+ 树对照实验编排：起 InfluxDB，分别用 lsm / btree 引擎跑同参数压测，
# 两轮用 -engine 区分，指标落入同一个 InfluxDB bucket 便于对照。
#
# 依赖：go.exe（Windows Go）、docker compose、curl。
# 若 WSL 里跑 Windows 二进制有 interop 问题，可照本脚本命令手动分步执行。
set -euo pipefail

GO="${GO:-/mnt/d/.jdks/go1.27.1/bin/go.exe}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

ENDPOINT="${ENDPOINT:-http://127.0.0.1:9000}"
PORT="${PORT:-9000}"
INFLUX_URL="${INFLUX_URL:-http://127.0.0.1:8086}"
BUCKET="${BUCKET:-bench}"
COUNT="${COUNT:-50000}"
CONCURRENCY="${CONCURRENCY:-16}"
DURATION="${DURATION:-30s}"
AK="${AK:-minioadmin}"
SK="${SK:-minioadmin}"
MIN_SIZE="${MIN_SIZE:-1024}"
MAX_SIZE="${MAX_SIZE:-65536}"

echo "== build =="
mkdir -p bin
"$GO" build -o bin/gos3.exe .
"$GO" build -o bin/bench.exe ./cmd/bench

echo "== start influxdb =="
docker compose -f docker-compose-influxdb.yaml up -d
for _ in $(seq 1 30); do
  curl -sS -o /dev/null "$INFLUX_URL/health" && break
  sleep 1
done

run_round() {
  local engine="$1"
  local datadir=".bench-data/$engine"
  mkdir -p "$datadir"
  echo
  echo "== round: engine=$engine =="
  ./bin/gos3.exe server -catalog -catalog-engine="$engine" \
    -address=":$PORT" \
    -metrics-influx-url="$INFLUX_URL" \
    "$datadir" >".bench-data/$engine.log" 2>&1 &
  local srv=$!
  for _ in $(seq 1 60); do
    curl -sS -o /dev/null "$ENDPOINT/healthz" && break
    sleep 1
  done
  ./bin/bench.exe \
    -endpoint="$ENDPOINT" -ak="$AK" -sk="$SK" -bucket="$BUCKET" \
    -count="$COUNT" -concurrency="$CONCURRENCY" -duration="$DURATION" \
    -min-size="$MIN_SIZE" -max-size="$MAX_SIZE" \
    -engine="$engine" -influx-url="$INFLUX_URL" \
    -phase=seed,put,query
  kill "$srv" 2>/dev/null || true
  wait "$srv" 2>/dev/null || true
}

run_round lsm
run_round btree

echo
echo "== done. 打开 $INFLUX_URL（admin/admin123456）→ 按 scripts/influx/views.flux 建 Dashboard =="
