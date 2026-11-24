#!/usr/bin/env bash
# LSM vs B+ 树对照实验（本地 Windows Go + 本机进程版，不起 docker server）。
#
# 与 run-bench-docker.sh 的分工：
#   - 这个脚本用「本机二进制 + 本机 InfluxDB」，适合快速迭代与观察；
#   - 正式数据请用 docker 版（资源限额、镜像固定、可复现性更好）。
#
# 相比原脚本修掉的问题：
#   1) 两轮都写同一个 metrics 桶 -> 与 views.flux 只读 metrics_lsm/metrics_btree 对不上；
#      现在按引擎写各自独立的桶。
#   2) 固定 lsm->btree 单轮 -> 改为 ABBA 多轮交替（轮次用 round tag 区分）。
#   3) 数据目录不清 -> 每轮先删 .bench-data/<engine>。
#   4) 每轮无日志 -> 落盘到 bench-results-local/<timestamp>/。
#
# 依赖：go.exe（Windows Go，供 WSL 调用）、curl、docker（仅用于 InfluxDB）。
set -euo pipefail

GO="${GO:-/mnt/d/.jdks/go1.27.1/bin/go.exe}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

PORT="${PORT:-9000}"
ENDPOINT="${ENDPOINT:-http://127.0.0.1:$PORT}"
INFLUX_URL="${INFLUX_URL:-http://127.0.0.1:8086}"
INFLUX_ORG="${INFLUX_ORG:-spring-watch}"
AK="${AK:-minioadmin}"
INFLUX_TOKEN="${INFLUX_TOKEN:-sw-token-2024}"
SK="${SK:-minioadmin}"
BUCKET="${BUCKET:-bench}"
ROUNDS="${ROUNDS:-4}"
COUNT="${COUNT:-50000}"
CONCURRENCY="${CONCURRENCY:-16}"
DURATION="${DURATION:-30s}"
PHASE="${PHASE:-seed,put,query,delete}"
SNAP_DOCS="${SNAP_DOCS:-20000}"
MIN_SIZE="${MIN_SIZE:-1024}"
MAX_SIZE="${MAX_SIZE:-65536}"

STAMP="$(date +%Y%m%d-%H%M%S)"
# RUN_ID 参与 round tag：同一引擎跨多次脚本执行时不会把不同实验的数据混进同一轮，
# 否则统计脚本会按 round 分组把「几小时前的旧数据」也算进本轮，吞吐被显著低估。
RUN_ID="$STAMP"
OUT_DIR="bench-results-local/$STAMP"
mkdir -p "$OUT_DIR"

plan_rounds() {
  local n="$1" i
  for ((i = 0; i < n; i++)); do
    case $((i % 4)) in
      0) echo lsm ;;
      1) echo btree ;;
      2) echo btree ;;
      *) echo lsm ;;
    esac
  done
}
mapfile -t ORDER < <(plan_rounds "$ROUNDS")

cat <<EOF | tee "$OUT_DIR/plan.txt"
== LSM vs B+ 树对照实验（本地）==
输出目录  : $OUT_DIR
轮次顺序  : ${ORDER[*]}
对象数    : $COUNT
并发      : $CONCURRENCY
阶段时长  : $DURATION
阶段      : $PHASE
快照阈值  : $SNAP_DOCS
开始时间  : $(date -Is)
EOF

echo
echo "== build =="
mkdir -p bin
"$GO" build -o bin/gos3.exe . 2>&1 | tee "$OUT_DIR/build.log"
"$GO" build -o bin/bench.exe ./cmd/bench 2>&1 | tee -a "$OUT_DIR/build.log"

echo "== start influxdb =="
# 与 docker 版共用同一个 InfluxDB 服务（同 project、同桶、同端口），
# 避免两个 compose 文件各自起一个 8086 容器互相抢端口。
if ! curl -fsS -o /dev/null "$INFLUX_URL/health" 2>/dev/null; then
  docker compose -f docker-compose-bench.yaml up -d influxdb 2>&1 | tee -a "$OUT_DIR/build.log"
fi
for _ in $(seq 1 60); do
  if curl -fsS -o /dev/null "$INFLUX_URL/health"; then break; fi
  sleep 1
done

# 确保两个实验桶存在（等价于 docker 版的 scripts/influx/init-buckets.sh）
ensure_bucket() {
  local name="$1"
  curl -fsS -X POST "$INFLUX_URL/api/v2/buckets" \
    -H "Authorization: Token sw-token-2024" -H "Content-Type: application/json" \
    -d "{\"orgID\":\"$ORG_ID\",\"name\":\"$name\",\"retentionRules\":[{\"type\":\"expire\",\"everySeconds\":0}]}" \
    >/dev/null 2>&1 || true
}
ORG_ID="$(curl -fsS "$INFLUX_URL/api/v2/orgs?org=spring-watch" -H 'Authorization: Token sw-token-2024' \
  | tr ',' '\n' | sed -n 's/.*"id":"\([a-f0-9]\{16\}\)".*/\1/p' | head -1)"
ensure_bucket metrics_lsm
ensure_bucket metrics_btree

run_round() {
  local idx="$1" engine="$2"
  local round="${RUN_ID}-r${idx}"
  local datadir=".bench-data/${engine}"
  local log="$OUT_DIR/round-${idx}-${engine}.log"

  echo
  echo "== round ${idx} / engine=${engine} =="
  rm -rf "$datadir"

  # 注意：从 WSL 启动 Windows 二进制时环境变量不会透传（需要 WSLENV），
  # 所以 org/bucket/token/round 一律走显式 flag，而不是依赖 GOS3_INFLUX_*。
  ./bin/gos3.exe server -catalog -catalog-engine="$engine" \
    -metrics-round="$round" \
    -catalog-snap-docs="$SNAP_DOCS" \
    -address=":$PORT" \
    -metrics-influx-url="$INFLUX_URL" \
    -metrics-influx-org="$INFLUX_ORG" \
    -metrics-influx-bucket="metrics_${engine}" \
    -metrics-influx-token="$INFLUX_TOKEN" \
    "$datadir" >"$log" 2>&1 &
  local srv=$!
  for _ in $(seq 1 60); do
    if curl -fsS -o /dev/null "$ENDPOINT/healthz"; then break; fi
    sleep 1
  done

  ./bin/bench.exe \
    -endpoint="$ENDPOINT" -ak="$AK" -sk="$SK" -bucket="$BUCKET" \
    -count="$COUNT" -concurrency="$CONCURRENCY" -duration="$DURATION" \
    -min-size="$MIN_SIZE" -max-size="$MAX_SIZE" \
    -engine="$engine" -round="$round" \
    -influx-url="$INFLUX_URL" -influx-bucket="metrics_${engine}" \
    -influx-token="$INFLUX_TOKEN" \
    -phase="$PHASE" 2>&1 | tee -a "$log"

  curl -fsS -u "$AK:$SK" "$ENDPOINT/gos3/admin/catalog/status" >>"$log" 2>&1 || true
  kill "$srv" 2>/dev/null || true
  wait "$srv" 2>/dev/null || true
}

for i in "${!ORDER[@]}"; do
  run_round $((i + 1)) "${ORDER[$i]}"
done

echo
echo "== 汇总统计 =="
if command -v node >/dev/null 2>&1; then
  node scripts/bench-stats.mjs --influx-url "$INFLUX_URL" --influx-token "$INFLUX_TOKEN" \
    --run-id "$RUN_ID" \
    --out "$OUT_DIR/report.md" \
    2>&1 | tee "$OUT_DIR/stats.log"
else
  echo "未找到 node，跳过统计汇总"
fi

echo
echo "== done. 日志: $OUT_DIR  报告: $OUT_DIR/report.md =="
