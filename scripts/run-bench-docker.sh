#!/usr/bin/env bash
# LSM vs B+ 树对照实验（docker compose 编排）—— 多轮交替 + 冷启动 + 幂等。
#
# 相比原脚本修掉的「合理性」缺陷：
#   1) 固定顺序 lsm->btree：引擎效应与顺序/热缓存效应完全混淆。改为 ABBA 交替。
#   2) 只跑一轮（n=1，无统计意义）：默认 ROUNDS=4（lsm,btree,btree,lsm），可调。
#   3) 默认保留数据卷，重复压测在同一数据上叠加（CLEAN_DATA=1 可显式冷启动清空）。
#   4) 没有结果落盘：每轮日志 + 统计报告写到 bench-results/<timestamp>/。
#   5) 慢路径从不触发：-catalog-snap-docs 默认 20000，使快照轮转真正跑到。
#   6) 负载覆盖窄：默认追加 delete，查询按 qtype 拆分并含 pointget / negative。
#
# 用法：
#   ./scripts/run-bench-docker.sh                    # 默认 4 轮（ABBA）
#   ROUNDS=6 ./scripts/run-bench-docker.sh           # 6 轮，顺序自动 ABBA BA...
#   BENCH_COUNT=200000 BENCH_DURATION=60s ./scripts/run-bench-docker.sh
#   SKIP_BUILD=1 ./scripts/run-bench-docker.sh    # 复用已有镜像（离线场景）
#
# 依赖：docker compose v2、curl；统计汇总需要 node（缺省时只跑实验、不出报告）。
set -euo pipefail

COMPOSE_FILE="docker-compose-bench.yaml"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

ROUNDS="${ROUNDS:-4}"
BENCH_COUNT="${BENCH_COUNT:-50000}"
BENCH_CONCURRENCY="${BENCH_CONCURRENCY:-16}"
BENCH_DURATION="${BENCH_DURATION:-30s}"
BENCH_PHASE="${BENCH_PHASE:-seed,put,query,delete}"
BENCH_SNAP_DOCS="${BENCH_SNAP_DOCS:-20000}"
BENCH_SEED="${BENCH_SEED:-1}"
INFLUX_URL="${INFLUX_URL:-http://127.0.0.1:8086}"
INFLUX_TOKEN="${INFLUX_TOKEN:-sw-token-2024}"
INFLUX_ORG="${INFLUX_ORG:-spring-watch}"

STAMP="$(date +%Y%m%d-%H%M%S)"
# RUN_ID 参与 round tag：避免多次执行脚本时，同一 round 标签下混入不同批次的数据
# （统计脚本按 round 分组，混批会拉长本轮时间跨度、把吞吐算成几十分之一）。
RUN_ID="$STAMP"
OUT_DIR="bench-results/$STAMP"
mkdir -p "$OUT_DIR"

# ---- 轮次顺序：ABBA 交替 ----
#
# 目的：让「先跑」这个位置因素在两种引擎间均衡，使位置效应可被单独统计出来
# （对比 median(lsm) 与 median(btree) 的同时，也能看出顺序带来的偏差有多大）。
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
== LSM vs B+ 树对照实验 ==
输出目录          : $OUT_DIR
轮次数            : $ROUNDS
轮次顺序          : ${ORDER[*]}
每轮 seed 对象数  : $BENCH_COUNT
并发              : $BENCH_CONCURRENCY
每阶段时长        : $BENCH_DURATION
阶段              : $BENCH_PHASE
快照阈值(条)      : $BENCH_SNAP_DOCS
随机种子          : $BENCH_SEED（两侧引擎共用，随机前缀打乱主键序）
开始时间          : $(date -Is)
EOF

echo
echo "== build images =="
# SKIP_BUILD=1 时复用已有镜像（离线 / 镜像已是最新时用，避免每次都等构建）。
if [[ "${SKIP_BUILD:-0}" == "1" ]]; then
  echo "SKIP_BUILD=1，跳过镜像构建" | tee "$OUT_DIR/build.log"
else
  docker compose -f "$COMPOSE_FILE" --profile lsm --profile btree build 2>&1 | tee "$OUT_DIR/build.log"
fi

wait_influx() {
  local i
  for i in $(seq 1 60); do
    if curl -fsS -o /dev/null "$INFLUX_URL/health"; then return 0; fi
    sleep 1
  done
  echo "influxdb 未就绪" >&2
  return 1
}

# 幂等导入/更新视图 Dashboard，免去在 Influx 控制台手工粘贴 Flux 建图。
ensure_dashboard() {
  local cid
  cid="$(docker compose -f "$COMPOSE_FILE" ps -q influxdb 2>/dev/null || true)"
  [ -z "$cid" ] && cid="$(docker ps -qf name=gos3-bench-influxdb 2>/dev/null || true)"
  if [ -z "$cid" ]; then return 0; fi
  docker cp scripts/influx/dashboard.json "$cid:/tmp/gos3-dashboard.json" >/dev/null 2>&1 || return 0
  docker cp scripts/influx/apply-dashboard.sh "$cid:/tmp/apply-dashboard.sh" >/dev/null 2>&1 || return 0
  docker exec -e INFLUX_ORG="$INFLUX_ORG" -e INFLUX_TOKEN="$INFLUX_TOKEN" \
    "$cid" sh /tmp/apply-dashboard.sh /tmp/gos3-dashboard.json >/dev/null 2>&1 || true
}

# 只删某个引擎的数据卷（保留 InfluxDB 指标卷：多轮指标累积在同一 bucket，
# 靠 round tag 区分轮次）。
reset_engine_volume() {
  local engine="$1"
  # 默认保留旧数据：重复压测在同一数据目录上叠加，观察海量数据下的服务表现。
  # 需要冷启动时才显式传 CLEAN_DATA=1。
  if [[ "${CLEAN_DATA:-0}" != "1" ]]; then
    return 0
  fi
  docker compose -f "$COMPOSE_FILE" --profile "$engine" rm -sf "gos3-${engine}" "bench-${engine}" >/dev/null 2>&1 || true
  rm -rf ".bench-${engine}-data" 2>/dev/null || true
}

run_round() {
  local idx="$1" engine="$2"
  local round="${RUN_ID}-r${idx}"
  local server="gos3-${engine}"
  local bench="bench-${engine}"
  local log="$OUT_DIR/round-${idx}-${engine}.log"
  # 每轮一个命名空间，但同轮次序号的两引擎共用前缀，便于两边数据规模/键集对齐；
  # RUN_ID 每次脚本不同 → 重复执行脚本会不断叠加新对象而不是覆盖旧对象。
  local occ key_prefix
  if [[ "$engine" == "lsm" ]]; then
    LSM_SEQ=$((${LSM_SEQ:-0} + 1)); occ=$LSM_SEQ
  else
    BTREE_SEQ=$((${BTREE_SEQ:-0} + 1)); occ=$BTREE_SEQ
  fi
  key_prefix="${RUN_ID}-b${occ}"

  echo
  echo "== round ${idx} / engine=${engine} / round-tag=${round} ==" | tee -a "$log"

  # 1) 冷启动：清掉本引擎上一轮的数据卷
  reset_engine_volume "$engine"

  # 2) 起 influxdb + 本轮 server，等健康
  BENCH_ROUND="$round" BENCH_SNAP_DOCS="$BENCH_SNAP_DOCS" \
    docker compose -f "$COMPOSE_FILE" --profile "$engine" up -d --wait influxdb "$server" >>"$log" 2>&1
  wait_influx
  ensure_dashboard

  # 3) 一次性跑压测（round tag 由环境变量传进 bench 的全局 tag）
  local rc=0
  set +e
  BENCH_ROUND="$round" \
  BENCH_COUNT="$BENCH_COUNT" \
  BENCH_CONCURRENCY="$BENCH_CONCURRENCY" \
  BENCH_DURATION="$BENCH_DURATION" \
  BENCH_PHASE="$BENCH_PHASE" \
  BENCH_SEED="$BENCH_SEED" \
  BENCH_KEY_PREFIX="$key_prefix" \
    docker compose -f "$COMPOSE_FILE" --profile "$engine" run --rm -T "$bench" 2>&1 | tee -a "$log"
  rc=${PIPESTATUS[0]}
  set -e
  if [[ $rc -ne 0 ]]; then
    echo "!! round ${idx} (${engine}) 压测失败 rc=$rc，详见 $log" | tee -a "$log"
  fi

  # 4) 记下本轮引擎侧最终状态（docs / disk_bytes / snapshots / heap_bytes）。
  #    管理接口要 Basic 鉴权，这里用 root 凭据直接取，失败不影响实验。
  docker compose -f "$COMPOSE_FILE" --profile "$engine" exec -T "$server" \
    wget -qO- --header="Authorization: Basic $(printf 'minioadmin:minioadmin' | base64)" \
    "http://127.0.0.1:9000/gos3/admin/catalog/status" >>"$log" 2>&1 || true

  # 5) 只停当前轮（InfluxDB 保留，指标卷不清）
  BENCH_ROUND="$round" docker compose -f "$COMPOSE_FILE" --profile "$engine" down >>"$log" 2>&1 || true
}

for i in "${!ORDER[@]}"; do
  run_round $((i + 1)) "${ORDER[$i]}"
done

echo
# 最后一轮的 `down` 会把 InfluxDB 一起停掉（down 作用于整个 project），
# 统计阶段前必须把它重新拉起来，否则脚本会在「fetch failed」上白跑一遍。
docker compose -f "$COMPOSE_FILE" up -d --wait influxdb >>"$OUT_DIR/stats.log" 2>&1 || true
wait_influx || true

echo "== 汇总统计（中位数 / IQR / Mann-Whitney U）=="
if command -v node >/dev/null 2>&1; then
  node scripts/bench-stats.mjs \
    --influx-url "$INFLUX_URL" \
    --influx-token "$INFLUX_TOKEN" \
    --influx-org "$INFLUX_ORG" \
    --run-id "$RUN_ID" \
    --out "$OUT_DIR/report.md" 2>&1 | tee "$OUT_DIR/stats.log"
else
  echo "未找到 node，跳过统计汇总（可手动运行 node scripts/bench-stats.mjs）"
fi

echo
echo "== done =="
echo "原始日志: $OUT_DIR"
echo "统计报告: $OUT_DIR/report.md"
echo "看板    : $INFLUX_URL （admin/admin123456）→ Dashboards → gos3 LSM vs B+ Tree（已自动导入）"
