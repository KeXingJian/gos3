#!/bin/sh
# 幂等地把 dashboard.json 应用到 InfluxDB：首次创建 stack，后续按 stack-id 更新同一个 Dashboard。
# 可在 influxdb 容器内执行，也可由 compose 的 influx-init 一次性任务调用。
set -eu

HOST="${INFLUX_URL:-${INFLUX_HOST:-http://127.0.0.1:8086}}"
ORG="${INFLUX_ORG:-${DOCKER_INFLUXDB_INIT_ORG:-spring-watch}}"
TOKEN="${INFLUX_TOKEN:-${DOCKER_INFLUXDB_INIT_ADMIN_TOKEN:-sw-token-2024}}"
STACK_NAME="${GOS3_DASHBOARD_STACK:-gos3-lsm-vs-btree}"
DIR="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)"
TEMPLATE="${1:-$DIR/dashboard.json}"

export INFLUX_HOST="$HOST"
export INFLUX_ORG="$ORG"
export INFLUX_TOKEN="$TOKEN"

influx_cmd() {
  influx "$@"
}

# 幂等确保两个实验 bucket 存在（与 init-buckets.sh 等价，供已有数据卷场景补齐）。
for b in metrics_lsm metrics_btree; do
  influx_cmd bucket create --name "$b" >/dev/null 2>&1 || true
done

# 按 stack 名称查找已有 stack；不存在则创建，保证重复执行不会堆积重复 Dashboard。
STACK_ID="$(influx_cmd stacks --stack-name="$STACK_NAME" --json 2>/dev/null \
  | sed -n 's/.*"id": "\([a-f0-9]*\)".*/\1/p' | head -n 1 || true)"
if [ -z "$STACK_ID" ]; then
  STACK_ID="$(influx_cmd stacks init --stack-name "$STACK_NAME" \
    --stack-description "gos3 LSM vs B+ Tree 对照实验视图" --json 2>/dev/null \
    | sed -n 's/.*"id": "\([a-f0-9]*\)".*/\1/p' | head -n 1 || true)"
fi
if [ -z "$STACK_ID" ]; then
  echo "[apply-dashboard] 无法创建或找到 stack $STACK_NAME" >&2
  exit 1
fi

influx_cmd apply --force yes --stack-id "$STACK_ID" -f "$TEMPLATE" --quiet
echo "[apply-dashboard] applied $TEMPLATE (stack=$STACK_ID)"
