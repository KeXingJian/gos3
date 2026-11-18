#!/bin/sh
# InfluxDB 初始化完成后自动执行（挂载到 /docker-entrypoint-initdb.d/）。
# 为 LSM / B+ 树两轮对照实验各建一个独立 bucket；幂等，已存在则忽略。
set -e

ORG="${DOCKER_INFLUXDB_INIT_ORG:-spring-watch}"
TOKEN="${DOCKER_INFLUXDB_INIT_ADMIN_TOKEN:-sw-token-2024}"

for b in metrics_lsm metrics_btree; do
  influx bucket create --name "$b" --org "$ORG" --token "$TOKEN" 2>/dev/null || true
done

echo "[init-buckets] created metrics_lsm / metrics_btree (org=$ORG)"
