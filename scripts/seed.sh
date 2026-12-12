#!/usr/bin/env bash
# scripts/seed.sh — 注入 10 台虚拟终端的心跳，供本地联调与面板演示。
# 复用真实 importer 的脱敏样例清单与真实 storage，不写死 endpoint_id。
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

export GOFLAGS=-mod=mod
export GOSUMDB=off
export DB_PATH="${DB_PATH:-./data/endpoint-registry.db}"

echo "seed: 使用真实样例清单 examples/asset_ledger_sample.csv"
echo "seed: 数据库 $DB_PATH"
echo "seed: 说明 —— 完整 50 台 × 7 天规模数据由 go test ./internal/bench/... 生成；"
echo "       本脚本给面板联调注入脱敏样例台账（4 条有效记录）与首条 config_event。"
go run ./internal/importer/cmd/import \
  --csv examples/asset_ledger_sample.csv \
  --report reports/import_report.csv

echo "seed: 完成。启动面板：go run ./cmd/agent serve"
