#!/usr/bin/env bash
set -e

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$ROOT"

echo "==> stopping Python / Spark processes"
pkill -f "src/producer.py" 2>/dev/null || true
pkill -f "src/drift_monitor.py" 2>/dev/null || true
pkill -f "spark_stream.py" 2>/dev/null || true
pkill -f "spark-submit.*spark_stream" 2>/dev/null || true

echo "==> docker compose down"
docker compose down
