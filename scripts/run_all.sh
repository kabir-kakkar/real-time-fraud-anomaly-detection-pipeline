#!/usr/bin/env bash
set -e

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$ROOT"

echo "==> docker compose up -d"
docker compose up -d

echo "==> create topics"
"$SCRIPT_DIR/create_topics.sh"

echo "==> venv"
if [ ! -d ".venv" ]; then
  echo "Create a venv first: python -m venv .venv && source .venv/bin/activate && pip install -r requirements.txt"
  exit 1
fi
# shellcheck source=
source .venv/bin/activate

echo "==> train model (if missing)"
if [ ! -f "model.joblib" ]; then
  PYTHONPATH=src python src/train_model.py
else
  echo "model.joblib exists, skip training"
fi

echo "==> start producer (background)"
PYTHONPATH=src python src/producer.py &
PRODUCER_PID=$!

echo "==> start drift_monitor (background)"
PYTHONPATH=src python src/drift_monitor.py &
DRIFT_PID=$!

echo "==> producer PID $PRODUCER_PID, drift_monitor PID $DRIFT_PID"
echo "==> start spark_stream (foreground; Ctrl+C to stop)"
if ! command -v spark-submit &>/dev/null; then
  echo "spark-submit not found. Install Spark and run: spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1 src/spark_stream.py --bootstrap localhost:9092 ..."
  kill $PRODUCER_PID $DRIFT_PID 2>/dev/null || true
  exit 1
fi

spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1 \
  src/spark_stream.py \
  --bootstrap localhost:9092 \
  --in-topic transactions \
  --out-topic scored_transactions \
  --threshold 0.20
