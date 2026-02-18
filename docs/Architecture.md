# Architecture

This document describes the architecture of the real-time fraud / anomaly detection pipeline.

## Overview

The system is an **event-driven pipeline** that ingests transaction events, scores them with an Isolation Forest model in near–real time, and monitors distribution drift. Data flows through Apache Kafka; processing is done by a Python producer, a PySpark Structured Streaming job, and a Python drift monitor.

```
                    +------------------+
                    |   creditcard     |
                    |   (CSV)          |
                    +--------+---------+
                             |
                             v
+------------------+   +--------+   +------------------+   +---------+   +------------------+
|  Producer        |-->| Kafka  |-->|  Spark Streaming |-->| Kafka   |-->|  Drift Monitor   |
|  (Python)        |   | trans- |   |  (PySpark)       |   | scored_ |   |  (Python)        |
|  port 8001       |   | actions|   |  port 8000       |   | trans.  |   |  port 8002       |
+------------------+   +--------+   +------------------+   +---------+   +------------------+
       |                     |              |                    |              |
       |                     |              |                    |              v
       v                     v              v                    v       +------------+
  Prometheus  <--------  Prometheus  <-- metrics            (consume)   |  Prometheus|
  (scrape)              (scrape)           |                            |  psi_amount|
                                           |                            +------------+
                                    model.joblib
                                    (trained offline)
```

## Components

### 1. Data source

- **`data/creditcard.csv`**: Offline dataset (Time, V1–V28, Amount, Class). Used for:
  - **Training** the anomaly model (Class=0 only).
  - **Producer** input (shuffled rows, replayed as a stream).
  - **Drift baseline** (Class=0 sample for PSI bins).

### 2. Producer (`src/producer.py`)

- Reads the CSV, shuffles rows, and publishes JSON events to the Kafka topic **`transactions`** at a configurable rate (e.g. 1500 events/s).
- Uses **confluent-kafka** Producer with Snappy compression and batching (`linger.ms`, `batch.size`).
- Each event includes: `transaction_id`, `user_id`, `event_time`, `amount`, `features` (V1–V28), `label`, `time`.
- Exposes Prometheus metrics on **port 8001**: `events_sent_total`, `producer_send_rate_eps`.
- CLI: `--bootstrap`, `--topic`, `--target-eps`.

### 3. Apache Kafka

- **Broker** (single node in Docker): port **9092**; advertised as `localhost:9092` for host clients.
- **Zookeeper**: used by Kafka for coordination (port 2181).
- **Topics**:
  - **`transactions`**: raw transaction events (JSON). Produced by the producer; consumed by Spark.
  - **`scored_transactions`**: scored events (JSON). Produced by Spark; consumed by the drift monitor.
- Topics are created with 8 partitions each via `scripts/create_topics.sh`.

### 4. Spark streaming job (`src/spark_stream.py`)

- **PySpark Structured Streaming** with the Kafka source (connector: `spark-sql-kafka-0-10_2.13:4.1.1`).
- **Flow**:
  1. Read from `transactions` (Kafka).
  2. Parse JSON with a fixed schema; derive `event_ts` from `event_time`; apply a 10-minute watermark.
  3. Add placeholder window features `txn_count_5m`, `avg_amount_5m` (null) to keep a single event-time column and avoid stream–stream join complexity.
  4. Build feature array (V1–V28, Amount) and score with a **Pandas UDF** using the broadcast **sklearn** pipeline (`RobustScaler` + `IsolationForest`). Anomaly score = `-decision_function(X)`.
  5. Flag rows with `anomaly_score >= threshold` (default 0.20).
  6. Write each micro-batch to Kafka topic **`scored_transactions`** as JSON via `foreachBatch` and `write.format("kafka")`.
- **Model**: Loaded from **`model.joblib`** on the driver (keys: `model`, `feature_cols`); pipeline is broadcast to executors.
- **Checkpoint**: `./checkpoints/fraud_stream` for fault-tolerant offset and state.
- **Metrics** on **port 8000**: `events_scored_total`, `anomalies_flagged_total`.
- CLI: `--bootstrap`, `--in-topic`, `--out-topic`, `--threshold`.
- Run with **spark-submit** (see README).

### 5. Drift monitor (`src/drift_monitor.py`)

- **Kafka consumer** (confluent-kafka) on topic **`scored_transactions`**; group `drift-monitor`; `auto.offset.reset: latest`.
- Keeps a **rolling window** of the last N `amount` values (default N=20 000) in a deque.
- **Baseline**: From `data/creditcard.csv`, Class=0 rows, sample 200k; compute **quantile bin edges** (10 bins) and baseline share per bin.
- Every **10 seconds**, if the window has at least 2000 points, computes **PSI** (Population Stability Index) for `amount` between the rolling window and the baseline; exposes it as Prometheus gauge **`psi_amount`** on **port 8002**.
- CLI: `--bootstrap`, `--topic`, `--window-max`.

### 6. Training (`src/train_model.py`)

- **Offline** job: loads `data/creditcard.csv`, keeps **Class=0** rows, uses features **V1–V28 + Amount**.
- Fits a **Pipeline**: `RobustScaler` → **IsolationForest** (contamination=0.01).
- Saves **`model.joblib`** at repo root with keys `model` and `feature_cols`. No automatic retraining; run manually when needed.

### 7. Observability

- **Prometheus**: Scrapes metrics from:
  - `host.docker.internal:8000` (Spark),
  - `host.docker.internal:8001` (producer),
  - `host.docker.internal:8002` (drift monitor).
- Config: `monitoring/prometheus.yml`; in Docker the config is baked into the Prometheus image (see `monitoring/Dockerfile.prometheus`).
- **Grafana**: Optional; can use Prometheus as a data source for dashboards (default admin/admin).

## Shared utilities

- **`src/common.py`**: Event building from a CSV row (`row_to_event`), `load_row`, `to_json_bytes`; constants `FEATURE_COLS`, `CSV_COLUMNS`, `BASE_DATETIME`. Used by the producer (and conceptually aligned with Spark schema and training features).

## Execution

- **Single-command run**: `./scripts/run_all.sh` — starts Docker (compose up), creates topics, optionally trains if `model.joblib` is missing, starts producer and drift monitor in the background, then runs the Spark job in the foreground.
- **Stop**: `./scripts/stop_all.sh` — stops the Python processes (producer, drift, Spark) and runs `docker compose down`.
- **Manual**: See README for step-by-step and spark-submit usage.

## Data flow summary

| Stage        | Input              | Output               | Protocol / storage   |
|-------------|--------------------|----------------------|----------------------|
| Train       | creditcard.csv     | model.joblib         | Local disk           |
| Producer    | creditcard.csv     | transactions (Kafka) | Kafka                |
| Spark       | transactions       | scored_transactions  | Kafka                |
| Drift       | scored_transactions| psi_amount (metric)  | Prometheus (scrape)  |

## Technology stack

| Layer        | Technology                          |
|-------------|--------------------------------------|
| Message bus | Apache Kafka (Confluent images)      |
| Coordination| Zookeeper                            |
| Stream proc.| Apache Spark 4.x, Structured Streaming, Kafka connector |
| Model       | scikit-learn (Isolation Forest, RobustScaler), joblib  |
| Ingest      | Python 3, confluent-kafka, pandas    |
| Drift       | Python 3, confluent-kafka, numpy, PSI|
| Metrics     | prometheus_client, Prometheus       |
| Containers  | Docker Compose                       |

## Ports

| Port  | Service        | Purpose                    |
|-------|----------------|----------------------------|
| 2181  | Zookeeper      | Kafka coordination         |
| 3000  | Grafana        | Dashboards                 |
| 9090  | Prometheus     | Metrics storage & query    |
| 9092  | Kafka          | Broker                     |
| 8000  | Spark driver   | events_scored_total, etc. |
| 8001  | Producer       | events_sent_total, etc.    |
| 8002  | Drift monitor  | psi_amount                 |
