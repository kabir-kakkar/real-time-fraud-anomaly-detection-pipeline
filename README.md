# Real-time Fraud / Anomaly Detection Pipeline

## Quickstart

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

**Run the full pipeline** (requires [Apache Spark](https://spark.apache.org/) with `spark-submit` on your PATH):

```bash
./scripts/run_all.sh
```

This starts Docker (Kafka, Zookeeper, Prometheus, Grafana), creates topics, trains the model if `model.joblib` is missing, starts the producer and drift monitor in the background, and runs the Spark streaming job in the foreground. Stop everything with:

```bash
./scripts/stop_all.sh
```

**Manual run** (without scripts):

```bash
docker compose up -d
./scripts/create_topics.sh
# train, producer, drift_monitor, then spark-submit (see "Running Spark job" below)
```

### Running Spark job

The streaming job must be run with **spark-submit** and the Kafka connector. If `spark-submit` is not on your `PATH`, the script will detect it and print the exact commands below instead of failing silently.

From the project root:

```bash
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1 \
  src/spark_stream.py \
  --bootstrap localhost:9092 \
  --in-topic transactions \
  --out-topic scored_transactions \
  --threshold 0.20
```

Use the same Scala/Spark version in the package (e.g. `_2.12` for Scala 2.12, `3.5.0` for Spark 3.5). Metrics are exposed on port 8000 (`events_scored_total`, `anomalies_flagged_total`).

### PSI (Population Stability Index) thresholds

The drift monitor exposes `psi_amount` on port 8002, comparing the distribution of `Amount` in the last 20k scored events to a baseline from normal (Class=0) data. Use these thresholds to interpret drift:

| PSI        | Interpretation  |
|-----------|------------------|
| **&lt; 0.1**  | Stable           |
| **0.1–0.2**   | Moderate drift   |
| **&gt; 0.2**  | Significant drift |

---

Prometheus config: `monitoring/prometheus.yml`. Start Prometheus with:

```bash
prometheus --config.file=monitoring/prometheus.yml
```
