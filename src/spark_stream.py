#!/usr/bin/env python3
"""
Spark Structured Streaming job: read transactions from Kafka, add window features,
score with IsolationForest, write scored events to Kafka.
Run with spark-submit and the Kafka connector (see README).
"""
import shutil
import sys
from pathlib import Path

# Spark imports (required when run via spark-submit)
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, MapType, StringType, StructField, StructType

ROOT = Path(__file__).resolve().parent.parent
FEATURE_COLS = [f"V{i}" for i in range(1, 29)] + ["Amount"]

# JSON schema for transaction events (Kafka value)
VALUE_SCHEMA = StructType(
    [
        StructField("transaction_id", StringType()),
        StructField("user_id", StringType()),
        StructField("event_time", StringType()),
        StructField("amount", DoubleType()),
        StructField("features", MapType(StringType(), DoubleType())),
        StructField("label", IntegerType()),
        StructField("time", DoubleType()),
    ]
)


def _check_spark_submit():
    if not shutil.which("spark-submit"):
        print(
            "spark-submit not found. Install Apache Spark and run the job with the Kafka connector, e.g.:\n"
            "  spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1 \\\n"
            "    src/spark_stream.py --bootstrap localhost:9092 --in-topic transactions \\\n"
            "    --out-topic scored_transactions --threshold 0.20\n"
            "See README 'Running Spark job' for full options.",
            file=sys.stderr,
        )
        sys.exit(1)


def main():
    import argparse
    import joblib
    import numpy as np

    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--in-topic", default="transactions")
    parser.add_argument("--out-topic", default="scored_transactions")
    parser.add_argument("--threshold", type=float, default=0.20)
    args = parser.parse_args()

    _check_spark_submit()

    # Prometheus on driver (port 8000)
    try:
        from prometheus_client import Counter, Gauge, start_http_server

        events_scored = Counter("events_scored_total", "Total events scored")
        anomalies_flagged = Counter("anomalies_flagged_total", "Total anomalies flagged")
        start_http_server(8000)
    except Exception:
        events_scored = anomalies_flagged = None

    spark = SparkSession.builder.getOrCreate()
    checkpoint = str(ROOT / "checkpoints" / "fraud_stream")
    model_path = str(ROOT / "model.joblib")

    artifact = joblib.load(model_path)
    pipeline = artifact["model"]
    feature_cols = artifact["feature_cols"]
    bc_model = spark.sparkContext.broadcast(pipeline)

    # Pandas UDF: input array of 29 floats per row -> anomaly_score = -decision_function(X)
    @F.pandas_udf(DoubleType())
    def score_udf(feature_arr):
        import pandas as pd

        X = np.array(feature_arr.tolist(), dtype=np.float64)
        scores = -bc_model.value.decision_function(X)
        return pd.Series(scores.astype(float))

    # Read from Kafka
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap)
        .option("subscribe", args.in_topic)
        .option("startingOffsets", "latest")
        .load()
    )
    parsed = raw.select(
        F.from_json(F.col("value").cast("string"), VALUE_SCHEMA).alias("data")
    ).select("data.*")

    events = (
        parsed.withColumn("event_ts", F.to_timestamp(F.col("event_time")))
        .withWatermark("event_ts", "10 minutes")
    )

    # Single stream: one event-time column (event_ts). Window stats omitted to avoid
    # stream-stream join which would add a second event-time column (win).
    joined = events.withColumn("txn_count_5m", F.lit(None).cast("long")).withColumn(
        "avg_amount_5m", F.lit(None).cast("double")
    )

    # Feature array: V1..V28 from map + amount (same order as training)
    feature_arr = F.array(
        *[F.col("features").getItem(c) for c in FEATURE_COLS[:-1]],
        F.col("amount"),
    )
    scored = joined.withColumn("anomaly_score", score_udf(feature_arr)).withColumn(
        "anomaly", F.col("anomaly_score") >= args.threshold
    )

    # Output schema for Kafka (JSON value)
    out_cols = [
        "transaction_id",
        "user_id",
        "event_time",
        "event_ts",
        "amount",
        "txn_count_5m",
        "avg_amount_5m",
        "anomaly_score",
        "anomaly",
        "label",
    ]

    def write_batch(batch_df, batch_id):
        if batch_df.isEmpty():
            return
        if events_scored is not None:
            row = batch_df.agg(
                F.count("*").alias("n"),
                F.sum(F.when(F.col("anomaly"), 1).otherwise(0)).alias("anom"),
            ).collect()[0]
            events_scored.inc(row["n"])
            anomalies_flagged.inc(row["anom"])
        out = batch_df.select(
            F.to_json(
                F.struct(*[F.col(c).alias(c) for c in out_cols])
            ).alias("value")
        )
        out.write.format("kafka").option(
            "kafka.bootstrap.servers", args.bootstrap
        ).option("topic", args.out_topic).mode("append").save()

    query = (
        scored.writeStream.option("checkpointLocation", checkpoint)
        .foreachBatch(write_batch)
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
