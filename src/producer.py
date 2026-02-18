#!/usr/bin/env python3
import argparse
import time
from pathlib import Path

import pandas as pd
from confluent_kafka import Producer
from prometheus_client import Counter, Gauge, start_http_server

from common import CSV_COLUMNS, row_to_event, to_json_bytes

EVENTS_SENT_TOTAL = Counter("events_sent_total", "Total events sent to Kafka")
PRODUCER_SEND_RATE_EPS = Gauge("producer_send_rate_eps", "Producer send rate (events per second)")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap", default="localhost:9092", help="Kafka bootstrap servers")
    parser.add_argument("--topic", default="transactions", help="Kafka topic")
    parser.add_argument("--target-eps", type=int, default=1500, help="Target events per second")
    args = parser.parse_args()

    csv_path = Path(__file__).resolve().parent.parent / "data" / "creditcard.csv"
    df = pd.read_csv(csv_path, usecols=CSV_COLUMNS)
    df = df.sample(frac=1, random_state=42).reset_index(drop=True)
    rows = list(df.itertuples(index=False, name=None))
    columns = CSV_COLUMNS
    n = len(rows)

    start_http_server(8001)

    conf = {
        "bootstrap.servers": args.bootstrap,
        "compression.type": "snappy",
        "linger.ms": 10,
        "batch.size": 32768,
    }
    producer = Producer(conf)

    interval = 1.0 / args.target_eps
    last_ts = time.perf_counter()
    sent_last_sec = 0
    idx = 0

    try:
        while True:
            t_iter = time.perf_counter()
            row_values = rows[idx % n]
            row = pd.Series(dict(zip(columns, row_values)))
            event = row_to_event(row)
            producer.produce(args.topic, value=to_json_bytes(event))
            producer.poll(0)
            idx += 1
            EVENTS_SENT_TOTAL.inc()
            sent_last_sec += 1

            now = time.perf_counter()
            if now - last_ts >= 1.0:
                rate = sent_last_sec / (now - last_ts)
                PRODUCER_SEND_RATE_EPS.set(rate)
                sent_last_sec = 0
                last_ts = now

            elapsed = now - t_iter
            if elapsed < interval:
                time.sleep(interval - elapsed)
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush()


if __name__ == "__main__":
    main()
