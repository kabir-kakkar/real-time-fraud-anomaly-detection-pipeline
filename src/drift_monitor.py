#!/usr/bin/env python3
"""
Drift monitor: consume scored_transactions, maintain rolling window of amounts,
compute PSI vs baseline (Class=0 from creditcard.csv) and expose psi_amount on Prometheus.
"""
import argparse
import json
import math
import threading
import time
from collections import deque
from pathlib import Path

import numpy as np
import pandas as pd
from confluent_kafka import Consumer
from prometheus_client import Gauge, start_http_server

ROOT = Path(__file__).resolve().parent.parent
N_BINS = 10
EPS = 1e-6
MIN_POINTS_PSI = 2000
PSI_INTERVAL_SEC = 10

PSI_AMOUNT = Gauge("psi_amount", "Population Stability Index for Amount (rolling vs baseline)")


def load_baseline_amount_histogram(csv_path: Path, sample_n: int = 200_000, n_bins: int = N_BINS):
    """Load Class=0 rows, sample sample_n, compute quantile bin edges and baseline % per bin."""
    df = pd.read_csv(csv_path)
    normal = df[df["Class"] == 0]["Amount"]
    if len(normal) > sample_n:
        normal = normal.sample(n=sample_n, random_state=42)
    amounts = normal.to_numpy()
    edges = np.percentile(amounts, np.linspace(0, 100, n_bins + 1))
    edges[0] = -np.inf
    edges[-1] = np.inf
    counts, _ = np.histogram(amounts, bins=edges)
    baseline_pct = counts / counts.sum()
    return edges, baseline_pct


def psi_from_bins(current_counts: np.ndarray, baseline_pct: np.ndarray, eps: float = EPS) -> float:
    """PSI = sum (actual_pct - expected_pct) * ln(actual_pct / expected_pct)."""
    n = current_counts.sum()
    if n == 0:
        return 0.0
    actual_pct = current_counts / n
    total = 0.0
    for a, e in zip(actual_pct, baseline_pct):
        e = max(e, eps)
        a = max(a, eps)
        total += (a - e) * math.log(a / e)
    return total


def run_consumer(args):
    bootstrap = args.bootstrap
    topic = args.topic
    window_max = args.window_max

    csv_path = ROOT / "data" / "creditcard.csv"
    edges, baseline_pct = load_baseline_amount_histogram(csv_path)

    window: deque = deque(maxlen=window_max)
    last_psi_time = [time.monotonic()]

    conf = {
        "bootstrap.servers": bootstrap,
        "group.id": "drift-monitor",
        "auto.offset.reset": "latest",
    }
    consumer = Consumer(conf)
    consumer.subscribe([topic])

    try:
        while True:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                continue
            try:
                data = json.loads(msg.value().decode("utf-8"))
                amount = data.get("amount")
                if amount is not None:
                    window.append(float(amount))
            except (json.JSONDecodeError, KeyError, TypeError):
                continue

            now = time.monotonic()
            if now - last_psi_time[0] >= PSI_INTERVAL_SEC and len(window) >= MIN_POINTS_PSI:
                last_psi_time[0] = now
                arr = np.array(window, dtype=float)
                current_counts, _ = np.histogram(arr, bins=edges)
                psi = psi_from_bins(current_counts, baseline_pct)
                PSI_AMOUNT.set(psi)
    finally:
        consumer.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--topic", default="scored_transactions")
    parser.add_argument("--window-max", type=int, default=20_000)
    args = parser.parse_args()

    start_http_server(8002)
    run_consumer(args)


if __name__ == "__main__":
    main()
