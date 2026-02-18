import json
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

BASE_DATETIME = datetime(2020, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
FEATURE_COLS = [f"V{i}" for i in range(1, 29)]
CSV_COLUMNS = ["Time"] + FEATURE_COLS + ["Amount", "Class"]


def row_to_event(row: pd.Series) -> dict:
    """Build a JSON-serializable event dict from a pandas row (Time, V1..V28, Amount, Class)."""
    time_sec = float(row["Time"])
    v1 = float(row["V1"])
    amount = float(row["Amount"])
    label = int(row["Class"])

    event_time = BASE_DATETIME.timestamp() + time_sec
    event_time_iso = datetime.fromtimestamp(event_time, tz=timezone.utc).isoformat()

    # Stable pseudo user_id from V1 bucket (e.g. 100 bins)
    bucket = int(v1 * 10) % 1000
    user_id = f"user_{bucket}"

    features = {k: float(row[k]) for k in FEATURE_COLS}

    return {
        "transaction_id": str(uuid.uuid4()),
        "user_id": user_id,
        "event_time": event_time_iso,
        "amount": amount,
        "features": features,
        "label": label,
        "time": time_sec,
    }


def load_row(csv_path: str | Path, row_index: int) -> dict:
    """Load a single row from creditcard.csv and return a JSON-serializable event dict."""
    path = Path(csv_path)
    if not path.is_absolute():
        path = Path(__file__).resolve().parent.parent / path
    skip = list(range(1, row_index + 1)) if row_index > 0 else []
    df = pd.read_csv(path, usecols=CSV_COLUMNS, skiprows=skip, nrows=1)
    return row_to_event(df.iloc[0])


def to_json_bytes(event: dict) -> bytes:
    """Serialize event dict to JSON bytes."""
    return json.dumps(event, default=_json_default).encode("utf-8")


def _json_default(obj):
    if hasattr(obj, "item"):
        return obj.item()
    raise TypeError(f"Object of type {type(obj).__name__} is not JSON serializable")
