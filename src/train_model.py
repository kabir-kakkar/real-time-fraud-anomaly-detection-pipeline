#!/usr/bin/env python3
from pathlib import Path

import joblib
import pandas as pd
from sklearn.ensemble import IsolationForest
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import RobustScaler

FEATURE_COLS = [f"V{i}" for i in range(1, 29)] + ["Amount"]
CONTAMINATION = 0.01


def main():
    root = Path(__file__).resolve().parent.parent
    csv_path = root / "data" / "creditcard.csv"
    out_path = root / "model.joblib"

    df = pd.read_csv(csv_path)
    train_df = df[df["Class"] == 0][FEATURE_COLS]
    X = train_df.to_numpy()
    training_rows = len(X)

    pipeline = Pipeline(
        [
            ("scaler", RobustScaler()),
            ("isolation_forest", IsolationForest(contamination=CONTAMINATION, random_state=42)),
        ]
    )
    pipeline.fit(X)

    joblib.dump({"model": pipeline, "feature_cols": FEATURE_COLS}, out_path)

    print("training_rows:", training_rows)
    print("contamination used:", CONTAMINATION)
    print("file saved path:", out_path)


if __name__ == "__main__":
    main()
