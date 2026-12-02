"""Evaluate the trained model and a constant baseline on held-out buildings."""
from pathlib import Path
import json

import joblib
import numpy as np
import pandas as pd
from sklearn.metrics import mean_absolute_error, r2_score, root_mean_squared_error

from train import features


def scores(actual, predicted):
    return {
        "mae_rub": round(float(mean_absolute_error(actual, predicted)), 2),
        "rmse_rub": round(float(root_mean_squared_error(actual, predicted)), 2),
        "r2": round(float(r2_score(actual, predicted)), 6),
    }


def main():
    train = pd.read_csv("data/train.csv")
    test = pd.read_csv("data/test.csv")
    model = joblib.load("models/model.joblib")
    predicted = model.predict(features(test))
    if not np.isfinite(predicted).all():
        raise ValueError("Model produced a non-finite prediction")
    median = np.full(len(test), train["price"].median())
    result = {
        "model": scores(test["price"], predicted),
        "median_baseline": scores(test["price"], median),
        "split": {
            "train_rows": len(train),
            "test_rows": len(test),
            "train_buildings": int(train["building_id"].nunique()),
            "test_buildings": int(test["building_id"].nunique()),
        },
    }
    Path("cv_results/metrics.json").write_text(json.dumps(result, indent=2) + "\n")


if __name__ == "__main__":
    main()
