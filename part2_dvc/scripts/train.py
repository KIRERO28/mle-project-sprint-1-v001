"""Fit a baseline model on apartment characteristics to predict the price."""
from pathlib import Path

import joblib
import numpy as np
import pandas as pd
import yaml
from sklearn.compose import ColumnTransformer, TransformedTargetRegressor
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import OneHotEncoder


EXCLUDED = ["flat_id", "building_id", "price"]


def features(data):
    return data.drop(columns=EXCLUDED)


def main():
    params = yaml.safe_load(Path("params.yaml").read_text())["model"]
    train = pd.read_csv("data/train.csv")
    encoder = ColumnTransformer(
        [("building_type", OneHotEncoder(handle_unknown="ignore", sparse_output=False), ["building_type_int"])],
        remainder="passthrough",
    )
    estimator = HistGradientBoostingRegressor(early_stopping=False, **params)
    model = make_pipeline(
        encoder,
        TransformedTargetRegressor(regressor=estimator, func=np.log1p, inverse_func=np.expm1),
    )
    model.fit(features(train), train["price"])
    joblib.dump(model, "models/model.joblib", compress=3)


if __name__ == "__main__":
    main()
