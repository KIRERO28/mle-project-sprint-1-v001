"""Split apartments by building so buildings never occur in both datasets."""
from pathlib import Path

import pandas as pd
import yaml
from sklearn.model_selection import GroupShuffleSplit


def main():
    params = yaml.safe_load(Path("params.yaml").read_text())["split"]
    # PostgreSQL writes boolean values as t and f in CSV.
    data = pd.read_csv(
        "data/flats_buildings_clean.csv", true_values=["t"], false_values=["f"]
    )
    if data.empty or not data["flat_id"].is_unique or data["building_id"].isna().any():
        raise ValueError("Expected a nonempty dataset with unique flat IDs and known buildings")
    splitter = GroupShuffleSplit(
        n_splits=1,
        test_size=params["test_size"],
        random_state=params["random_state"],
    )
    train_idx, test_idx = next(splitter.split(data, groups=data["building_id"]))
    train = data.iloc[train_idx]
    test = data.iloc[test_idx]
    if set(train["building_id"]).intersection(test["building_id"]):
        raise ValueError("Buildings overlap between training and test datasets")
    train.to_csv("data/train.csv", index=False)
    test.to_csv("data/test.csv", index=False)
    print(f"Split: {len(train)} train rows, {len(test)} test rows")


if __name__ == "__main__":
    main()
