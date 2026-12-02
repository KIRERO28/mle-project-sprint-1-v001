"""Profile and clean the apartment dataset collected in Stage 1."""

import numpy as np
import pandas as pd
from psycopg2 import sql


PRICE_PER_SQM_MIN = 10_000
PRICE_PER_SQM_MAX = 10_000_000
CEILING_MIN_METRES = 2
CEILING_MAX_METRES = 6
AREA_TOLERANCE = 0.1


def read_flats(cursor, table):
    """Read the collected PostgreSQL table with its column names."""
    cursor.execute(sql.SQL("SELECT * FROM {} ORDER BY flat_id").format(table))
    return pd.DataFrame.from_records(
        cursor.fetchall(), columns=[column.name for column in cursor.description]
    )


def profile_flats(frame):
    """Count potential data problems without emitting apartment records."""
    return pd.Series({
        "rows": len(frame),
        "exact_duplicates": int(frame.duplicated().sum()),
        "repeated_flat_id": int(frame["flat_id"].dropna().duplicated().sum()),
        "null_cells": int(frame.isna().sum().sum()),
        "zero_living_area": int(frame["living_area"].eq(0).sum()),
        "zero_non_studio_kitchen_area": int(
            (frame["kitchen_area"].eq(0) & ~frame["studio"].fillna(False)).sum()
        ),
    })


def _relative_area_estimates(frame, column):
    ratios = frame[column] / frame["total_area"]
    group_ratios = ratios.groupby(
        [frame["studio"], frame["rooms"]], dropna=False
    ).transform("median")
    return group_ratios.fillna(ratios.median()) * frame["total_area"]


def clean_flats(frame):
    """Return a cleaned copy and a series of counts for the applied rules."""
    clean = frame.drop_duplicates().copy()
    report = {"exact_duplicates_removed": len(frame) - len(clean)}

    ids_present = clean[["flat_id", "building_id"]].notna().all(axis=1)
    measurements = clean[["price", "total_area"]]
    valid = (
        ids_present & np.isfinite(measurements).all(axis=1) & measurements.gt(0).all(axis=1)
    )
    report["invalid_required_rows_removed"] = int((~valid).sum())
    clean = clean.loc[valid].copy()

    duplicate_ids = clean["flat_id"].duplicated(keep=False)
    report["conflicting_flat_ids_removed"] = int(duplicate_ids.sum())
    clean = clean.loc[~duplicate_ids].copy()

    unit_price = clean["price"] / clean["total_area"]
    valid_price = unit_price.between(PRICE_PER_SQM_MIN, PRICE_PER_SQM_MAX)
    report["extreme_price_rows_removed"] = int((~valid_price).sum())
    clean = clean.loc[valid_price].copy()

    ceiling = clean["ceiling_height"]
    invalid_ceiling = ~ceiling.between(CEILING_MIN_METRES, CEILING_MAX_METRES)
    clean.loc[invalid_ceiling, "ceiling_height"] = ceiling.loc[~invalid_ceiling].median()
    report["ceiling_values_replaced"] = int(invalid_ceiling.sum())

    living = clean["living_area"]
    kitchen = clean["kitchen_area"]
    total = clean["total_area"]
    studio = clean["studio"].fillna(False)
    invalid_living = ~(living.gt(0) & living.lt(total))
    invalid_kitchen = ~(
        (kitchen.gt(0) | (studio & kitchen.eq(0))) & kitchen.lt(total)
    )
    inconsistent_sum = (
        ~(invalid_living | invalid_kitchen) & (living + kitchen).gt(total + AREA_TOLERANCE)
    )
    clean["living_area"] = living.mask(invalid_living | inconsistent_sum)
    clean["kitchen_area"] = kitchen.mask(invalid_kitchen | inconsistent_sum)

    living_estimate = _relative_area_estimates(clean, "living_area")
    kitchen_estimate = _relative_area_estimates(clean, "kitchen_area")
    kitchen_budget = clean["kitchen_area"].fillna(kitchen_estimate)
    clean["living_area"] = clean["living_area"].fillna(
        living_estimate.clip(upper=total - kitchen_budget)
    )
    clean["kitchen_area"] = clean["kitchen_area"].fillna(
        kitchen_estimate.clip(upper=total - clean["living_area"])
    )
    report["living_area_values_replaced"] = int((invalid_living | inconsistent_sum).sum())
    report["kitchen_area_values_replaced"] = int((invalid_kitchen | inconsistent_sum).sum())

    complete = clean.notna().all(axis=1)
    report["rows_with_remaining_nulls_removed"] = int((~complete).sum())
    clean = clean.loc[complete].reset_index(drop=True)
    report["output_rows"] = len(clean)
    return clean, pd.Series(report, dtype="int64")
