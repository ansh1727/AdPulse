"""Bronze -> Silver Batch ETL with schema validation, deduplication, and quarantine."""

from __future__ import annotations

from pathlib import Path
from typing import Any
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from config import BRONZE_DIR, QUARANTINE_DIR, SILVER_DIR
from storage.lakehouse import read_parquet_dir


def run_bronze_to_silver(
    bronze_dir: Path = BRONZE_DIR,
    silver_dir: Path = SILVER_DIR,
    quarantine_dir: Path = QUARANTINE_DIR,
) -> dict[str, Any]:
    df = read_parquet_dir(bronze_dir)
    if df.empty:
        return {
            "status": "empty",
            "raw_count": 0,
            "valid_count": 0,
            "quarantined_count": 0,
            "duplicates_removed": 0,
            "quality_pass_rate": 100.0,
        }

    raw_count = len(df)

    # Data quality validation mask
    valid_mask = (
        df["event_id"].notna()
        & df["campaign_id"].notna()
        & df["h3_index"].astype(str).str.len().ge(14)
        & (df["bid_usd"] >= 0)
        & (df["cost_usd"] >= 0)
    )
    if "pred_ctr" in df.columns:
        valid_mask = valid_mask & df["pred_ctr"].between(0.0, 1.0)

    bad_df = df[~valid_mask]
    clean_df = df[valid_mask].copy()

    quarantined_count = len(bad_df)
    if quarantined_count > 0:
        quarantine_dir.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_pandas(bad_df, preserve_index=False), quarantine_dir / "quarantine.parquet")

    # Deduplicate by event_id
    before_dedup = len(clean_df)
    clean_df = clean_df.drop_duplicates(subset=["event_id"], keep="first")
    duplicates_removed = before_dedup - len(clean_df)

    # Enrich Silver columns
    clean_df["event_dt"] = pd.to_datetime(clean_df["event_ts"], unit="ms", utc=True).dt.strftime("%Y-%m-%d %H:00:00")

    silver_dir.mkdir(parents=True, exist_ok=True)
    pq.write_table(
        pa.Table.from_pandas(clean_df, preserve_index=False),
        silver_dir / "silver_events.parquet",
        compression="snappy",
    )

    valid_count = len(clean_df)
    pass_rate = round((valid_count / max(1, raw_count)) * 100.0, 2)
    return {
        "status": "ok",
        "raw_count": raw_count,
        "valid_count": valid_count,
        "quarantined_count": quarantined_count,
        "duplicates_removed": duplicates_removed,
        "quality_pass_rate": pass_rate,
    }
