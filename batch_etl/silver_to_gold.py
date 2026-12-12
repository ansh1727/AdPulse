"""Silver -> Gold Batch ETL producing business-ready Parquet marts."""

from __future__ import annotations

from pathlib import Path
from typing import Any
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from config import GOLD_DIR, SILVER_DIR


def run_silver_to_gold(
    silver_dir: Path = SILVER_DIR,
    gold_dir: Path = GOLD_DIR,
) -> dict[str, Any]:
    silver_file = silver_dir / "silver_events.parquet"
    if not silver_file.exists():
        return {"status": "empty", "campaigns": [], "top_h3": []}

    df = pq.read_table(silver_file).to_pandas()
    if df.empty:
        return {"status": "empty", "campaigns": [], "top_h3": []}

    gold_dir.mkdir(parents=True, exist_ok=True)

    # 1. Gold Campaign Performance
    camp_df = (
        df.groupby(["campaign_id", "campaign_name", "advertiser"], as_index=False)
        .agg(
            impressions=("event_id", "count"),
            clicks=("is_click", "sum"),
            conversions=("is_conversion", "sum"),
            total_spend_usd=("cost_usd", "sum"),
            avg_pred_ctr=("pred_ctr", "mean") if "pred_ctr" in df.columns else ("is_click", "mean"),
            fraud_events=("fraud_flag", "sum"),
        )
    )
    camp_df["actual_ctr_pct"] = (camp_df["clicks"] / camp_df["impressions"] * 100).round(2)
    camp_df["pred_ctr_pct"] = (camp_df["avg_pred_ctr"] * 100).round(2)
    camp_df["total_spend_usd"] = camp_df["total_spend_usd"].round(2)
    camp_df = camp_df.sort_values("impressions", ascending=False)
    pq.write_table(pa.Table.from_pandas(camp_df, preserve_index=False), gold_dir / "gold_campaign_performance.parquet")

    # 2. Gold H3 Geo Performance
    h3_df = (
        df.groupby(["h3_index", "city"], as_index=False)
        .agg(
            impressions=("event_id", "count"),
            clicks=("is_click", "sum"),
            total_spend_usd=("cost_usd", "sum"),
        )
    )
    h3_df["actual_ctr_pct"] = (h3_df["clicks"] / h3_df["impressions"] * 100).round(2)
    h3_df["total_spend_usd"] = h3_df["total_spend_usd"].round(2)
    h3_df = h3_df.sort_values("impressions", ascending=False)
    pq.write_table(pa.Table.from_pandas(h3_df, preserve_index=False), gold_dir / "gold_h3_geo.parquet")

    # 3. Gold Device & Hourly Breakdown
    dev_df = (
        df.groupby(["hour_of_day", "device_type"], as_index=False)
        .agg(impressions=("event_id", "count"), clicks=("is_click", "sum"))
    )
    dev_df["actual_ctr_pct"] = (dev_df["clicks"] / dev_df["impressions"] * 100).round(2)
    pq.write_table(pa.Table.from_pandas(dev_df, preserve_index=False), gold_dir / "gold_device_hourly.parquet")

    return {
        "status": "ok",
        "gold_tables": [
            "gold_campaign_performance.parquet",
            "gold_h3_geo.parquet",
            "gold_device_hourly.parquet",
        ],
        "campaigns": camp_df.head(10).to_dict(orient="records"),
        "top_h3": h3_df.head(10).to_dict(orient="records"),
    }
