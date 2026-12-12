"""Orchestrate full Bronze -> Silver -> Gold Batch ETL pipeline."""

from __future__ import annotations

import json
import time
from typing import Any

from batch_etl.bronze_to_silver import run_bronze_to_silver
from batch_etl.silver_to_gold import run_silver_to_gold
from config import GOLD_DIR


def run_full_batch_etl() -> dict[str, Any]:
    t0 = time.perf_counter()
    silver_report = run_bronze_to_silver()
    gold_report = run_silver_to_gold()
    summary = {
        "run_ts": time.strftime("%Y-%m-%d %H:%M:%S"),
        "duration_ms": round((time.perf_counter() - t0) * 1000.0, 2),
        "silver": silver_report,
        "gold": gold_report,
    }
    GOLD_DIR.mkdir(parents=True, exist_ok=True)
    (GOLD_DIR / "gold_summary.json").write_text(json.dumps(summary, indent=2))
    return summary


if __name__ == "__main__":
    print(json.dumps(run_full_batch_etl(), indent=2))
