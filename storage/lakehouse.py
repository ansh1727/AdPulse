"""Parquet Lakehouse utilities for Bronze, Silver, and Gold layers."""

from __future__ import annotations

import threading
import time
import uuid
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from config import BRONZE_DIR

_write_lock = threading.Lock()


def write_bronze_parquet(events: list[dict[str, Any]], bronze_dir: Path = BRONZE_DIR) -> Path | None:
    """Write a micro-batch of scored events to Bronze Parquet partitioned by date."""
    if not events:
        return None
    day_str = time.strftime("%Y-%m-%d")
    part_dir = bronze_dir / f"dt={day_str}"
    part_dir.mkdir(parents=True, exist_ok=True)
    out_file = part_dir / f"part-{int(time.time() * 1000)}-{uuid.uuid4().hex[:6]}.parquet"

    df = pd.DataFrame(events)
    table = pa.Table.from_pandas(df, preserve_index=False)
    with _write_lock:
        pq.write_table(table, out_file, compression="snappy")
    return out_file


def read_parquet_dir(directory: Path, max_files: int = 200) -> pd.DataFrame:
    """Read Parquet files from a lakehouse directory (recursive)."""
    if not directory.exists():
        return pd.DataFrame()
    files = sorted(directory.rglob("*.parquet"))
    if not files:
        return pd.DataFrame()
    files = files[-max_files:]
    tables = [pq.read_table(f) for f in files]
    return pa.concat_tables(tables).to_pandas()
