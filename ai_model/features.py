"""Avazu + Criteo + H3 feature extraction and ultra-fast hashing."""

from __future__ import annotations

import zlib
from typing import Any, Mapping, Sequence
import numpy as np

HASH_DIM = 256
NUMERIC_KEYS = [f"I{i}" for i in range(1, 14)]  # Criteo I1..I13
CATEGORICAL_KEYS = [
    "C1",
    "banner_pos",
    "site_category",
    "app_category",
    "device_type",
    "device_conn_type",
    "C14",
    "C15",
    "C16",
    "h3_index",
    "campaign_id",
    "hour_of_day",
    "criteo_c1",
    "criteo_c2",
    "criteo_c3",
]
TOTAL_DIM = len(NUMERIC_KEYS) + HASH_DIM


def _hash_bucket(key: str, val: Any) -> int:
    raw = f"{key}={val}".encode("utf-8")
    return zlib.crc32(raw) % HASH_DIM


def extract_feature_matrix(
    events: Sequence[Mapping[str, Any]],
    num_mean: np.ndarray | None = None,
    num_scale: np.ndarray | None = None,
) -> np.ndarray:
    """Convert a batch of event dicts into a dense float32 feature matrix (N, TOTAL_DIM)."""
    n = len(events)
    X = np.zeros((n, TOTAL_DIM), dtype=np.float32)
    n_num = len(NUMERIC_KEYS)

    for row_idx, ev in enumerate(events):
        # Criteo-style numeric features I1..I13 (log1p compressed)
        for col_idx, k in enumerate(NUMERIC_KEYS):
            v = ev.get(k, 0.0)
            if v is not None and v > 0:
                X[row_idx, col_idx] = np.log1p(float(v))

        # Avazu + H3 + Criteo categoricals via feature hashing
        for k in CATEGORICAL_KEYS:
            v = ev.get(k)
            if v is not None:
                bucket = _hash_bucket(k, v)
                X[row_idx, n_num + bucket] += 1.0

    if num_mean is not None and num_scale is not None:
        X[:, :n_num] = (X[:, :n_num] - num_mean) / np.where(num_scale == 0, 1.0, num_scale)

    return X
