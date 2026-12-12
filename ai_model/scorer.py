"""Ultra-low-latency vectorized CTR scorer (p95 << 500ms target)."""

from __future__ import annotations

import json
import threading
import time
from pathlib import Path
from typing import Any, Mapping, Sequence
import numpy as np

from config import ARTIFACTS_DIR
from ai_model.features import extract_feature_matrix


class CTRScorer:
    """Thread-safe vectorized CTR inference engine using exported linear/logistic weights."""

    def __init__(self, artifacts_dir: Path = ARTIFACTS_DIR):
        self.artifacts_dir = artifacts_dir
        self._lock = threading.Lock()
        self._loaded = False
        self.weights: np.ndarray | None = None
        self.bias: float = 0.0
        self.num_mean: np.ndarray | None = None
        self.num_scale: np.ndarray | None = None
        self.meta: dict[str, Any] = {}
        self.load_or_train()

    def load_or_train(self) -> None:
        with self._lock:
            weights_path = self.artifacts_dir / "ctr_weights.npz"
            meta_path = self.artifacts_dir / "model_meta.json"
            if not weights_path.exists():
                from ai_model.train import train_and_save
                train_and_save(self.artifacts_dir)

            data = np.load(weights_path)
            self.weights = data["weights"].astype(np.float32)
            self.bias = float(data["bias"])
            self.num_mean = data["num_mean"].astype(np.float32)
            self.num_scale = data["num_scale"].astype(np.float32)
            if meta_path.exists():
                self.meta = json.loads(meta_path.read_text())
            self._loaded = True

    def score_batch(self, events: Sequence[Mapping[str, Any]]) -> tuple[np.ndarray, float]:
        """Score a batch of events. Returns (predicted_ctrs, latency_ms)."""
        if not events:
            return np.empty(0, dtype=np.float32), 0.0
        t0 = time.perf_counter()
        X = extract_feature_matrix(events, self.num_mean, self.num_scale)
        logits = np.clip(X @ self.weights + self.bias, -25.0, 25.0)
        probs = 1.0 / (1.0 + np.exp(-logits))
        latency_ms = (time.perf_counter() - t0) * 1000.0
        return probs, latency_ms

    def score_one(self, event: Mapping[str, Any]) -> tuple[float, float]:
        probs, latency_ms = self.score_batch([event])
        return float(probs[0]), latency_ms
