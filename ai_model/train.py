"""Offline CTR model trainer on Avazu + Criteo + H3 feature space."""

from __future__ import annotations

import json
import time
from pathlib import Path
import numpy as np
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import log_loss, roc_auc_score
from sklearn.model_selection import train_test_split

from config import ARTIFACTS_DIR
from ai_model.features import NUMERIC_KEYS, extract_feature_matrix


def _generate_training_data(n_samples: int = 40000, seed: int = 42):
    rng = np.random.default_rng(seed)

    site_cats = ["news", "social", "gaming", "ecommerce", "video", "finance"]
    app_cats = ["utility", "entertainment", "shopping", "social", "sports"]
    campaigns = [f"cmp_{i:03d}" for i in range(1, 16)]
    h3_pool = [
        "872a10728ffffff", "872a10729ffffff", "872830828ffffff",
        "87195da49ffffff", "8760145b2ffffff", "8760145b3ffffff",
        "8742a9c41ffffff", "872681b4dffffff",
    ]

    events = []
    logits = np.full(n_samples, -2.15, dtype=np.float64)

    for i in range(n_samples):
        banner_pos = int(rng.choice([0, 1, 2, 3], p=[0.55, 0.30, 0.10, 0.05]))
        device_type = int(rng.choice([0, 1, 4, 5], p=[0.1, 0.72, 0.15, 0.03]))
        conn_type = int(rng.choice([0, 2, 3, 5], p=[0.45, 0.30, 0.18, 0.07]))
        site_cat = str(rng.choice(site_cats))
        app_cat = str(rng.choice(app_cats))
        camp = str(rng.choice(campaigns))
        h3_idx = str(rng.choice(h3_pool))
        hour = int(rng.integers(0, 24))

        i1 = int(rng.poisson(4))
        i2 = int(rng.exponential(15))
        i3 = int(rng.poisson(12))
        i4 = int(rng.poisson(3))
        i5 = int(rng.exponential(1200))
        i6 = int(rng.exponential(35))
        i7 = int(rng.poisson(6))
        i8 = int(rng.poisson(8))
        i9 = int(rng.exponential(50))
        i10 = int(rng.binomial(1, 0.35))
        i11 = int(rng.poisson(2))
        i12 = int(rng.poisson(1))
        i13 = int(rng.poisson(5))

        ev = {
            "C1": int(rng.choice([1001, 1002, 1005, 1007, 1010])),
            "banner_pos": banner_pos,
            "site_category": site_cat,
            "app_category": app_cat,
            "device_type": device_type,
            "device_conn_type": conn_type,
            "C14": int(rng.integers(15000, 15025)),
            "C15": int(rng.choice([300, 320, 728])),
            "C16": int(rng.choice([50, 250, 90])),
            "h3_index": h3_idx,
            "campaign_id": camp,
            "hour_of_day": hour,
            "criteo_c1": f"cc1_{rng.integers(0, 20)}",
            "criteo_c2": f"cc2_{rng.integers(0, 15)}",
            "criteo_c3": f"cc3_{rng.integers(0, 12)}",
            "I1": i1, "I2": i2, "I3": i3, "I4": i4, "I5": i5,
            "I6": i6, "I7": i7, "I8": i8, "I9": i9, "I10": i10,
            "I11": i11, "I12": i12, "I13": i13,
        }
        events.append(ev)

        # Realistic CTR ground-truth signal
        score = -2.15
        if banner_pos == 1:
            score += 0.55
        if device_type == 1:
            score += 0.25
        if site_cat in ("ecommerce", "gaming"):
            score += 0.40
        if app_cat == "shopping":
            score += 0.35
        if 18 <= hour <= 22:
            score += 0.30
        if h3_idx in ("872a10728ffffff", "8760145b2ffffff"):
            score += 0.35
        score += 0.18 * np.log1p(i3) - 0.08 * np.log1p(i5) + 0.25 * i10
        logits[i] = score

    probs = 1.0 / (1.0 + np.exp(-logits))
    y = rng.binomial(1, probs)
    return events, y


def train_and_save(output_dir: Path = ARTIFACTS_DIR, n_samples: int = 40000) -> dict:
    """Train the CTR model and export vectorized NumPy weights for sub-ms scoring."""
    output_dir.mkdir(parents=True, exist_ok=True)
    t0 = time.perf_counter()

    events, y = _generate_training_data(n_samples=n_samples)
    X_raw = extract_feature_matrix(events)

    n_num = len(NUMERIC_KEYS)
    num_mean = X_raw[:, :n_num].mean(axis=0)
    num_scale = X_raw[:, :n_num].std(axis=0)
    num_scale = np.where(num_scale < 1e-6, 1.0, num_scale)

    X = X_raw.copy()
    X[:, :n_num] = (X[:, :n_num] - num_mean) / num_scale

    X_train, X_val, y_train, y_val = train_test_split(
        X, y, test_size=0.2, random_state=42, stratify=y
    )

    clf = LogisticRegression(C=1.0, max_iter=300, solver="lbfgs")
    clf.fit(X_train, y_train)

    val_probs = clf.predict_proba(X_val)[:, 1]
    auc = float(roc_auc_score(y_val, val_probs))
    ll = float(log_loss(y_val, val_probs))

    weights = clf.coef_[0].astype(np.float32)
    bias = np.float32(clf.intercept_[0])

    weights_path = output_dir / "ctr_weights.npz"
    np.savez(
        weights_path,
        weights=weights,
        bias=bias,
        num_mean=num_mean.astype(np.float32),
        num_scale=num_scale.astype(np.float32),
    )

    meta = {
        "model_type": "LogisticRegression-Avazu-Criteo-H3",
        "n_samples": n_samples,
        "positive_rate": float(y.mean()),
        "val_roc_auc": round(auc, 4),
        "val_log_loss": round(ll, 4),
        "feature_dim": int(X.shape[1]),
        "train_seconds": round(time.perf_counter() - t0, 2),
        "weights_path": str(weights_path),
    }
    (output_dir / "model_meta.json").write_text(json.dumps(meta, indent=2))
    return meta


if __name__ == "__main__":
    result = train_and_save()
    print(json.dumps(result, indent=2))
