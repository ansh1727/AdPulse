"""End-to-end test suite for AdPulse 7-layer Big Data platform."""

from __future__ import annotations

import time
from pathlib import Path

from fastapi.testclient import TestClient

from ai_model.scorer import CTRScorer
from batch_etl.bronze_to_silver import run_bronze_to_silver
from batch_etl.silver_to_gold import run_silver_to_gold
from ingestion.broker import LocalPartitionedBus
from simulator.generator import AdEventGenerator
from storage.hot_store import HotStore
from storage.lakehouse import write_bronze_parquet
from stream_etl.worker import StreamWorkerPool


def test_ai_scorer_latency_and_bounds():
    scorer = CTRScorer()
    gen = AdEventGenerator(pool_size=200)
    batch = gen.generate_batch(250)
    probs, latency_ms = scorer.score_batch(batch)
    assert len(probs) == 250
    assert (probs >= 0.0).all() and (probs <= 1.0).all()
    assert latency_ms < 500.0  # Hackathon AI scoring p95 < 500ms SLA


def test_simulator_throughput_5000_eps():
    gen = AdEventGenerator(pool_size=500)
    t0 = time.perf_counter()
    events = gen.generate_batch(5000)
    dt = time.perf_counter() - t0
    assert len(events) == 5000
    assert dt < 1.0, f"Generator took {dt:.3f}s for 5000 events (must be < 1.0s)"
    sample = events[0]
    assert len(sample["h3_index"]) >= 15
    assert "I1" in sample and "C1" in sample and "banner_pos" in sample


def test_worker_kill_failover_zero_data_loss():
    bus = LocalPartitionedBus(num_partitions=6)
    scorer = CTRScorer()
    hot_store = HotStore(use_redis=False)
    pool = StreamWorkerPool(bus, scorer, hot_store, num_workers=3)
    pool.start_all()

    gen = AdEventGenerator(pool_size=200)
    events = gen.generate_batch(1000)
    bus.publish_batch(events[:500])

    # Kill worker-2 mid-stream and publish remaining 500 events
    res = pool.kill_worker("worker-2")
    assert res["ok"] is True
    bus.publish_batch(events[500:])

    # Wait up to 3s for surviving workers to drain all 1,000 events
    deadline = time.time() + 3.0
    while time.time() < deadline and bus.total_committed < 1000:
        time.sleep(0.05)

    pool.stop_all()
    assert bus.total_produced == 1000
    assert bus.total_committed == 1000
    assert bus.get_metrics()["total_lag"] == 0


def test_batch_etl_bronze_silver_gold_quality(tmp_path: Path):
    bronze = tmp_path / "bronze"
    silver = tmp_path / "silver"
    gold = tmp_path / "gold"
    quarantine = tmp_path / "quarantine"

    gen = AdEventGenerator(pool_size=100)
    scorer = CTRScorer()
    batch = gen.generate_batch(50)
    probs, _ = scorer.score_batch(batch)
    for idx, ev in enumerate(batch):
        ev["pred_ctr"] = float(probs[idx])

    # Inject 1 duplicate and 1 invalid negative-bid record
    dup = dict(batch[0])
    bad = dict(batch[1])
    bad["bid_usd"] = -5.0
    bad["event_id"] = "bad_row_001"

    write_bronze_parquet(batch + [dup, bad], bronze_dir=bronze)

    silver_rep = run_bronze_to_silver(bronze_dir=bronze, silver_dir=silver, quarantine_dir=quarantine)
    assert silver_rep["raw_count"] == 52
    assert silver_rep["quarantined_count"] == 1
    assert silver_rep["duplicates_removed"] == 1
    assert silver_rep["valid_count"] == 50

    gold_rep = run_silver_to_gold(silver_dir=silver, gold_dir=gold)
    assert gold_rep["status"] == "ok"
    assert (gold / "gold_campaign_performance.parquet").exists()
    assert (gold / "gold_h3_geo.parquet").exists()
    assert (gold / "gold_device_hourly.parquet").exists()


def test_fastapi_endpoints():
    from api_gateway.main import app

    with TestClient(app) as client:
        r = client.get("/api/health")
        assert r.status_code == 200
        assert r.json()["status"] == "ok"

        pred = client.post("/api/predict", json={"banner_pos": 1, "site_category": "ecommerce", "I3": 25})
        assert pred.status_code == 200
        body = pred.json()
        assert 0.0 <= body["predicted_ctr"] <= 1.0
        assert body["ai_latency_ms"] < 500.0
