"""Real-time Hot Store (in-memory + optional Redis sync) for sub-second dashboard push."""

from __future__ import annotations

import json
import threading
import time
from collections import defaultdict, deque
from typing import Any
import numpy as np

from config import REDIS_URL, USE_REDIS


class HotStore:
    """Thread-safe real-time aggregations, latency histograms, and H3 geo state."""

    def __init__(self, use_redis: bool = USE_REDIS):
        self._lock = threading.Lock()
        self._redis = None
        if use_redis:
            try:
                import redis
                self._redis = redis.Redis.from_url(REDIS_URL, decode_responses=True)
                self._redis.ping()
            except Exception:
                self._redis = None

        self.total_events = 0
        self.total_impressions = 0
        self.total_clicks = 0
        self.total_conversions = 0
        self.total_spend_usd = 0.0
        self.total_fraud = 0
        self.pred_ctr_sum = 0.0

        self._e2e_latencies: deque[float] = deque(maxlen=2000)
        self._ai_latencies: deque[float] = deque(maxlen=2000)
        self._recent_events: deque[dict[str, Any]] = deque(maxlen=40)
        self._fraud_alerts: deque[dict[str, Any]] = deque(maxlen=15)

        self._campaigns: dict[str, dict[str, Any]] = {}
        self._h3_cells: dict[str, dict[str, Any]] = {}

        # Per-second sliding counters for EPS & timeseries
        self._sec_events = 0
        self._sec_clicks = 0
        self._sec_pred_ctr = 0.0
        self._last_tick = time.perf_counter()
        self.current_eps = 0.0
        self.timeseries: deque[dict[str, Any]] = deque(maxlen=60)

    def record_batch(
        self,
        events: list[dict[str, Any]],
        pred_ctrs: np.ndarray,
        ai_latency_ms: float,
    ) -> None:
        if not events:
            return
        now_ms = time.time() * 1000.0
        n = len(events)
        per_event_ai_ms = ai_latency_ms

        with self._lock:
            self.total_events += n
            self.total_impressions += n
            self._sec_events += n
            self._ai_latencies.append(per_event_ai_ms)

            for idx, ev in enumerate(events):
                p_ctr = float(pred_ctrs[idx])
                is_click = int(ev.get("is_click", 0))
                is_conv = int(ev.get("is_conversion", 0))
                cost = float(ev.get("cost_usd", 0.0))
                fraud = int(ev.get("fraud_flag", 0))

                self.total_clicks += is_click
                self.total_conversions += is_conv
                self.total_spend_usd += cost
                self.total_fraud += fraud
                self.pred_ctr_sum += p_ctr

                self._sec_clicks += is_click
                self._sec_pred_ctr += p_ctr

                e2e_ms = max(0.5, now_ms - float(ev.get("event_ts", now_ms)))
                if idx % 5 == 0 or n < 20:
                    self._e2e_latencies.append(e2e_ms)

                # Campaign aggregation
                cid = ev["campaign_id"]
                c_entry = self._campaigns.get(cid)
                if c_entry is None:
                    c_entry = {
                        "campaign_id": cid,
                        "campaign_name": ev["campaign_name"],
                        "advertiser": ev["advertiser"],
                        "impressions": 0,
                        "clicks": 0,
                        "conversions": 0,
                        "spend_usd": 0.0,
                        "pred_ctr_sum": 0.0,
                    }
                    self._campaigns[cid] = c_entry
                c_entry["impressions"] += 1
                c_entry["clicks"] += is_click
                c_entry["conversions"] += is_conv
                c_entry["spend_usd"] += cost
                c_entry["pred_ctr_sum"] += p_ctr

                # H3 spatial hex aggregation
                h3_idx = ev["h3_index"]
                h_entry = self._h3_cells.get(h3_idx)
                if h_entry is None:
                    h_entry = {
                        "h3_index": h3_idx,
                        "city": ev["city"],
                        "lat": ev["h3_lat"],
                        "lng": ev["h3_lng"],
                        "impressions": 0,
                        "clicks": 0,
                        "spend_usd": 0.0,
                        "pred_ctr_sum": 0.0,
                    }
                    self._h3_cells[h3_idx] = h_entry
                h_entry["impressions"] += 1
                h_entry["clicks"] += is_click
                h_entry["spend_usd"] += cost
                h_entry["pred_ctr_sum"] += p_ctr

                if fraud:
                    self._fraud_alerts.appendleft({
                        "event_id": ev["event_id"][:10],
                        "campaign_id": cid,
                        "city": ev["city"],
                        "h3_index": h3_idx,
                        "device_ip": ev["device_ip"],
                        "ts": int(now_ms),
                    })

            # Keep sample of most recent scored events for live feed
            for idx in range(min(3, n)):
                ev = events[idx]
                self._recent_events.appendleft({
                    "event_id": ev["event_id"][:10],
                    "event_type": ev["event_type"],
                    "campaign_name": ev["campaign_name"],
                    "city": ev["city"],
                    "h3_index": ev["h3_index"],
                    "site_category": ev["site_category"],
                    "device_model": ev["device_model"],
                    "bid_usd": ev["bid_usd"],
                    "pred_ctr": round(float(pred_ctrs[idx]), 4),
                    "is_click": ev["is_click"],
                    "fraud_flag": ev["fraud_flag"],
                })

            if self._redis is not None:
                try:
                    self._redis.hset("adpulse:kpis", mapping={
                        "total_events": self.total_events,
                        "total_clicks": self.total_clicks,
                        "total_spend_usd": round(self.total_spend_usd, 4),
                    })
                except Exception:
                    pass

    def tick_timeseries(self, consumer_lag: int) -> None:
        """Called periodically (~1s) to snapshot EPS and latency into timeseries."""
        with self._lock:
            now = time.perf_counter()
            dt = now - self._last_tick
            if dt < 0.85:
                return
            eps = round(self._sec_events / dt, 1)
            self.current_eps = eps
            actual_ctr = (self._sec_clicks / self._sec_events) if self._sec_events > 0 else 0.0
            pred_ctr = (self._sec_pred_ctr / self._sec_events) if self._sec_events > 0 else 0.0

            e2e_p95 = float(np.percentile(self._e2e_latencies, 95)) if self._e2e_latencies else 0.0
            ai_p95 = float(np.percentile(self._ai_latencies, 95)) if self._ai_latencies else 0.0

            self.timeseries.append({
                "ts": time.strftime("%H:%M:%S"),
                "eps": eps,
                "lag": consumer_lag,
                "e2e_p95_ms": round(e2e_p95, 2),
                "ai_p95_ms": round(ai_p95, 3),
                "actual_ctr": round(actual_ctr * 100, 2),
                "pred_ctr": round(pred_ctr * 100, 2),
            })
            self._sec_events = 0
            self._sec_clicks = 0
            self._sec_pred_ctr = 0.0
            self._last_tick = now

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            e2e_arr = np.array(self._e2e_latencies, dtype=np.float64) if self._e2e_latencies else np.array([0.0])
            ai_arr = np.array(self._ai_latencies, dtype=np.float64) if self._ai_latencies else np.array([0.0])

            campaigns = []
            for c in self._campaigns.values():
                imp = max(1, c["impressions"])
                campaigns.append({
                    "campaign_id": c["campaign_id"],
                    "campaign_name": c["campaign_name"],
                    "advertiser": c["advertiser"],
                    "impressions": c["impressions"],
                    "clicks": c["clicks"],
                    "conversions": c["conversions"],
                    "spend_usd": round(c["spend_usd"], 2),
                    "actual_ctr": round((c["clicks"] / imp) * 100, 2),
                    "pred_ctr": round((c["pred_ctr_sum"] / imp) * 100, 2),
                })
            campaigns.sort(key=lambda x: x["impressions"], reverse=True)

            h3_cells = []
            for h in self._h3_cells.values():
                imp = max(1, h["impressions"])
                h3_cells.append({
                    "h3_index": h["h3_index"],
                    "city": h["city"],
                    "lat": h["lat"],
                    "lng": h["lng"],
                    "impressions": h["impressions"],
                    "clicks": h["clicks"],
                    "actual_ctr": round((h["clicks"] / imp) * 100, 2),
                    "pred_ctr": round((h["pred_ctr_sum"] / imp) * 100, 2),
                    "spend_usd": round(h["spend_usd"], 2),
                })
            h3_cells.sort(key=lambda x: x["impressions"], reverse=True)

            total_imp = max(1, self.total_impressions)
            return {
                "kpis": {
                    "total_events": self.total_events,
                    "total_clicks": self.total_clicks,
                    "total_conversions": self.total_conversions,
                    "total_spend_usd": round(self.total_spend_usd, 2),
                    "total_fraud": self.total_fraud,
                    "overall_actual_ctr": round((self.total_clicks / total_imp) * 100, 2),
                    "overall_pred_ctr": round((self.pred_ctr_sum / total_imp) * 100, 2),
                    "current_eps": self.current_eps,
                    "redis_connected": self._redis is not None,
                },
                "latency": {
                    "e2e_p50_ms": round(float(np.percentile(e2e_arr, 50)), 2),
                    "e2e_p95_ms": round(float(np.percentile(e2e_arr, 95)), 2),
                    "e2e_p99_ms": round(float(np.percentile(e2e_arr, 99)), 2),
                    "ai_p50_ms": round(float(np.percentile(ai_arr, 50)), 3),
                    "ai_p95_ms": round(float(np.percentile(ai_arr, 95)), 3),
                    "ai_p99_ms": round(float(np.percentile(ai_arr, 99)), 3),
                },
                "campaigns": campaigns[:10],
                "h3_cells": h3_cells[:60],
                "recent_events": list(self._recent_events)[:20],
                "fraud_alerts": list(self._fraud_alerts)[:10],
                "timeseries": list(self.timeseries),
            }
