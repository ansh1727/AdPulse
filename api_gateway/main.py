"""FastAPI WebSocket Push Backend & Control Plane for AdPulse."""

from __future__ import annotations

import asyncio
import json
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

from ai_model.scorer import CTRScorer
from batch_etl.run_batch import run_full_batch_etl
from config import GOLD_DIR, TARGET_AI_P95_MS, TARGET_E2E_P95_MS, TARGET_EVENTS_PER_SEC
from ingestion.broker import create_event_bus
from simulator.runner import SimulatorRunner
from storage.hot_store import HotStore
from stream_etl.worker import StreamWorkerPool


class PipelineRuntime:
    def __init__(self) -> None:
        self.bus = create_event_bus()
        self.scorer = CTRScorer()
        self.hot_store = HotStore()
        self.worker_pool = StreamWorkerPool(self.bus, self.scorer, self.hot_store)
        self.simulator = SimulatorRunner(self.bus, initial_rate=1500)
        self._tick_task: asyncio.Task | None = None
        self._running = False

    async def start(self) -> None:
        self._running = True
        self.worker_pool.start_all()
        self.simulator.start()
        self._tick_task = asyncio.create_task(self._timeseries_loop())

    async def stop(self) -> None:
        self._running = False
        if self._tick_task:
            self._tick_task.cancel()
        self.simulator.stop()
        self.worker_pool.stop_all()

    async def _timeseries_loop(self) -> None:
        while self._running:
            lag = self.bus.get_metrics()["total_lag"]
            self.hot_store.tick_timeseries(lag)
            await asyncio.sleep(0.5)

    def build_live_payload(self) -> dict[str, Any]:
        snap = self.hot_store.snapshot()
        broker_metrics = self.bus.get_metrics()
        worker_status = self.worker_pool.status()
        sim_status = self.simulator.status()
        lat = snap["latency"]
        return {
            **snap,
            "broker": broker_metrics,
            "workers": worker_status,
            "simulator": sim_status,
            "model_meta": self.scorer.meta,
            "sla": {
                "target_eps": TARGET_EVENTS_PER_SEC,
                "target_e2e_p95_ms": TARGET_E2E_P95_MS,
                "target_ai_p95_ms": TARGET_AI_P95_MS,
                "e2e_ok": lat["e2e_p95_ms"] < TARGET_E2E_P95_MS,
                "ai_ok": lat["ai_p95_ms"] < TARGET_AI_P95_MS,
                "zero_loss_ok": broker_metrics["total_lag"] < 50000,
            },
        }


runtime = PipelineRuntime()


@asynccontextmanager
async def lifespan(_: FastAPI):
    await runtime.start()
    try:
        yield
    finally:
        await runtime.stop()


app = FastAPI(title="AdPulse Real-Time Big Data API", version="1.0.0", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


class RateRequest(BaseModel):
    rate: int


class KillWorkerRequest(BaseModel):
    worker_id: str | None = None


class FraudRequest(BaseModel):
    enabled: bool


@app.get("/api/health")
def health() -> dict[str, Any]:
    return {
        "status": "ok",
        "broker": runtime.bus.get_metrics(),
        "simulator": runtime.simulator.status(),
        "model": runtime.scorer.meta,
    }


@app.get("/api/snapshot")
def get_snapshot() -> dict[str, Any]:
    return runtime.build_live_payload()


@app.post("/api/control/rate")
def set_rate(req: RateRequest) -> dict[str, Any]:
    runtime.simulator.set_rate(req.rate)
    return {"ok": True, "target_rate": runtime.simulator.target_rate}


@app.post("/api/control/chaos/kill-worker")
def kill_worker(req: KillWorkerRequest) -> dict[str, Any]:
    return runtime.worker_pool.kill_worker(req.worker_id)


@app.post("/api/control/chaos/restore-workers")
def restore_workers() -> dict[str, Any]:
    return runtime.worker_pool.restore_all()


@app.post("/api/control/chaos/fraud")
def toggle_fraud(req: FraudRequest) -> dict[str, Any]:
    runtime.simulator.set_fraud_mode(req.enabled)
    return {"ok": True, "fraud_mode": req.enabled}


@app.post("/api/batch/run")
async def trigger_batch_etl() -> dict[str, Any]:
    loop = asyncio.get_running_loop()
    return await loop.run_in_executor(None, run_full_batch_etl)


@app.get("/api/batch/summary")
def get_batch_summary() -> dict[str, Any]:
    summary_path = GOLD_DIR / "gold_summary.json"
    if not summary_path.exists():
        return {"status": "not_run_yet"}
    return json.loads(summary_path.read_text())


@app.post("/api/predict")
def predict_single(event: dict[str, Any]) -> dict[str, Any]:
    prob, latency_ms = runtime.scorer.score_one(event)
    return {"predicted_ctr": round(prob, 6), "ai_latency_ms": round(latency_ms, 4)}


@app.websocket("/ws/live")
async def websocket_live(ws: WebSocket) -> None:
    await ws.accept()
    try:
        while True:
            payload = runtime.build_live_payload()
            await ws.send_json(payload)
            await asyncio.sleep(0.25)
    except WebSocketDisconnect:
        pass
    except Exception:
        pass
