"""Multi-worker Stream ETL consumer group with AI CTR scoring and live rebalance."""

from __future__ import annotations

import threading
import time
from typing import Any

from ai_model.scorer import CTRScorer
from config import BATCH_FLUSH_SIZE, DEFAULT_NUM_WORKERS
from ingestion.broker import EventBus
from storage.hot_store import HotStore
from storage.lakehouse import write_bronze_parquet


class StreamWorker:
    """Single consumer-group worker processing assigned partitions."""

    def __init__(
        self,
        worker_id: str,
        bus: EventBus,
        scorer: CTRScorer,
        hot_store: HotStore,
    ):
        self.worker_id = worker_id
        self.bus = bus
        self.scorer = scorer
        self.hot_store = hot_store
        self.partitions: list[int] = []
        self.alive = False
        self.processed_count = 0
        self.last_heartbeat = time.time()
        self._thread: threading.Thread | None = None
        self._bronze_buf: list[dict[str, Any]] = []
        self._last_flush = time.perf_counter()

    def start(self) -> None:
        if self.alive:
            return
        self.alive = True
        self._thread = threading.Thread(target=self._run, name=f"stream-{self.worker_id}", daemon=True)
        self._thread.start()

    def kill(self) -> None:
        """Simulate sudden worker crash/kill."""
        self.alive = False
        if self._thread:
            self._thread.join(timeout=1.5)

    def _flush_bronze(self, force: bool = False) -> None:
        if not self._bronze_buf:
            return
        if force or len(self._bronze_buf) >= 1500 or (time.perf_counter() - self._last_flush) >= 2.5:
            batch = self._bronze_buf
            self._bronze_buf = []
            self._last_flush = time.perf_counter()
            write_bronze_parquet(batch)

    def _run(self) -> None:
        while self.alive:
            did_work = False
            parts = list(self.partitions)
            for p in parts:
                if not self.alive:
                    break
                events, next_offset = self.bus.consume_partition(p, max_items=BATCH_FLUSH_SIZE)
                if not events:
                    continue
                did_work = True

                # 1. Online AI CTR inference
                pred_ctrs, ai_ms = self.scorer.score_batch(events)

                # 2. Enrich events
                for idx, ev in enumerate(events):
                    ev["pred_ctr"] = round(float(pred_ctrs[idx]), 5)

                # 3. Update Hot Store (Redis / in-memory)
                self.hot_store.record_batch(events, pred_ctrs, ai_ms)

                # 4. Buffer for Bronze Parquet lakehouse
                self._bronze_buf.extend(events)
                self._flush_bronze(force=False)

                # 5. Commit offset ONLY after durable processing
                self.bus.commit_partition(p, next_offset)
                self.processed_count += len(events)
                self.last_heartbeat = time.time()

            self._flush_bronze(force=False)
            if not did_work:
                time.sleep(0.01)

        # Flush remaining buffered bronze records on graceful stop
        self._flush_bronze(force=True)


class StreamWorkerPool:
    """Manages a consumer group of StreamWorkers over N partitions with live failover."""

    def __init__(
        self,
        bus: EventBus,
        scorer: CTRScorer,
        hot_store: HotStore,
        num_workers: int = DEFAULT_NUM_WORKERS,
    ):
        self.bus = bus
        self.scorer = scorer
        self.hot_store = hot_store
        self._lock = threading.Lock()
        self.workers: dict[str, StreamWorker] = {}
        self.rebalance_count = 0

        for i in range(num_workers):
            wid = f"worker-{i}"
            self.workers[wid] = StreamWorker(wid, bus, scorer, hot_store)
        self._rebalance()

    def _rebalance(self) -> None:
        """Assign all partitions evenly across currently alive workers."""
        alive_workers = [w for w in self.workers.values() if w.alive]
        if not alive_workers:
            alive_workers = list(self.workers.values())

        for w in self.workers.values():
            w.partitions = []

        for p in range(self.bus.num_partitions):
            target = alive_workers[p % len(alive_workers)]
            target.partitions.append(p)
        self.rebalance_count += 1

    def start_all(self) -> None:
        with self._lock:
            for w in self.workers.values():
                w.start()
            self._rebalance()

    def stop_all(self) -> None:
        with self._lock:
            for w in self.workers.values():
                w.kill()

    def kill_worker(self, worker_id: str | None = None) -> dict[str, Any]:
        """Kill a live worker and immediately rebalance its partitions to survivors."""
        with self._lock:
            alive_ids = [wid for wid, w in self.workers.items() if w.alive]
            if len(alive_ids) <= 1:
                return {"ok": False, "reason": "At least 1 worker must remain alive", "alive": alive_ids}
            target_id = worker_id if (worker_id in alive_ids) else alive_ids[-1]
            self.workers[target_id].kill()
            self._rebalance()
            return {"ok": True, "killed": target_id, "rebalance_count": self.rebalance_count}

    def restore_all(self) -> dict[str, Any]:
        """Bring all killed workers back online and rebalance partitions."""
        with self._lock:
            restored = []
            for wid, w in self.workers.items():
                if not w.alive:
                    w.start()
                    restored.append(wid)
            self._rebalance()
            return {"ok": True, "restored": restored, "rebalance_count": self.rebalance_count}

    def status(self) -> dict[str, Any]:
        with self._lock:
            return {
                "rebalance_count": self.rebalance_count,
                "workers": [
                    {
                        "worker_id": w.worker_id,
                        "alive": w.alive,
                        "partitions": w.partitions,
                        "processed_count": w.processed_count,
                    }
                    for w in self.workers.values()
                ],
            }
