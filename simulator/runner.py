"""High-throughput simulator runner targeting up to 5,000+ events/sec."""

from __future__ import annotations

import threading
import time
from typing import Any

from ingestion.broker import EventBus
from simulator.generator import AdEventGenerator


class SimulatorRunner:
    """Runs the Faker + H3geo + Avazu/Criteo generator in a paced background thread."""

    def __init__(self, bus: EventBus, initial_rate: int = 1200):
        self.bus = bus
        self.generator = AdEventGenerator()
        self.target_rate = initial_rate  # events/sec
        self.running = False
        self._thread: threading.Thread | None = None
        self.actual_eps = 0.0
        self.total_emitted = 0

    def set_rate(self, rate: int) -> None:
        self.target_rate = max(0, min(15000, int(rate)))

    def set_fraud_mode(self, enabled: bool) -> None:
        self.generator.fraud_mode = bool(enabled)

    def start(self) -> None:
        if self.running:
            return
        self.running = True
        self._thread = threading.Thread(target=self._loop, name="adpulse-simulator", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self.running = False
        if self._thread:
            self._thread.join(timeout=2.0)

    def _loop(self) -> None:
        slice_sec = 0.05  # 20 ticks/sec for smooth 5,000+ events/s pacing
        window_start = time.perf_counter()
        window_count = 0

        while self.running:
            t0 = time.perf_counter()
            rate = self.target_rate
            if rate > 0:
                batch_size = max(1, int(rate * slice_sec))
                events = self.generator.generate_batch(batch_size)
                self.bus.publish_batch(events)
                self.total_emitted += batch_size
                window_count += batch_size

            now = time.perf_counter()
            if now - window_start >= 1.0:
                self.actual_eps = round(window_count / (now - window_start), 1)
                window_start = now
                window_count = 0

            elapsed = time.perf_counter() - t0
            sleep_for = slice_sec - elapsed
            if sleep_for > 0:
                time.sleep(sleep_for)

    def status(self) -> dict[str, Any]:
        return {
            "running": self.running,
            "target_rate": self.target_rate,
            "actual_eps": self.actual_eps,
            "total_emitted": self.total_emitted,
            "fraud_mode": self.generator.fraud_mode,
        }
