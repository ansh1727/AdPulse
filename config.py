"""Central configuration for the AdPulse real-time Big Data platform."""

import os
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = Path(os.getenv("ADPULSE_DATA_DIR", BASE_DIR / "data"))
BRONZE_DIR = DATA_DIR / "lakehouse" / "bronze"
SILVER_DIR = DATA_DIR / "lakehouse" / "silver"
GOLD_DIR = DATA_DIR / "lakehouse" / "gold"
QUARANTINE_DIR = DATA_DIR / "lakehouse" / "quarantine"
ARTIFACTS_DIR = BASE_DIR / "ai_model" / "artifacts"
LOCAL_BUS_DIR = DATA_DIR / "local_bus"

# Ensure directories exist
for _d in (BRONZE_DIR, SILVER_DIR, GOLD_DIR, QUARANTINE_DIR, ARTIFACTS_DIR, LOCAL_BUS_DIR):
    _d.mkdir(parents=True, exist_ok=True)

# Execution mode: "local" (zero-dependency partitioned WAL + in-memory) or "kafka" (Kafka + Redis)
BROKER_MODE = os.getenv("ADPULSE_BROKER_MODE", "local")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092,localhost:9093,localhost:9094")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "adpulse-events")
NUM_PARTITIONS = int(os.getenv("ADPULSE_PARTITIONS", "6"))  # >= 3 partitions required

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
USE_REDIS = os.getenv("ADPULSE_USE_REDIS", "false").lower() == "true"

# H3 spatial resolution (7 = ~5.16 km^2 city neighborhood hexes)
H3_RESOLUTION = int(os.getenv("ADPULSE_H3_RES", "7"))

# Hackathon SLA Targets
TARGET_EVENTS_PER_SEC = 5000
TARGET_E2E_P95_MS = 3000.0
TARGET_AI_P95_MS = 500.0

# Stream worker defaults
DEFAULT_NUM_WORKERS = int(os.getenv("ADPULSE_NUM_WORKERS", "3"))
BATCH_FLUSH_SIZE = int(os.getenv("ADPULSE_BATCH_FLUSH_SIZE", "250"))
