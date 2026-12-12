# AdPulse — Real-Time AdTech & CTR Intelligence Platform

**C-DAC · PGCP-BDA Real-Time Big Data Hackathon**  
End-to-end 7-layer real-time Big Data system combining **Avazu** & **Criteo** CTR prediction schemas, **Faker** synthetic traffic generation, and **Uber H3** hexagonal spatial indexing.

---

## Seven-Layer Architecture

| Layer | Technology | Implementation |
|---|---|---|
| **1. Simulator** | Python, Faker, H3geo | `simulator/` — Generates Avazu (`C1`, `banner_pos`, `site_category`, `app_category`, `device_type`, `C14–C21`) + Criteo (`I1–I13`, `C1–C26`) ad events with H3 resolution-7 geo-hexes at up to 5,000+ events/s |
| **2. Ingestion** | Kafka (6 partitions, RF=3) / Local Partitioned WAL Bus | `ingestion/broker.py` — `acks=all`, `min.insync.replicas=2`, key-partitioned by H3 hex/campaign |
| **3. Stream ETL** | PySpark Structured Streaming & Multi-Worker Consumer Pool | `stream_etl/` — Stateful windowing, consumer group rebalancing, live worker failover with 0 data loss |
| **4. Batch ETL** | Bronze → Silver → Gold Parquet Lakehouse | `batch_etl/` — Schema validation, `event_id` deduplication, quarantine, and Gold campaign/H3/device aggregations |
| **5. Storage** | Redis Hot Store + Parquet Lakehouse | `storage/` — Sub-ms real-time KPIs & sliding windows in Redis; columnar Parquet on disk |
| **6. AI** | Calibrated CTR Model (Logistic/SGD + Vectorized NumPy Scorer) | `ai_model/` — Trained on Avazu/Criteo feature space; online scoring p95 < 5 ms (target < 500 ms) |
| **7. Frontend** | FastAPI WebSockets + React/Vite Live Push Dashboard | `api_gateway/` + `frontend/` — Sub-second WebSocket push (no polling), H3 geo map, SLA gauges, chaos controls |

---

## Hackathon Targets

- **Throughput**: 5,000 events/s sustained
- **End-to-End Latency**: p95 < 3,000 ms (event → screen)
- **AI Scoring Latency**: p95 < 500 ms
- **Resilience**: Kill 1 Kafka broker or stream worker live → automatic rebalance, **0 data loss**
- **Observability**: Live metrics panel for events/s, consumer lag, and p50/p95/p99 latency

---

## Quickstart (Local Mode — Zero External Dependencies)

### 1. Train the AI CTR Model
```bash
python -m ai_model.train
```

### 2. Start the Real-Time Backend & Pipeline (FastAPI + WebSocket + Simulator + Stream Workers)
```bash
uvicorn api_gateway.main:app --host 0.0.0.0 --port 8000
```

### 3. Start the Live Push Frontend
```bash
cd frontend
npm install
npm run dev
```
Open `http://localhost:5173` to view the live AdPulse Command Center.

### 4. Run Batch ETL (Bronze → Silver → Gold)
```bash
python -m batch_etl.run_batch
```

### 5. Run Tests
```bash
pytest -v
```

---

## Docker Mode (Full Kafka 3-Broker KRaft + Spark + Redis Cluster)

```bash
docker compose -f infra/docker-compose.yml up -d
set ADPULSE_BROKER_MODE=kafka
set ADPULSE_USE_REDIS=true
uvicorn api_gateway.main:app --host 0.0.0.0 --port 8000
```
