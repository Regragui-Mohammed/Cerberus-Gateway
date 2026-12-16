<div align="center">

<h1>🛡️ Cerberus Gateway</h1>
<p><strong>Enterprise-grade, Zero-Idle, Cryptographically Hardened IoT Telemetry &amp; Lakehouse Platform</strong></p>

<p>
  <img src="https://img.shields.io/badge/Python-3.11+-3776AB?style=for-the-badge&logo=python&logoColor=white" alt="Python"/>
  <img src="https://img.shields.io/badge/asyncio-Async_Engine-brightgreen?style=for-the-badge" alt="asyncio"/>
  <img src="https://img.shields.io/badge/mTLS-Zero_Trust-red?style=for-the-badge&logo=openssl&logoColor=white" alt="mTLS"/>
  <img src="https://img.shields.io/badge/Linux-nftables-FCC624?style=for-the-badge&logo=linux&logoColor=black" alt="Linux"/>
  <img src="https://img.shields.io/badge/Redis_7-Streams_&_Lua-DC382D?style=for-the-badge&logo=redis&logoColor=white" alt="Redis 7"/>
  <img src="https://img.shields.io/badge/TimescaleDB-Binary_COPY-blue?style=for-the-badge&logo=postgresql&logoColor=white" alt="TimescaleDB"/>
  <img src="https://img.shields.io/badge/dbt_Core-Feature_Marts-FF694B?style=for-the-badge&logo=dbt&logoColor=white" alt="dbt Core"/>
  <img src="https://img.shields.io/badge/DVC-Parquet_Lakehouse-945DD6?style=for-the-badge&logo=dvc&logoColor=white" alt="DVC"/>
  <img src="https://img.shields.io/badge/GDPR-Art._17_Purge-0F766E?style=for-the-badge" alt="GDPR Art. 17"/>
</p>

<p>
  <img src="https://github.com/Regragui-Mohammed/Cerberus-Gateway/actions/workflows/ci.yml/badge.svg" alt="Cerberus CI"/>
  <img src="https://img.shields.io/badge/tests-20%20passing-brightgreen?style=flat-square" alt="tests"/>
  <img src="https://img.shields.io/badge/dbt_tests-11%20passing-brightgreen?style=flat-square" alt="dbt tests"/>
  <img src="https://img.shields.io/badge/typing-strict_mypy-blue?style=flat-square" alt="mypy"/>
  <img src="https://img.shields.io/badge/FastAPI-Cyber_SOC_UI-009688?style=flat-square" alt="FastAPI Cyber-SOC"/>
  <img src="https://img.shields.io/badge/license-MIT-lightgrey?style=flat-square" alt="license"/>
</p>

<p align="center">
  <img src="assets/demo.gif" alt="Cerberus Gateway Phase 1 & Phase 2 Live Cyber-SOC & Lakehouse Walkthrough" width="95%"/>
</p>
<p align="center">
  <em>Live FastAPI Cyber-SOC Control Plane: 60 FPS mTLS Stream, TimescaleDB SQL Window Anomalies, Edge DLQ XSS Isolation, Redis 7 &amp; Zstd Parquet Lakehouse, dbt/DVC Sync &amp; GDPR Art. 17 Erasure — <a href="assets/cerberus_linkedin_demo.mp4">Watch Full 1080p HD Demo (58s)</a></em>
</p>

</div>

---

## 📌 Table of Contents

- [Problem Statement](#-problem-statement)
- [Architecture Overview](#-architecture-overview)
- [Core Engineering Pillars](#-core-engineering-pillars)
- [TimescaleDB Hybrid Storage & Analytics](#-timescaledb-hybrid-storage--analytics)
- [Analytics Engineering, Lakehouse & GDPR Governance](#-analytics-engineering-lakehouse--gdpr-governance)
- [Module Breakdown](#-module-breakdown)
- [Security Model](#-security-model)
- [Installation & Setup](#-installation--setup)
- [Running the Platform](#-running-the-platform)
- [Testing & Quality Checks](#-testing--quality-checks)
- [Project Structure](#-project-structure)

---

## 🚨 Problem Statement

In large-scale **IoT and Industry 4.0** deployments, enterprises manage thousands of sensors transmitting telemetry simultaneously. This creates four interconnected engineering challenges:

| Challenge | Consequence if Unsolved |
|---|---|
| **Concurrency & Burst Backpressure** | Direct-to-DB ingestion crashes or stalls under traffic spikes and DB maintenance |
| **Multi-Node Rate Abuse & Spoofing** | In-memory rate limiters fail across replicas; weak auth invites unauthorized injection |
| **Corrupted Data Pipelines** | Malformed JSON or poison records stall consumers or silently poison downstream ML datasets |
| **Governance & Reproducibility** | No auditability, late-arriving data drift, or inability to enforce GDPR Article 17 erasure |

**Cerberus** solves all four end-to-end across two decoupled architectural layers:
- **Layer 1 (Zero-Trust Edge & Kernel Defense):** Systemd Socket Activation, strict X.509 mTLS tenant binding, Pydantic V2 strict edge validation, edge DLQ, and asynchronous `nftables` kernel blackholing.
- **Layer 2 (Event-Driven Data Storage & Lakehouse):** Distributed Redis 7 Lua rate limiting, bounded Redis Streams (`XADD ~ MAXLEN`), decoupled consumer worker (`XREADGROUP` + `XAUTOCLAIM` + poison-pill DLQ isolation), idempotent TimescaleDB binary `COPY`, hybrid B-Tree/Partial/GIN indexing, dbt incremental marts, Hive-partitioned Zstd Parquet snapshots tracked by DVC, and end-to-end GDPR Article 17 tenant erasure.

---

## 🏛️ Architecture Overview

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                         IoT Sensors / Edge Clients                           │
│                  (Mutual TLS X.509 Client Certificates)                      │
└───────────────────────────────────────┬──────────────────────────────────────┘
                                        │  TCP / mTLS (Port 8443)
                                        ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│                     LAYER 1: Edge Gateway (cerberus-gateway)                 │
│   cerberus.socket (Zero-Idle FD 3) ──► cerberus-gateway.service (CAP_NET_ADMIN)
│                                                                              │
│   [1] mTLS Handshake & CN Extraction (tenant_id)                             │
│   [2] Redis 7 Atomic Lua Token-Bucket Limiter (fail-closed on Redis OOM)     │
│   [3] Pydantic V2 Strict Schema (strict=True, extra="forbid", metadata)      │
│         ├── ❌ Invalid / Abuse ──► logs/dlq.jsonl + ActiveDefenseFirewall    │
│         │                         (3 strikes ──► nftables kernel drop)       │
│         └── ✅ Valid ──► RedisStreamBuffer (XADD ~ MAXLEN 100,000, AOF)      │
└───────────────────────────────────────┬──────────────────────────────────────┘
                                        │
                                        ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│                  LAYER 2: Async Ingestion & Storage Platform                 │
│                                                                              │
│   cerberus-worker.service (Zero capabilities, XREADGROUP + XAUTOCLAIM)       │
│     ├── ❌ Poison Stream Entry ──► logs/worker_dlq.jsonl + XACK              │
│     └── ✅ Batch (up to 500) ──► PostgreSQL Binary COPY into TEMP TABLE      │
│                                    ──► INSERT ... ON CONFLICT DO NOTHING     │
│                                    ──► XACK after commit                     │
│                                        │                                     │
│                                        ▼                                     │
│   TimescaleDB Hypertable (1-day chunks, B-Tree, Partial Covering, GIN, >7d Zstd)
│     ├── Grafana Dashboard    ──► Time-series metrics (http://127.0.0.1:3000)     │
│     ├── FastAPI Cyber-SOC    ──► Live WebSocket UI, DLQ, Anomalies (http://127.0.0.1:8080)
│     ├── Analytical SQL       ──► LAG/LEAD Thermal Spikes & Rolling Z-Score     │
│     └── dbt Core             ──► stg_telemetry ──► mart_sensor_hourly_features │
│                                        │                                     │
│                                        ▼                                     │
│   Hive-Partitioned Zstd Parquet (data/snapshots/dt=.../tenant=....parquet)   │
│     └── DVC Versioning + GDPR Article 17 Purge (DB + Redis + DLQ + Parquet)  │
└──────────────────────────────────────────────────────────────────────────────┘
```

---

## ✨ Core Engineering Pillars

### ⚡ Zero-Idle Edge & Kernel Active Defense (Layer 1)
- **Systemd Socket Activation**: `cerberus.socket` (`Accept=no`, `Service=cerberus-gateway.service`) hands off FD 3 on first packet arrival.
- **Least-Privilege Capabilities**: `cerberus-gateway.service` runs under `DynamicUser=yes`, `ProtectSystem=strict`, `NoNewPrivileges=yes`, and `AmbientCapabilities=CAP_NET_ADMIN`, invoking `/usr/local/bin/cerberus-ban` directly without `sudo` when `CAP_NET_ADMIN` is present (falling back to `sudo -n` in standalone dev mode).
- **Zero-Trust mTLS**: Rejects unauthorized clients during the TLS handshake before any application payload bytes are processed, extracting `tenant_id` directly from the client certificate Common Name (`CN`).
- **Pydantic V2 Strict Validation**: Rejects implicit type coercion (`strict=True`), unknown fields (`extra="forbid"`), and validates optional `metadata` (`Dict[str, Union[str, bool, int, float]]`, bounded to 16 keys).

### 🔄 Distributed Rate Limiting & Decoupled Streaming (Layer 2)
- **Atomic Redis 7 Lua Token Bucket** (`src/limiter.py`): Executes atomically inside Redis using server-side `redis.call("TIME")` (zero clock skew across gateway replicas) and avoids `HSET`/`PEXPIRE` write amplification on rejected requests. Gateway fails closed (`ERR: Gateway overloaded (Backpressure)`) if Redis hits memory limits (`noeviction` OOM) or goes offline.
- **Bounded Redis Streams Buffer** (`src/stream_buffer.py`): `XADD` with `~ MAXLEN 100000` on Redis 7 configured with `--appendonly yes --appendfsync everysec --maxmemory-policy noeviction`.
- **Crash-Recoverable Batch Worker** (`src/worker.py`): Reclaims stalled Pending Entries List (PEL) items via `XAUTOCLAIM` (flushing immediately without waiting for `block_ms`), reads new messages via `XREADGROUP`, isolates malformed "poison pill" entries per-message into `logs/worker_dlq.jsonl` instead of stalling the batch, and executes `XACK` strictly after DB persistence succeeds.

---

## 🗄️ TimescaleDB Hybrid Storage & Analytics

Defined in [`config/init.sql`](config/init.sql) and [`src/repository.py`](src/repository.py):

- **Idempotent High-Throughput Binary `COPY`**: `TelemetryRepository.copy_batch_idempotent()` streams batches via `asyncpg.copy_records_to_table` into a transaction-scoped `TEMP TABLE ... ON COMMIT DROP` and merges into `telemetry` with `ON CONFLICT (tenant_id, device_id, timestamp, stream_msg_id) DO NOTHING`.
- **Hybrid Indexing Strategy**:
  1. `idx_telemetry_tenant_device_ts`: Composite B-Tree `(tenant_id, device_id, timestamp DESC)` for fast per-sensor history reads.
  2. `uq_telemetry_stream_dedup`: Unique B-Tree `(tenant_id, device_id, timestamp, stream_msg_id)` guaranteeing exact-once persistence across worker retries.
  3. `idx_telemetry_alerts_partial`: Partial covering B-Tree `(tenant_id, timestamp DESC) INCLUDE (device_id, temperature, pressure, status) WHERE status IN ('WARNING', 'CRITICAL')` enabling Index-Only Scans for anomaly dashboards.
  4. `idx_telemetry_metadata_gin`: GIN index (`jsonb_path_ops`) supporting `@>` containment queries on device `metadata`.
  5. **Columnar Compression**: Native TimescaleDB compression segmented by `(tenant_id, device_id)` ordered by `timestamp DESC` after 7 days (`1-day` hypertable chunks).
- **In-Database Analytical Window Queries**:
  - `detect_thermal_spikes()`: Uses `LAG()` and `LEAD()` window functions to compute instantaneous thermal rate-of-change (`dT/dt` in °C/s) while filtering out single-point transient sensor glitches.
  - `detect_rolling_zscore_anomalies()`: Computes a 15-minute time-based rolling Z-score using `RANGE BETWEEN INTERVAL '15 minutes' PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW` so spikes do not contaminate their own baseline mean/stddev.

---

## 📊 Analytics Engineering, Lakehouse & GDPR Governance

- **dbt Core Pipeline (`dbt_cerberus/`)**:
  - `stg_telemetry` (view): Deduplicates readings per `(tenant_id, device_id, timestamp)` ordered by `ingested_at DESC` and extracts `firmware` and `zone` from JSONB `metadata`.
  - `mart_sensor_hourly_features` (incremental `delete+insert`): Aggregates `time_bucket('1 hour', timestamp)` ML features (`reading_count`, `temp_mean`, `temp_stddev`, `temp_swing`, `pressure_mean`, `pressure_stddev`, `non_ok_count`) with a `COALESCE` 2-hour lookback window to handle late-arriving events and empty-table rebuilds safely.
  - Portable `dbt_cerberus/profiles.yml` with environment variable overrides and 11 `dbt test` quality checks.
- **Hive-Partitioned Parquet Lakehouse & DVC (`scripts/export_dvc_snapshot.py`)**:
  - Exports PII-free hourly features (`client_ip` omitted) into Zstd-compressed Parquet partitions (`data/snapshots/dt=YYYY-MM-DD/tenant=<tenant_id>.parquet`), versions them via `dvc add`, and pushes them to durable local remote storage (`/var/tmp/cerberus_dvc_remote`).
- **GDPR Article 17 Right-to-Erasure (`scripts/gdpr_purge_tenant.sh`)**:
  - Atomically deletes all data for a validated `<tenant_id>` across:
    1. TimescaleDB (`public.telemetry` and `analytics.mart_sensor_hourly_features` via parameterized `psql`)
    2. Redis 7 (rate-limiter bucket `DEL`, stream entry scan & `XDEL` via Lua, and `BGREWRITEAOF`)
    3. Edge & Worker Dead-Letter Queues (`logs/dlq.jsonl` and `logs/worker_dlq.jsonl`)
    4. Hive-partitioned Parquet snapshots + `dvc add` / `dvc push` / `dvc gc -w -c -f`

---

## 📂 Module Breakdown

| File | Responsibility |
|---|---|
| `src/main.py` | Asyncio mTLS edge server, Systemd FD 3 activation, fail-closed limiter check, DLQ/firewall routing |
| `src/limiter.py` | `RedisTokenBucketLimiter` — atomic Redis Lua token bucket using server `TIME` |
| `src/stream_buffer.py` | `RedisStreamBuffer` — bounded `XADD ~ MAXLEN` publisher with backpressure errors |
| `src/worker.py` | `TelemetryWorker` — `XAUTOCLAIM` recovery, `XREADGROUP`, poison-pill DLQ isolation, batch `COPY` |
| `src/dashboard_api.py` | FastAPI Cyber-SOC Control Plane, WebSocket live ticker, SQL anomaly serving & GDPR/DVC ops |
| `src/static/index.html` | Dark Cyber-SOC & Lakehouse interactive frontend (canvas charts, DLQ forensics, Redis/dbt/Parquet) |
| `src/repository.py` | `TelemetryRepository` — idempotent binary `COPY`, `LAG`/`LEAD` spike & `EXCLUDE CURRENT ROW` Z-score SQL |
| `src/database.py` | `Database` — `asyncpg` connection pool lifecycle manager |
| `src/models.py` | `TelemetryPayload` — Pydantic V2 strict schema + bounded `metadata` validator |
| `src/firewall.py` | `ActiveDefenseFirewall` — strike tracker, `CAP_NET_ADMIN` auto-detection, `nftables` wrapper execution |
| `src/dlq.py` | `DeadLetterQueue` — async lock-protected JSONL writer |
| `config/init.sql` | TimescaleDB hypertable, partial covering & GIN indexes, 7-day compression policy |
| `dbt_cerberus/` | dbt staging view, incremental hourly mart, quality tests, and portable `profiles.yml` |
| `scripts/export_dvc_snapshot.py` | PyArrow Hive-partitioned Zstd Parquet exporter + `dvc add` / `dvc push` |
| `scripts/gdpr_purge_tenant.sh` | Full Article 17 purge across TimescaleDB, Redis, DLQs, Parquet, and DVC remote |
| `systemd/` | `cerberus.socket`, `cerberus-gateway.service` (`CAP_NET_ADMIN`), `cerberus-worker.service`, `cerberus-dashboard.service` |
| `docker-compose.yml` | TimescaleDB (pg16), Redis 7 (AOF + `noeviction`), and Grafana (provisioned dashboard) |

---

## 🔐 Security Model

Cerberus enforces **Defense-in-Depth** across five independent layers:

```
Layer 1 — Network Identity:  Strict Mutual TLS (X.509 Client Cert CN = tenant_id)
Layer 2 — Rate Control:      Distributed Atomic Redis Lua Token-Bucket Limiter
Layer 3 — Data Integrity:    Pydantic V2 Strict Validation + Bounded Metadata
Layer 4 — Fault Isolation:   Edge & Worker Dead-Letter Queues (DLQ) + Backpressure
Layer 5 — Active Repulsion:  nftables Kernel-level IP Auto-Ban (CAP_NET_ADMIN)
```

---

## ⚙️ Installation & Setup

### Prerequisites

- Python 3.11+
- Docker & Docker Compose
- Linux with `nftables` and `systemd` (for kernel firewall & socket activation)
- `openssl` (for mTLS certificate generation)

### 1. Clone & Install Dependencies

```bash
git clone https://github.com/Regragui-Mohammed/cerberus-gateway.git
cd cerberus-gateway
python3 -m venv venv
source venv/bin/activate
make install
```

### 2. Start TimescaleDB, Redis 7 & Grafana

```bash
make up
docker compose ps
```
> 📊 **Grafana Live Dashboard:** Open [http://127.0.0.1:3000](http://127.0.0.1:3000) (`admin` / `admin`).

### 3. Generate mTLS Certificates & Initialize Kernel Firewall

```bash
make certs
sudo ./config/setup_firewall.sh
```

---

## 🚀 Running the Platform

### Development Mode (Gateway + Async Worker + Simulator)

```bash
# Terminal 1: Edge mTLS Gateway
make run

# Terminal 2: Redis-to-TimescaleDB Batch Worker
make worker

# Terminal 3: FastAPI Cyber-SOC & Lakehouse Control Plane (http://127.0.0.1:8080 + /docs)
make dashboard

# Terminal 4: Live Telemetry Traffic or Attack Simulation
make demo
make attack
```

### Analytics, Parquet Snapshots & GDPR Erasure

```bash
# Build dbt staging view & incremental hourly feature mart + run 11 data tests
make dbt-run
make dbt-test

# Export Hive-partitioned Zstd Parquet snapshots & sync to DVC remote
make snapshot

# Erase all data for a specific tenant (GDPR Article 17)
make gdpr-purge TENANT=Tenant_001
```

### Production Mode (Systemd)

```bash
sudo cp systemd/cerberus.socket /etc/systemd/system/
sudo cp systemd/cerberus-gateway.service /etc/systemd/system/
sudo cp systemd/cerberus-worker.service /etc/systemd/system/
sudo cp systemd/cerberus-dashboard.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now cerberus.socket cerberus-worker.service cerberus-dashboard.service
```

---

## 🧪 Testing & Quality Checks

Run strict static typing (`mypy --strict` across `src/`, `tests/`, `scripts/`) and the full unit + integration test suite (`pytest -v`):

```bash
make check
```

Run dbt schema and data quality tests:

```bash
make dbt-test
```

**Test Suites:**
- `tests/test_gateway.py`: Strict Pydantic schema & `metadata` validation, DLQ persistence, `nftables` firewall strikes (`sudo` & `CAP_NET_ADMIN` direct execution), protected IP whitelisting, and fail-closed gateway backpressure on `RedisError`.
- `tests/test_redis_limiter.py`: Atomic concurrent Lua token-bucket burst/refill and per-tenant isolation against live Redis 7.
- `tests/test_stream_pipeline.py`: End-to-end Redis Stream buffering -> Worker batch binary `COPY` -> TimescaleDB persistence, `XAUTOCLAIM` crash recovery, poison-pill DLQ isolation, batch deduplication, `LAG`/`LEAD` thermal spike detection, and `EXCLUDE CURRENT ROW` rolling Z-score anomaly detection.
- `tests/test_dashboard_api.py`: Cyber-SOC UI rendering, `/api/overview`, `/api/telemetry/recent`, `/api/actions/simulate-burst`, `/api/anomalies`, `/api/dlq`, `/api/lakehouse`, and live `/ws/live` WebSocket stream tests.

---

## 📁 Project Structure

```
cerberus-gateway/
├── assets/                     # Demo GIF, LinkedIn video & banner
├── config/
│   ├── generate_certs.sh       # mTLS CA + Server/Client X.509 generator
│   ├── setup_firewall.sh       # nftables table, blackhole set & wrapper setup
│   ├── init.sql                # TimescaleDB hypertable, hybrid indexes & compression
│   └── grafana/                # Provisioned datasources & telemetry dashboard
├── data/
│   ├── snapshots/              # Hive-partitioned Zstd Parquet lakehouse (DVC-tracked)
│   └── snapshots.dvc           # DVC metadata pointer
├── dbt_cerberus/
│   ├── dbt_project.yml
│   ├── profiles.yml            # Env-configurable Postgres/TimescaleDB profile
│   └── models/
│       ├── staging/            # sources.yml + stg_telemetry.sql
│       ├── marts/              # mart_sensor_hourly_features.sql (incremental)
│       └── schema.yml          # 11 dbt data quality tests
├── scripts/
│   ├── cerberus-ban            # Root-owned nftables blackhole wrapper
│   ├── export_dvc_snapshot.py  # PyArrow Zstd Parquet exporter + DVC push
│   ├── gdpr_purge_tenant.sh    # Article 17 purge (DB + Redis + DLQ + Parquet + DVC)
│   └── simulate_demo.py        # Live mTLS traffic & attack simulator
├── src/
│   ├── database.py             # asyncpg pool manager
│   ├── dashboard_api.py        # FastAPI Cyber-SOC & Lakehouse Serving API
│   ├── dlq.py                  # Async JSONL Dead-Letter Queue
│   ├── firewall.py             # ActiveDefenseFirewall (CAP_NET_ADMIN + nftables)
│   ├── limiter.py              # Atomic Redis Lua Token-Bucket Limiter
│   ├── main.py                 # Zero-idle mTLS gateway entrypoint
│   ├── models.py               # Pydantic V2 strict schema & metadata bounds
│   ├── repository.py           # Idempotent binary COPY & SQL window analytics
│   ├── static/                 # Cyber-SOC WebSocket UI (index.html)
│   ├── stream_buffer.py        # Bounded Redis 7 Stream producer
│   └── worker.py               # XREADGROUP + XAUTOCLAIM batch consumer
├── systemd/
│   ├── cerberus.socket         # Socket activation listener (Accept=no)
│   ├── cerberus-gateway.service# Sandboxed gateway unit (CAP_NET_ADMIN)
│   ├── cerberus-worker.service # Sandboxed worker unit (zero capabilities)
│   └── cerberus-dashboard.service # Sandboxed Cyber-SOC FastAPI unit (:8080)
├── tests/
│   ├── test_dashboard_api.py
│   ├── test_gateway.py
│   ├── test_redis_limiter.py
│   └── test_stream_pipeline.py
├── docker-compose.yml          # TimescaleDB + Redis 7 + Grafana
├── Makefile
├── pyproject.toml              # pytest + strict mypy config
└── requirements.txt
```

---

## 📄 License

MIT License — see [LICENSE](LICENSE) for details.

---

<div align="center">
  <sub>Built with 🛡️ — engineered for the kernel, the stream, and the lakehouse.</sub>
</div>
