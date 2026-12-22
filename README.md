<div align="center">

# Vigilance AI

### Real-Time Violence Detection on a Three-Tier Streamhouse Lakehouse

*From 15 RTSP camera feeds to sub-second alerts, multi-year forensic analytics, and a Vietnamese natural-language assistant — built on Apache Flink, Fluss, Paimon, Iceberg, Trino, Gemini and a causal video model.*

[![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Apache Flink](https://img.shields.io/badge/Apache%20Flink-1.18.1-E6526F)](https://flink.apache.org/)
[![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-4.0%20KRaft-231F20?logo=apachekafka&logoColor=white)](https://kafka.apache.org/)
[![Apache Fluss](https://img.shields.io/badge/Apache%20Fluss-0.9.0-6366F1)](https://fluss.apache.org/)
[![Apache Paimon](https://img.shields.io/badge/Apache%20Paimon-0.8.2-F59E0B)](https://paimon.apache.org/)
[![Apache Iceberg](https://img.shields.io/badge/Apache%20Iceberg-1.5.2-0EA5E9)](https://iceberg.apache.org/)
[![Trino](https://img.shields.io/badge/Trino-440-DD00A1)](https://trino.io/)
[![React](https://img.shields.io/badge/React-19-61DAFB?logo=react&logoColor=black)](https://react.dev/)
[![Docker Compose](https://img.shields.io/badge/Docker%20Compose-ready-2496ED?logo=docker&logoColor=white)](https://docs.docker.com/compose/)

[![HOT latency](https://img.shields.io/badge/HOT%20latency-~100%20ms-22C55E)](#results--verification)
[![WARM speedup](https://img.shields.io/badge/WARM%20query-14--23%C3%97%20faster-22C55E)](#results--verification)
[![E2E tests](https://img.shields.io/badge/E2E%20tests-22%2F23%20PASS-22C55E)](#results--verification)
[![Model AUC](https://img.shields.io/badge/StreamViD--A%20AUC-0.9029-8B5CF6)](#streamvid-a--causal-video-understanding)
[![Thesis](https://img.shields.io/badge/Graduation%20Thesis-HCMUTE%202026-0F172A)](#team--context)

**Graduation Thesis · Ho Chi Minh City University of Technology and Education (HCMUTE) · June 2026**

**Authors:** Nguyen Quoc Huy (`22133026`) · Nguyen Ngoc Minh Nhat (`22133039`)  
**Advisor:** Dr. Nguyen Thanh Tuan — Faculty of Information Technology

</div>

![Vigilance AI analytics command center](assets/screenshots/analytics-dashboard.jpg)

> **Vigilance AI** is an end-to-end smart security platform for large-scale urban CCTV.
> It writes each event **once**, then automatically tiers it across three storage engines — **Apache Fluss** (HOT, <100 ms), **Apache Paimon** (WARM, ~5.9 s), and **Apache Iceberg** (COLD, ~9.5 s) — while a lightweight causal video model (**StreamViD-A**) and an **Agentic RAG** assistant turn raw camera footage into actionable, explainable security intelligence.

**Jump to:** [Overview](#overview) · [Key Results](#key-results) · [Screenshots](#screenshots) · [Architecture](#system-architecture) · [Deep Dives](#deep-dives) · [Tech Stack](#tech-stack) · [Getting Started](#getting-started) · [Results & Verification](#results--verification) · [Documentation](#documentation)

---

## Overview

Traditional CCTV monitoring is reactive: operators watch dozens of screens and review footage after an incident. Existing data architectures add a second problem — Lambda and Medallion pipelines copy the same data across batch and streaming layers, making sub-second alerting, multi-day analytics, and long-term forensic storage expensive and inconsistent.

Vigilance AI addresses both bottlenecks in one system:

- **Edge inference with a causal model.** RTSP streams flow through MediaMTX to VioMoViNet, a multi-threaded FastAPI inference server running StreamViD-A: a frozen MoViNet-A3 appearance backbone plus a trainable, causal motion branch. Only 252K parameters are trained (~3% of 8.54M), inference keeps constant per-stream state, and a single 16 GB RTX A4000 can serve up to ~75 concurrent streams. An auxiliary YOLOv8s + ByteTrack service overlays person bounding boxes and enriches evidence frames without affecting violence decisions.
- **Streamhouse ELT — write once, serve everywhere.** Kafka (KRaft) decouples producers from consumers. Apache Flink 1.18.1 validates six Data Contract rules at the source (shift-left quality), enriches each event with camera metadata via a temporal join, and writes to Fluss HOT. Scheduled jobs tier aged data to Paimon WARM and archive it to Iceberg COLD; a Pipeline Manager watchdog, reconciliation job, and graceful-stop mechanism keep the pipeline healthy.
- **Federated analytics.** Trino 440 queries Paimon and Iceberg in one SQL dialect; Flink SQL Gateway serves Fluss HOT. A custom-built `paimon-trino-440` connector (patched to use S3A instead of HDFS) reduced WARM query latency from 3–5 minutes to 5.9–13 seconds — a **14–23× speedup**.
- **Agentic RAG assistant.** A six-node LangGraph agent (Google Gemini + ChromaDB schema RAG) understands Vietnamese questions, routes them to the correct storage tier by time range, generates SQL, self-corrects errors up to three times, and returns answers with citations and evidence thumbnails.
- **Operator command center.** A dark-mode React dashboard shows live HLS streams, alert triage with evidence frames, hotspot maps, storage-layer health, Flink jobs, and an embedded Grafana workspace. Prometheus + Grafana cover cluster throughput, latency, and resources.

> **Project status (September 2026).** The thesis system is complete and evaluated (22/23 end-to-end tests PASS; results below). The active branch `refactor/scalable-serving-transform` adds an isolated serving layer (OIDC/JWKS auth, per-camera ACL, Redis read projection, CSRF and rate limiting) and stricter event-correctness and reconciliation logic. Its local gates are green — **102 Python tests + 21 loopback HTTP assertions** — while full AI + GCP end-to-end re-validation, data migration, and production ingress remain open. See [NEXT_SESSION.md](NEXT_SESSION.md), [refactor v4 design](docs/architecture/refactor-v4.md), and the [verification report](docs/verification/refactor-v4-report.md).

---

## Key Results

Measured on a two-node deployment: a Vast.ai GPU box (1× RTX A4000 16 GB) for streaming simulation + inference, and a GCP `e2-standard-4` VM (4 vCPU, 16 GB RAM, no GPU) for the data platform.

| Area | Result |
|------|--------|
| **HOT query latency** | **~100 ms** on Apache Fluss (target <100 ms) |
| **WARM query latency** | **5.9 s** on Paimon via Trino native connector (target <10 s) — **14–23× faster** than Flink SQL Gateway (3–5 min) |
| **COLD query latency** | **9.5 s** on Iceberg via Trino (target <30 s) |
| **Exactly-once correctness** | **100/100 records** after killing a TaskManager mid-stream — no loss, no duplication |
| **Data quality** | 6 contract rules; **97.1% valid** / **2.9% quarantined** across 17,759 events |
| **End-to-end verification** | **22/23 PASS**, 1 acceptable WARN, 0 FAIL (95.7%) |
| **Video model** | StreamViD-A: **82.54% test accuracy**, **0.9029 ROC-AUC**, 252,130 trainable params, **~75 streams per 16 GB GPU**, +~15 accuracy points over ResNet50+LSTM and I3D |
| **Platform footprint** | **~8.5 GB RAM** for Kafka + Flink + Fluss + Paimon + Iceberg + Trino + MinIO + Chatbot + monitoring on a 4 vCPU VM; **15/15** RTSP camera streams stable |
| **Analytics UX** | Vietnamese natural-language Text-to-SQL with layer routing, schema-grounded generation, self-correction (≤3 retries) and evidence image retrieval |

> **Model note.** The thesis evaluates StreamViD-A on a merged 3-dataset split (2,556 clips, 1,800/378/378) with model selection strictly on the validation split and a single test run. A follow-up controlled 3-seed study in the *Euréka 2026* research report fine-tunes the MoViNet-A3 backbone end-to-end and reports **90.46% ± 0.36% validation accuracy** and **95.32% ± 0.23% ROC-AUC** (validation split; the sealed test set is untouched). Both protocols are reported separately and are not directly comparable.

---

## Screenshots

<table>
  <tr>
    <td width="50%"><img src="assets/screenshots/live-surveillance.jpg" alt="Live surveillance grid"><br><sub><b>Live surveillance</b> — HLS camera grid with per-camera risk score, FPS, alert state and bbox-enabled video.</sub></td>
    <td width="50%"><img src="assets/screenshots/evidence-bbox.jpg" alt="Evidence viewer with person bounding boxes"><br><sub><b>Evidence view</b> — YOLOv8s + ByteTrack person boxes overlaid on the stored evidence frame.</sub></td>
  </tr>
  <tr>
    <td width="50%"><img src="assets/screenshots/alerts-review.jpg" alt="Alert review dashboard"><br><sub><b>Alert triage</b> — security alerts with location, risk score, label, review status and evidence link.</sub></td>
    <td width="50%"><img src="assets/screenshots/rag-assistant.jpg" alt="Agentic RAG assistant"><br><sub><b>Vigilance Assistant</b> — Vietnamese questions answered with tier badge, confidence, source table and evidence thumbnails.</sub></td>
  </tr>
  <tr>
    <td width="50%"><img src="assets/screenshots/streamhouse-status.jpg" alt="Streamhouse status and Flink jobs"><br><sub><b>Streamhouse Status</b> — live row counts, latency vs SLA for HOT/WARM/COLD and running Flink jobs.</sub></td>
    <td width="50%"><img src="assets/screenshots/hotspot-map.jpg" alt="Hotspot analytics"><br><sub><b>Gold analytics</b> — 7-day hotspot map, risk trend and top-risk wards driven by Trino queries.</sub></td>
  </tr>
</table>

<p align="center">
  <img src="assets/screenshots/grafana-evaluation.jpg" alt="Grafana thesis evaluation dashboard" width="90%"><br>
  <sub><b>Grafana — Thesis Evaluation Dashboard</b> — 19 panels covering incidents, active cameras, layer row counts, chatbot latency, pipeline throughput and resource usage.</sub>
</p>

<sub>Screenshots are captured from the deployed Vigilance AI interface and the thesis evaluation environment; figures are reproduced from the graduation thesis report.</sub>

---

## System Architecture

```mermaid
flowchart LR
  subgraph EDGE["Edge · GPU box"]
    CAM["RTSP cameras"] --> MTX["MediaMTX<br/>RTSP / HLS relay"]
    MTX --> INF["VioMoViNet<br/>StreamViD-A inference"]
    MTX --> BBOX["bboxAPI<br/>YOLOv8s + ByteTrack"]
  end

  subgraph DATA["Data platform · GCP"]
    KAFKA[("Kafka 4.0<br/>KRaft")]
    VAL["Flink · Contract Validator"]
    QUAR[("Quarantine topic")]
    HOTJOB["Flink · HOT Sink<br/>+ temporal join"]
    FLUSS[("Fluss HOT<br/>under 1 h · ~100 ms")]
    TIER["Tiering · every 30 min"]
    PAIMON[("Paimon WARM<br/>1 h – 7 d · ~5.9 s")]
    ARCH["Archival · 02:00 UTC"]
    ICE[("Iceberg COLD<br/>over 7 d · ~9.5 s")]
    CDC["Flink · Paimon CDC<br/>aggregations"]
    TRINO["Trino 440<br/>federation"]
    GW["Flink SQL Gateway"]
    RAG["Agentic RAG<br/>LangGraph + Gemini + ChromaDB"]
    MINIO[("MinIO S3<br/>warehouse + evidence")]
    UI["React command center"]
    OBS["Prometheus + Grafana"]
  end

  INF -->|"JSON events"| KAFKA
  KAFKA --> VAL
  VAL -->|invalid| QUAR
  VAL -->|valid| HOTJOB --> FLUSS
  HOTJOB -->|evidence frames| MINIO
  FLUSS --> TIER --> PAIMON
  PAIMON --> ARCH --> ICE
  PAIMON --> CDC
  TRINO --> PAIMON
  TRINO --> ICE
  GW --> FLUSS
  TRINO --> RAG
  GW --> RAG
  RAG --> UI
  TRINO --> UI
  BBOX -.->|"bbox / evidence overlay"| UI
  OBS -.-> UI
```

<p align="center">
  <img src="assets/diagrams/system-architecture.png" alt="Streamhouse five-layer architecture" width="100%"><br>
  <sub>Five-layer architecture: Ingestion → Processing → Tiered Storage → Unified Query → Intelligence, with observability and Pipeline Manager as cross-cutting services.</sub>
</p>

### Five Layers

| # | Layer | Responsibility | Key technologies |
|---|-------|----------------|------------------|
| 1 | **Ingestion & edge inference** | Relays RTSP streams, runs causal video inference at the edge, publishes compact JSON events to Kafka; optional bbox overlay service enriches live view and evidence frames. Kafka buffers and decouples producers from downstream. | MediaMTX, TensorFlow 2.15, FastAPI, YOLOv8s + ByteTrack, Kafka 4.0.1 (KRaft) |
| 2 | **Stream processing** | Shift-left Data Contract validation, temporal-join enrichment with `dim_camera`, write-once HOT sink, scheduled tiering and archival, CDC aggregation into daily/camera stats. Pipeline Manager handles startup, dependency waits, job submission, watchdog restarts and reconciliation. | Apache Flink 1.18.1 + PyFlink, Python orchestrator |
| 3 | **Tiered storage** | One copy of each event moves through temperature-based tiers: Fluss HOT (<1 h), Paimon WARM (1 h–7 d), Iceberg COLD (>7 d). MinIO is the single S3-compatible object store; Iceberg stores Parquet + Snappy with `incident_date` partitioning and time-travel. | Fluss 0.9.0, Paimon 0.8.2, Iceberg 1.5.2, MinIO, Hive Metastore, MySQL |
| 4 | **Unified query** | Trino federates Paimon WARM and Iceberg COLD in one SQL query (including cross-tier joins); Flink SQL Gateway executes bounded HOT queries against Fluss. | Trino 440, patched `paimon-trino-440` connector, Flink SQL Gateway |
| 5 | **Intelligence & UX** | Vietnamese natural-language analytics via Agentic RAG; operational dashboards for live cameras, alerts, evidence, analytics and system health. | LangGraph, Google Gemini, ChromaDB, FastAPI, React, Vite, Tailwind CSS, Grafana |

### Storage tiers

| Tier | Engine | Query latency | Retention | Primary use |
|------|--------|---------------|-----------|-------------|
| **HOT** | Apache Fluss | **~100 ms** (warm session) | ~1–2 hours | Live alerts, latest camera state, real-time dashboards |
| **WARM** | Apache Paimon | **5.9 s** via Trino native | 1 hour – 7 days | Near-real-time analytics, star-schema facts and dimensions, CDC aggregates |
| **COLD** | Apache Iceberg | **9.5 s** via Trino | Years (archive) | Historical investigation, compliance, time-travel queries |
| **Object store** | MinIO (S3 API) | — | Configurable | Paimon/Iceberg warehouse files and `evidence-frames` JPEG archive |

### Data lifecycle and correctness

- **Data Contracts at the source (shift-left).** Six rules (`DC-01`–`DC-06`) reject future timestamps (>1 min), malformed `camera_id`, out-of-range `risk_score`/`confidence`, and missing `event_type` on violent events; a soft rule flags high-severity events with low confidence. Invalid events are routed to `urban-safety-quarantine` with violation codes instead of polluting storage, enabling replay after a producer fix. In the thesis run, **17,247 / 17,759 events (97.1%)** passed and **512 (2.9%)** were quarantined.
- **Temporal enrichment.** `dim_camera` lives in Fluss so a Flink temporal join (`FOR SYSTEM_TIME AS OF`) can attach the camera location valid **at event time**, even if the camera is relocated later.
- **Exactly-once tiering.** Kafka → Flink → Fluss is the single write path; `tier_fluss_to_paimon.py` moves events older than one hour into Paimon every 30 minutes, and `archive_to_iceberg.py` archives data older than seven days at 02:00 UTC. Paimon primary-key dedup and Flink checkpointing (30 s) give end-to-end exactly-once semantics — verified with a TaskManager kill test (**100/100 rows** present, no duplicates).
- **Self-healing orchestration.** Pipeline Manager waits for Flink, Fluss and catalogs, creates tables, seeds `dim_camera`, submits streaming jobs, then runs a 5-minute watchdog loop, 30-minute tiering loop and daily archival loop. In testing, a cancelled HOT job was detected and resubmitted in **4 min 32 s**. Reconciliation checks run periodically against expected counts.
- **Graceful degradation.** If Kafka or MinIO goes down, VioMoViNet keeps running (publish/uploads fail soft and are logged); if bboxAPI is unavailable, alerting continues with `bbox_status = "unavailable"`. Streaming services support a safe `STOP` file to flush and exit cleanly.

<details>
<summary><b>Detailed data-flow diagram, star schema and Pipeline Manager state machine</b></summary>
<br>
<p align="center"><img src="assets/diagrams/data-flow.png" alt="Detailed data flow" width="100%"></p>
<p align="center"><img src="assets/diagrams/star-schema.png" alt="Star schema" width="80%"></p>
<p align="center"><img src="assets/diagrams/pipeline-manager.png" alt="Pipeline Manager state machine" width="100%"></p>
</details>

---

## Deep Dives

### StreamViD-A — causal video understanding

<p align="center">
  <img src="assets/diagrams/streamvid-a.png" alt="StreamViD-A architecture" width="48%"><br>
  <sub>StreamViD-A: frozen causal MoViNet-A3 appearance stream + trainable causal motion stream (frame difference → lightweight encoder → causal temporal attention).</sub>
</p>

**Design constraints.** The model must (R1) model motion over time, (R2) be causal for infinite RTSP streams with constant state, and (R3) fit many concurrent cameras on one GPU. Optical-flow two-stream models and 3D CNNs fail R3; frozen-backbone transfer alone fails to exploit motion.

**Architecture.**
- **Appearance stream (frozen):** causal MoViNet-A3 pretrained on Kinetics-600 produces a 744-d RGB feature; **8.29M parameters** are frozen and shared across all streams.
- **Motion stream (trainable):** `CausalFrameDiff` computes |frame(t) − frame(t−1)| directly from RGB, avoiding optical-flow computation; a tiny 2D CNN encodes each difference frame into a 64-d motion vector; a 4-head causal temporal attention (causal mask) pools the sequence into a 64-d motion feature.
- **Fusion + head:** concatenate 808-d features → `Dense(256)` → `Dropout(0.3)` → `Dense(2, softmax)`. Only **252,130 parameters** are trainable (~3% of 8.54M).
- **Streaming runtime:** 12 FPS sampling, per-stream causal state, scene-change reset, deque/EMA score smoothing, and a violence threshold of `risk_score ≥ 0.7`. Memory per stream does not grow with stream duration.

**Results (thesis protocol).** Three datasets merged — RWF-2000 (1,976 clips), VioPeru (280), SCFD (300) → 2,556 clips split 1,800 / 378 / 378; balanced 189/189 test set; 46 experiments; selection by validation accuracy only, test evaluated once.

| Model | Val Acc | Test Acc | Macro-F1 | ROC-AUC |
|-------|:-------:|:--------:|:--------:|:-------:|
| **StreamViD-A (`sva_03`)** | **0.8466** | **0.8254** | **0.8254** | **0.9029** |
| MoViNet-A3 | 0.8307 | 0.8122 | 0.8116 | 0.8122 |
| MoViNet-A2 | 0.8042 | 0.7937 | 0.7699 | 0.7698 |
| MoViNet-A1 | 0.8042 | 0.7778 | 0.8067 | 0.8069 |
| ResNet50+LSTM | 0.7222 | 0.6746 | 0.6746 | 0.7367 |
| I3D | 0.7169 | 0.6720 | 0.6715 | 0.7290 |

<p align="center">
  <img src="assets/diagrams/inference-server.png" alt="VioMoViNet inference server architecture" width="70%"><br>
  <sub>VioMoViNet inference server: multi-threaded StreamWorkers with shared model weights, auto-reconnecting RTSP readers and optional bbox/evidence services.</sub>
</p>

**Operational details.** StreamViD-A is served by VioMoViNet (FastAPI, one process, multi-threaded, GPU-aware assignment, `@tf.function` warm-up). The model is accompanied by a separate `bboxAPI` service (YOLOv8s + ByteTrack, pretrained, not retrained) that draws person boxes and track IDs for the operator view and stored evidence. bboxAPI never decides violence and never blocks the inference loop.

**Extended study (Euréka 2026 report).** A controlled follow-up study on the sealed RWF-2000 protocol fine-tunes MoViNet-A3 stage 4 across 3 seeds under a GPU-native TFRecord pipeline (40.23 clips/s data production, 13.46 clips/s training): **90.46% ± 0.36% validation accuracy**, **90.46% ± 0.36% macro-F1**, **95.32% ± 0.23% ROC-AUC** (8.38M parameters). The thesis protocol and this follow-up are documented separately; no sealed-test evaluation was performed before freezing all choices.

### Agentic RAG assistant

<p align="center">
  <img src="assets/diagrams/langgraph-agent.png" alt="LangGraph agent graph" width="92%">
</p>

The assistant is a typed-state LangGraph agent with six nodes and a self-correction loop:

1. **Understand query** — Gemini extracts `time_period`, location, requested metric and intent from Vietnamese text.
2. **Select data layer** — deterministic routing (no LLM cost): `< 1 hour` → **HOT (Fluss)**, `1 hour – 7 days` → **WARM (Paimon)**, `> 7 days` → **COLD (Iceberg)**.
3. **Generate SQL** — Gemini generates SQL grounded in real table/column metadata retrieved from **ChromaDB** (anti-hallucination schema context).
4. **Execute query** — HOT uses Flink SQL Gateway REST; WARM/COLD use PyTrino against Trino.
5. **Self-correct** — on SQL/runtime error, Gemini rewrites the query with the error message and schema; retry count is capped at 3 before a clear failure response is returned.
6. **Generate response** — Gemini produces a cited Vietnamese answer; the UI shows the layer badge, source table, row count, confidence and evidence images.

Example questions: *“Trong 30 phút qua có bao nhiêu vụ bạo lực?”*, *“Hôm nay camera nào ghi nhận nhiều vụ nhất?”*, *“Cho tôi xem 5 ảnh bằng chứng ở khu vực bạn vừa nói để tôi xác nhận xem.”*

API endpoints (FastAPI, port 5002, Swagger at `/docs`): `POST /chat`, `GET /api/layer-counts`, `GET /api/latency`, `GET /api/recent-incidents`, `GET /api/evidence/frames`, `GET /api/camera-status`, `GET /api/stats`. See [CHATBOT_API_DOCUMENTATION.md](docs/CHATBOT_API_DOCUMENTATION.md).

### Command center, observability & serving security

- **React dashboard** (`Violence-Urban-Safety-UI/frontend`): Live Streams HLS grid, Alerts Dashboard with evidence review, Analytics (live + 7-day Gold queries, HCM hotspot map), Vigilance Assistant, embedded Grafana, Streamhouse Status (layer health + Flink jobs) and Settings. See the screenshots above.
- **Grafana + Prometheus** dashboards: Violence Incidents Analytics, Security Monitor, Violence Analytics, Chatbot Performance, Streamhouse Architecture Monitor and the 19-panel Thesis Evaluation Dashboard. Metrics cover layer latency, throughput, event reduction from sessionization (~97.6%), Flink job health, CPU/RAM and chatbot query duration by layer.
- **Serving v4 hardening (branch `refactor/scalable-serving-transform`):** the serving path moves web reads off AI/SQL services into a bounded **Redis read projection** fed by a Kafka projector; OIDC/JWKS RS256 authentication, per-camera ACLs, httpOnly SameSite=Strict sessions, CSRF origin checks, rate limiting, admin-only allowlisted operations proxy, camera-scoped 60-second presigned S3 evidence URLs and ACL-checked media relay. Local evidence: **102 Python tests**, **21 loopback HTTP assertions**, clean frontend builds. Browser QA, real RTSP/Kafka/Flink/Redis/Trino E2E, load benchmarks, and migration gates remain tracked in [NEXT_SESSION.md](NEXT_SESSION.md).

---

## Tech Stack

| Layer | Technologies |
|-------|--------------|
| **Edge inference & CV** | TensorFlow 2.15, MoViNet-A3, StreamViD-A, OpenCV, FastAPI, YOLOv8s, ByteTrack, HLS/RTSP |
| **Messaging & stream processing** | Apache Kafka 4.0.1 (KRaft), Apache Flink 1.18.1 + PyFlink, Flink SQL Gateway |
| **Tiered storage & query** | Apache Fluss 0.9.0, Apache Paimon 0.8.2, Apache Iceberg 1.5.2, Trino 440, Hive Metastore 3.1.3, MySQL 8, MinIO |
| **AI assistant** | LangGraph, Google Gemini (2.0 Flash in thesis; configurable model), ChromaDB, FastAPI, PyTrino |
| **Frontend** | React 19, Vite, Tailwind CSS, React Router 7, Redux Toolkit, Recharts / Chart.js, hls.js, OIDC-client-ts |
| **Observability** | Prometheus, Grafana, Node Exporter, Prometheus metrics from chatbot and Flink |
| **Platform & DevOps** | Docker Compose, GCP (`e2-standard-4`, `asia-southeast1-b`), Vast.ai GPU (RTX A4000), GitHub Actions |
| **Quality & verification** | PyTest (102+ tests), HTTP smoke tests (`scripts/verification`), pytest suites for transform/chatbot/serving, thesis E2E test plan |

---

## Project Structure

```text
streamhouse-violence-detection/
├── scripts/
│   ├── streaming/          # RTSP pusher, deterministic SCVD scenarios, mock inference
│   ├── transform/          # Flink jobs, pipeline manager, contracts, sessionize, reconcile
│   ├── chatbot/            # FastAPI + LangGraph agent, Gemini + ChromaDB, self-correction
│   ├── serving/            # v4 authenticated gateway + Redis projection + media/evidence ACL
│   ├── admin/              # Admin/control API
│   ├── benchmarks/         # E2E latency and pipeline benchmark harnesses
│   ├── verification/       # Refactor v4 local + HTTP verification scripts
│   └── setup/              # Topic creation, federated query scripts
├── deploy/                 # GCP, cloud and serving Docker Compose stacks + env templates
├── docker/                 # Local full-stack Compose, Dockerfiles, env template
├── config/                 # Kafka, MediaMTX, Hive Metastore, Trino, Prometheus configs
├── data/
│   └── metadata/           # Camera registry, playlists, scenarios, RTSP schedules
├── docs/                   # Architecture, design artifacts, operations, verification reports
├── assets/
│   ├── diagrams/           # Architecture, data flow, model, star schema, LangGraph
│   └── screenshots/        # Dashboard, live streams, evidence, status, Grafana captures
├── Violence-Urban-Safety-UI/  # React frontend + Node backend (git submodule)
├── QUICKSTART.md           # Step-by-step local setup guide
├── NEXT_SESSION.md         # Current refactor handover and open gates
└── DEVELOPER_LOG.md        # Session-by-session engineering log
```

> **Dataset note.** Video footage is not committed. The RTSP simulator expects SCVD clips under `data/raw/SCVD/`; metadata and deterministic playlists are in `data/metadata/`. The thesis evaluated **15 concurrent RTSP cameras**; the current benchmark registry ships **5 deterministic SCVD scenario cameras** (`cam_01`–`cam_05`) and can be extended. Training datasets (RWF-2000, VioPeru, SCFD) live in the GPU training workspace.

---

## Getting Started

### Prerequisites

| Resource | Minimum |
|----------|---------|
| Docker | Docker Desktop / Engine 24+ with Compose v2 |
| RAM | 16 GB total (~12 GB available to containers) |
| Disk | 30 GB free (images ~20 GB on first build) |
| CPU | 4 cores |
| Optional | NVIDIA GPU (RTX A4000 16 GB class) for real inference; Google Gemini API key |
| Git | With submodule support |

### Quick start — local data stack

```bash
# 1. Clone with the UI submodule
git clone --recurse-submodules https://github.com/minhnhat1206/streamhouse-violence-detection.git
cd streamhouse-violence-detection

# 2. Configure environment
cp docker/.env.example docker/.env
#    Set GEMINI_API_KEY in docker/.env

# 3. Create the external Docker network (required by Compose)
docker network create violence-detection-net

# 4. Start the core data platform + Flink SQL Gateway
cd docker
docker compose --profile gateway up -d

# 5. Optional: deterministic RTSP simulation (needs data/raw/SCVD) + monitoring
docker compose --profile gateway --profile streaming --profile monitoring up -d

# 6. Wait for Pipeline Manager to create tables, seed dim_camera and submit jobs
docker logs -f pipeline-manager
```

Verify data is flowing:

```bash
curl http://localhost:5002/health
curl http://localhost:5002/api/layer-counts   # HOT should be > 0 shortly after events arrive
curl http://localhost:5002/api/latency        # Per-layer measured query latency
```

Open the services:

| Service | URL | Port |
|---------|-----|------|
| React dashboard (Vite dev) | http://localhost:5173 | 5173 |
| Chatbot API + Swagger | http://localhost:5002/docs | 5002 |
| Flink Web UI | http://localhost:8081 | 8081 |
| MinIO Console | http://localhost:9001 | 9001 |
| Trino | http://localhost:8082 | 8082 |
| Flink SQL Gateway | http://localhost:8083 | 8083 |
| Grafana (monitoring profile) | http://localhost:3001 | 3001 |
| Prometheus (monitoring profile) | http://localhost:9090 | 9090 |
| Kafka UI (ui profile) | http://localhost:18085 | 18085 |

### Run the frontend

```bash
git submodule update --init --recursive
cd Violence-Urban-Safety-UI/frontend
npm install
npm run dev        # http://localhost:5173
```

> On the v4 serving branch, the frontend proxies `/api` and `/media` to `SERVING_URL` (default `http://127.0.0.1:5010`). For the full authenticated serving stack, configure OIDC and run `deploy/docker-compose.serving.yml` as described in [serving-rollout.md](docs/operations/serving-rollout.md).

### Deployment topology (thesis evaluation)

| Node | Runs | Notes |
|------|------|-------|
| **AI server** — Vast.ai, 1× RTX A4000 16 GB | MediaMTX + `rtsp_pusher` (SCVD source) + VioMoViNet inference + bboxAPI + web UI | RTSP source **co-located** with inference (`localhost:8554`). Cross-network source was measured at only ~4/15 cameras due to uplink bottleneck; local loopback keeps 15/15 stable. |
| **Data platform** — GCP `e2-standard-4` (4 vCPU, 16 GB, no GPU) | Kafka, Flink (JM+TM), Fluss, Paimon, Iceberg, MinIO, Hive Metastore, MySQL, Trino, Chatbot, Grafana/Prometheus | Runs within ~8.5 GB RAM; only compact JSON events cross the network from the GPU box. |
| **Local dev** — laptop | Repo + frontend (Vite) | Never run inference, RTSP simulator, or Kafka producer on the dev machine. |

```bash
# Deploy data platform on the GCP VM (from the VM)
cd ~/streamhouse
docker compose -f deploy/docker-compose.gcp.yml --env-file deploy/.env.gcp up -d
```

See [GCP_SETUP_GUIDE.md](GCP_SETUP_GUIDE.md), [VASTAI_SETUP_GUIDE.md](docs/VASTAI_SETUP_GUIDE.md), and [RTSP_SIMULATION.md](docs/RTSP_SIMULATION.md) for full deployment steps.

### Graceful stop

```bash
# Stop infinite streaming loops first (they clear the STOP file on next start)
docker exec rtsp_pusher touch /app/tmp/STOP
docker exec rtsp-inference-mock touch /app/tmp/STOP

# Stop Compose, keeping volumes
docker compose down

# Full reset (delete data)
docker compose down -v
```

---

## Results & Verification

### Storage layer latency

| Tier | Engine | Measured | Target | Status |
|------|--------|:--------:|:------:|:------:|
| HOT | Fluss (SQL Gateway, warm session) | **~100 ms** | < 100 ms | PASS |
| WARM | Paimon (Trino native connector) | **5.9 s** | < 10 s | PASS |
| COLD | Iceberg (Trino) | **9.5 s** | < 30 s | PASS |

Trino Paimon native connector vs Flink SQL Gateway on WARM: **3–5 minutes → 5.9–13 seconds (14–23× faster)** by eliminating per-query Flink job startup; the connector was built from source with an S3A/HDFS patch for a MinIO-only cluster.

### Correctness, data quality & end-to-end tests

- **Data contracts:** 17,759 messages → 17,247 valid (97.1%), 512 quarantined (2.9%) with violation codes.
- **Exactly-once:** 100 events → kill TaskManager → recovery → exactly **100 rows** in Paimon, no loss, no duplicates.
- **Watchdog recovery:** cancelled Flink job detected and resubmitted in **4 min 32 s**.
- **Throughput/footprint:** 15 cameras, ~15 events/s, 10,226 deduplicated Paimon rows, 487 evidence JPEGs, 100% checkpoint success, **~8.5 GB RAM** cluster usage.

| Test group | Tests | PASS | WARN | FAIL |
|------------|:-----:|:----:|:----:|:----:|
| HOT layer | 3 | 3 | 0 | 0 |
| WARM layer | 3 | 3 | 0 | 0 |
| COLD layer | 3 | 3 | 0 | 0 |
| Federated query | 3 | 3 | 0 | 0 |
| Chatbot routing | 8 | 7 | 1 | 0 |
| Evidence storage | 3 | 3 | 0 | 0 |
| **Total** | **23** | **22** | **1** | **0** |

The single WARN is an ambiguous Vietnamese query (*“gần đây”* / “recently”) defaulting to a 24-hour WARM query — accepted behavior, not a data error.

### Model benchmark (thesis protocol)

| Metric / model | Result |
|----------------|--------|
| StreamViD-A test accuracy / macro-F1 / AUC-ROC | **0.8254 / 0.8254 / 0.9029** |
| Trainable parameters | **252,130** (~3% of 8.54M total) |
| Memory efficiency | ~190–300 MB VRAM per stream → **~75 concurrent streams** on a single 16 GB RTX A4000 |
| vs. MoViNet-A3, ResNet50+LSTM, I3D | Higher test accuracy and AUC; **+~15 accuracy points** over ResNet50+LSTM and I3D |
| Inference runtime | Causal streaming, constant state, 12 FPS sampling, risk threshold 0.7 |
| Follow-up 3-seed study (Euréka 2026 report) | **90.46% ± 0.36%** validation accuracy, **95.32% ± 0.23%** ROC-AUC (validation split) |

---

## Documentation

| Document | Contents |
|----------|----------|
| [QUICKSTART.md](QUICKSTART.md) | Step-by-step local stack instructions |
| [Architecture guide](docs/agent-guides/architecture.md) | Streamhouse vs Lambda/Medallion, flows, schemas |
| [Storage layers](docs/agent-guides/storage-layers.md) | HOT/WARM/COLD specifications and SQL examples |
| [Data contracts](docs/agent-guides/data-contracts.md) | Contract rules, quarantine flow |
| [Flink architecture](docs/FLINK_ARCHITECTURE.md) | Streaming jobs, orchestration and operations |
| [Agentic RAG](docs/agent-guides/agentic-rag.md) | LangGraph agent, Text-to-SQL, self-correction |
| [Chatbot API reference](docs/CHATBOT_API_DOCUMENTATION.md) | Endpoints, request/response examples |
| [RTSP simulation](docs/RTSP_SIMULATION.md) | Deterministic multi-camera SCVD scenario simulation |
| [Design artifacts](docs/design/README.md) | Business → workload → architecture → data model → contracts → serving |
| [Refactor v4 design](docs/architecture/refactor-v4.md) · [verification report](docs/verification/refactor-v4-report.md) | Serving isolation, event-correctness hardening, test evidence |
| [Serving rollout runbook](docs/operations/serving-rollout.md) | OIDC, Redis projection, media, migration and rollback |
| [Thesis performance evaluation](docs/THESIS_PERFORMANCE_EVALUATION.md) | Metrics tables and benchmark notes |
| [Demo script](docs/DEMO_SCRIPT.md) | Defense presentation walkthrough |
| [Developer log](DEVELOPER_LOG.md) | Session-by-session engineering history |
| [Next session handover](NEXT_SESSION.md) | Current priorities and open gates |

**Thesis & research reports** (project archive, not distributed in this repository):
- *“Tối ưu hóa quy trình ELT và mô hình Deep Learning trên kiến trúc Lakehouse cho bài toán phân tích video bạo lực quy mô lớn”* — Graduation thesis, HCMUTE, June 2026.
- *“Euréka 2026 — StreamViD”* — extended controlled evaluation report on the MoViNet-A3 fine-tuning protocol.

---

## Team & Context

| Role | Name | Student ID |
|------|------|------------|
| Thesis author | **Nguyen Quoc Huy** | 22133026 |
| Thesis author | **Nguyen Ngoc Minh Nhat** | 22133039 |
| Advisor | **Dr. Nguyen Thanh Tuan** | — |

**Faculty of Information Technology**  
Ho Chi Minh City University of Technology and Education (HCMUTE)  
Ho Chi Minh City, Vietnam — June 2026

*Keywords: Data Engineering · Streaming · Lakehouse · Streamhouse · Real-Time Analytics · MLOps · Computer Vision · Video Action Recognition · LLM Agents · Full-Stack*

---

<p align="center"><sub>Built with Apache Kafka, Flink, Fluss, Paimon, Iceberg, Trino, TensorFlow, LangGraph, Gemini, React and far too many Docker containers.</sub></p>
