# Data Contracts — Streamhouse Violence Detection

> Áp dụng DE Master Playbook phase 10 — contract tại **mỗi data boundary quan trọng**.
> Mỗi contract mô tả: fields · types · nullability · identity · semantics ·
> timestamps · uniqueness · evolution rules · invalid-data behavior.

## Các boundary

```
SOURCE (Camera/API/stream)
   ↓ ingestion boundary
KAFKA topic `urban-safety-alerts`
   ↓ contract boundary  (data_contract_validator.py / contract_engine.py)
Fluss HOT
   ↓ tiering boundary
Paimon WARM
   ↓ archival boundary
Iceberg COLD
   ↓ serving boundary
API / Web UI / Chatbot / Grafana
```

---

## 1. SOURCE → Kafka `urban-safety-alerts` (ingestion boundary)

**Producer:** `rtsp_inference_mock.py` (VioMoViNet edge) + `rtsp_pusher.py`.

| field | type | nullable | identity / semantics |
|---|---|---|---|
| event_id | STRING (UUID) | NOT NULL | unique event (producer-generated) |
| incident_uid | STRING | cảnh báo (warning) | gợi ý unit của vụ; có thể thiếu khi producer restart |
| camera_id | STRING `^cam_\d{2}$` | NOT NULL | FK → dim_camera.camera_id |
| timestamp | TIMESTAMP_LTZ | NOT NULL | event_time (frame capture ts) |
| risk_score | DOUBLE ∈ [0,1] | NOT NULL | mô hình dự đoán bạo lực |
| confidence | DOUBLE ∈ [0,1] | NOT NULL | confidence của prediction |
| is_violent | BOOLEAN | NOT NULL | có vượt ngưỡng không |
| event_type | STRING | NOT NULL nếu is_violent | FIGHTING/STABBING/SHOOTING/... |
| people_count | INT ≥ 0 | NULLABLE | số người phát hiện |
| bbox | JSON | nullable | danh sách bbox [{track_id, x,y,w,h,score,person_role}] |
| frame_url | STRING (pre-signed MinIO) | nullable | ảnh chứng cứ (có thể sau) |

**Evolution:** thêm cột mới → backward-compatible (nullable). Xoá cột → breaking.

**Invalid-data behavior:** record fail `PARSING_ERROR` hoặc `INVALID_TIMESTAMP_FORMAT`
hoặc `INVALID_CAMERA_ID` hoặc `RISK_SCORE_OUT_OF_RANGE`/`CONFIDENCE_OUT_OF_RANGE`
hoặc `MISSING_EVENT_TYPE` → được đưa vào topic `urban-safety-quarantine` và **KHÔNG**
vào pipeline chính (contract_engine.py, mức CRITICAL). `LOW_CONFIDENCE_CRITICAL`,
`MISSING_INCIDENT_UID` là warning — vẫn qua pipeline nhưng log.

---

## 2. Kafka → Fluss HOT `fluss.security.hot_violence_alerts`

**Chuyển đổi:** `sink_to_fluss_enriched.py` (Kafka → temporal join dim_camera → Fluss).

| field | type | nullable | ghi chú |
|---|---|---|---|
| incident_id | STRING (PK) | NOT NULL | natural key event, hash(event_id+camera+ts) |
| incident_uid | STRING | nullable | giữ lại từ source |
| camera_id | STRING | NOT NULL | join dim_camera |
| timestamp | TIMESTAMP(3) | NOT NULL | event_time |
| risk_score | DOUBLE | NOT NULL | |
| confidence | DOUBLE | NOT NULL | |
| is_violent | BOOLEAN | NOT NULL | |
| event_type | STRING | nullable | |
| location | STRING | nullable | enrich từ dim_camera |
| ward_id / district | STRING | nullable | enrich từ dim_camera |
| people_count | INT | nullable | |

**Uniqueness:** incident_id PK (NOT ENFORCED). Deduplication bởi Paimon partial-update.

---

## 3. Fluss HOT → Paimon WARM `paimon.security.violence_incidents`

**Chuyển đổi:** `tier_fluss_to_paimon.py` (insert aged events → Paimon, best-effort delete Fluss).

Bảo toàn **đủ** cột source + `is_deleted` (soft-delete cũng được tier). `frame_url`
cập nhật bởi `update_frame_url.py` (Kafka `frames-uploaded` → upsert partial-update).

**Contract R2 (reconcile):** `COUNT(*) - COUNT(DISTINCT incident_id) == 0` trên bảng này.

---

## 4. Paimon WARM → Gold `fact_violence_incident` / `daily_incident_stats`

**Chuyển đổi:** `build_incident_facts.py` (sessionize.py → upsert fact, partial-update PK) +
`aggregate_paimon.py` (CDC → gold aggs).

| field | type | ghi chú |
|---|---|---|
| fact_violence_incident.incident_id | STRING (PK) | = sessionized incident_uid (stable after v3) |
| fact_violence_incident.date_id | DATE | FK dim_date (grain ngày) |
| fact_violence_incident.event_type_id | INT | FK dim_event_type |
| fact_violence_incident.start_ts / end_ts | TIMESTAMP(3) | từ sessionize (gaps-and-islands) |
| fact_violence_incident.event_count | BIGINT | số violent event trong vụ |
| daily_incident_stats.date | DATE (PK) | grain ngày × location |
| daily_incident_stats.total_incidents | BIGINT | = count(distinct fact.incident_id) cùng ngày |

**Contract R5 (reconcile):** `gold.total_incidents theo ngày == count(fact) theo ngày`.

---

## 5. Gold / WARM → Serving (API / Web UI / Chatbot)

**Chuyển đổi:** backend API (Node) query Trino federation `paimon` + `iceberg`.

| endpoint | nguồn | freshness SLA |
|---|---|---|
| `/api/incidents/hot` | Fluss HOT (realtime) | ≤ 2s |
| `/api/incidents/history` | Paimon WARM | ≤ 1 min (tier lag) |
| `/api/stats/daily` | Gold `daily_incident_stats` | ≤ 5 min |
| `/api/frame/:id` | MinIO (frame_url) | ≤ 10s |

**Contract R1 (source boundary):** `valid + invalid == total` ở validator —
được log qua `urban-safety-quarantine`.

---

## Quy tắc áp dụng chung

1. **Identity:** natural key (event_id, incident_id, incident_uid) làm source of truth.
2. **Uniqueness:** mọi bảng fact PK (NOT ENFORCED) → reconcile R2 bắt duplicate.
3. **Evolution:** thêm nullable → OK; rename/drop → cần migrate + bump contract version.
4. **Nullability:** field đánh dấu NOT NULL ở source bị drop → FAIL boundary ngay.
5. **Invalid-data:** CRITICAL → quarantine; WARNING → log + qua pipeline (không chặn).
