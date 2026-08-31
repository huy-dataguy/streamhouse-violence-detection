# 08 — Data Model (Phase 9/11)

## 1. Domain entities

| Entity | Identity | Lifecycle | Notes |
|---|---|---|---|
| Camera | `camera_id` (`cam_\d{2}`) | Dài hạn, SCD2 (dim_camera valid_from/to) | nguồn csv registry |
| Event | `incident_id` (hash) | ngắn hạn → tier → archive | raw detection |
| Incident(Vụ) | `incident_uid` | 1-2h HOT → tier | sessionize từ events cùng uid |
| EventType | `event_type_id` | static | FIGHTING/STABBING/SHOOTING |
| Date/Time | `date_id`/`time_id` | static | dim_date (ngày), dim_time (giờ) |
| Location | ward/district (từ dim_camera) | Dài hạn | enrich |

## 2. Model by layer

### Bronze (raw)
- Kafka `urban-safety-alerts` (raw event) — giữ nguyên source schema.
- Paimon `violence_incidents` (event grain WARM) — copy tier, partial-update PK.

### Silver (canonical/validated)
- `violence_incidents` (event grain, validated, dedup, soft-delete `is_deleted`).
- dims: `dim_camera`(SCD2), `dim_date`, `dim_time`, `dim_event_type`.

### Gold (dimensional, grain = 1 vụ)
- `fact_violence_incident` (PK `incident_id`): start_ts/end_ts/duration_sec,
  event_count, max_risk_score, avg_confidence, frame_url, date_id, time_id, event_type_id.
- `fact_incident_person` (bbox per track).
- `daily_incident_stats` (date × location), `camera_stats` (date × camera).

### DWH?
- **Không có DWH riêng.** Gold = Paimon dimensional; BI/Trino query trực tiếp.
  (ADR-005 proposed: không tạo DWH nếu không có workload cần.)

### Serving (consumer-oriented)
- Web UI / Chatbot: read model `incidents` list + `evidence frame_url`.
- **Không ép consumer dùng Star Schema** (`docs/framework/DE_MASTER_PLAYBOOK.md` §30).

Schema code: `scripts/transform/init_star_schema_v2.py` (DDL mọi bảng).
Mapping detail: `docs/data/lineage.md`.
