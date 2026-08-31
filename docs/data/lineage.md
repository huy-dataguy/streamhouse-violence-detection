# Data Lineage — Streamhouse Violence Detection

> DE Master Playbook phase 20: biết **`source.field → boundary → target.field`** để
> dò nguồn gốc bug. Dựa trên schema thực trong `init_star_schema_v2.py`.

## Tầm nhìn tổng thể

```
                       SOURCE
     cam stream / rtsp_inference_mock (VioMoViNet)
                         │
                         ▼
        urban-safety-alerts  (Kafka)
            ├─► data_contract_validator (contract_engine)
            └─► urban-safety-quarantine  (Kafka, invalid)
                         │
                         ▼
        sink_to_fluss_enriched (temporal join dim_camera)
                         │
            ┌────────────┴────────────┐
            ▼                        ▼
   Fluss HOT                (tier_fluss_to_paimon)
   hot_violence_alerts                │
   hot_violence_incidents  ◄──────────┘
            │                          │
            │  (update_frame_url)      │
            ▼                          ▼
   Paimon WARM              Paimon WARM
   violence_incidents  ◄──  violence_incidents (aged)
   (event grain)                │
            │  (build_incident_facts, sessionize.py)
            ▼
   Paimon WARM
   fact_violence_incident
   fact_incident_person
         │
         ▼
   (aggregate_paimon)
   daily_incident_stats
   camera_stats
         │
         ▼
   ┌─────┴─────────┐
   ▼               ▼
 Iceberg COLD   Serving layer
 (archive_)    ─ Trino → API/UI/Chatbot/Grafana
```

## Field-level mapping

### SOURCE event → Fluss `hot_violence_alerts`

| source field | hot_violence_alerts | notes |
|---|---|---|
| event_id | incident_id (hash) | natural key, hash(event_id+camera+timestamp) |
| incident_uid | incident_uid | |
| camera_id | camera_id | + temporal join dim_camera → location/ward_id/district |
| timestamp | timestamp | event_time |
| risk_score | risk_score | |
| confidence | confidence | |
| is_violent | is_violent | |
| event_type | event_type | |
| people_count | people_count | |
| bbox | people_json (enrich) | converted JSON |
| (dim_camera) | location, ward_id, district | enriched |

### Fluss `hot_violence_alerts` → Paimon `violence_incidents` (event grain)

| hot field | violence_incidents | notes |
|---|---|---|
| incident_id | incident_id (PK) | |
| incident_uid | incident_uid | |
| camera_id | camera_id | |
| timestamp | timestamp | |
| risk_score | risk_score | |
| confidence | confidence | |
| is_violent | is_violent | |
| event_type | event_type | |
| location/ward_id/district | location | ward_id/district folded into location |
| people_count | people_count | |
| — | is_deleted | soft delete cũng tier |
| frame_url (Kafka update) | frame_url | upsert bởi update_frame_url.py |

### Paimon `violence_incidents` → `fact_violence_incident` (grain = 1 vụ)

Sessionized bởi `sessionize.py` (gaps-and-islands theo event_time + camera_id,
gap > INCIDENT_GAP_SECONDS). Mỗi vụ gom thành 1 fact row:

| violence_incidents | fact_violence_incident | notes |
|---|---|---|
| incident_uid (session key) | incident_id (PK) | = session incident_uid |
| camera_id | camera_id | |
| timestamp → date | date_id | FK dim_date |
| timestamp → hour | time_id | FK dim_time |
| event_type | event_type_id | FK dim_event_type (lookup) |
| min(timestamp) | start_ts | |
| max(timestamp) | end_ts | |
| (end-start) | duration_sec | |
| count(*) | event_count | số violent event |
| max(risk_score) | max_risk_score | |
| avg(confidence) | avg_confidence | |
| is_violent | is_violent | |
| max(people_count) | people_count | |
| frame_url của peak | frame_url | từ event PEAK (risk_score max) |
| now() | created_at | |

### Paimon fact → Gold `daily_incident_stats`

| fact field | daily_incident_stats | aggregate |
|---|---|---|
| date_id | date | GROUP BY |
| — | total_incidents | count(distinct incident_id) |
| — | violent_incidents | count nếu is_violent |
| — | avg_risk_score | avg(max_risk_score) |

### Gold / WARM → Iceberg COLD (archival)

Tuong tự violence_incidents + fact (copy nguyên schema, partitioned by date).

## Batch ID / checkpoint traceability

- Mỗi `run_reconciliation` job gắn `pipeline.name=run_reconciliation` → log Flink job
  chứa timestamp + counts.
- `tier_fluss_to_paimon` ghi checkpoint manifest (REFACTOR_PLAN_V3 §2.1) gồm
  `hot_cutoff_ts` + `inserted_rows` + `deleted_rows`.
- `build_incident_facts` ghi `session_window_start/end` vào log.

## Tools

- Thu thập runtime: `run_reconciliation.py` (queries Paimon qua Flink batch).
- Kiểm tra logic: `tests/test_reconciliation.py`.
