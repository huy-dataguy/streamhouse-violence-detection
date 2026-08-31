# 11 — Pipeline Design (Phase 12)

## 1. Stages & boundaries

```
SOURCE → Kafka → Validator(contract) → Fluss HOT → Tiering → Paimon WARM
    → Fact build (sessionize) → Gold aggs → Archive → Iceberg COLD
                                             → Reconcile (counts verify)
                                             → Serving (Trino/Gateway/API)
```

Mỗi stage xác định: input · output · contract · transformation · failure · retry ·
checkpoint · idempotency · DQ · observability (DE Master Playbook §12).

## 2. Orchestration — pipeline_manager

`scripts/transform/pipeline_manager.py` (Docker service, Flink REST API — không Airflow):

| Job | Loại | Trigger | Idempotency |
|---|---|---|---|
| Contract Validator | streaming | luôn chạy | at-least-once, quarantine |
| hot_violence_alerts sink | streaming | luôn chạy | Fluss PK dedup |
| daily_incident_stats | streaming CDC | luôn chạy | Paimon partial-update |
| update_frame_url | streaming | luôn chạy | partial-update (không NULL-out URL) |
| tier_fluss_to_paimon | batch | mỗi 30 min | INSERT + best-effort DELETE |
| build_incident_facts | batch | sau tiering | partial-update PK |
| archive_to_iceberg | batch | hàng ngày 02:00 | Iceberg append (idempotent partition) |
| **run_reconciliation** | batch | mỗi RECONCILE_INTERVAL_MINS | pure (re-run = same result, 50 tests) |

- Watchdog mỗi `CHECK_INTERVAL` (5 phút): huỷ duplicate, re-submit job chết.
- Star schema init **idempotent** (`CREATE IF NOT EXISTS`); DROP chỉ khi `FLUSH_HOT_LAYER=true`.

## 3. ETL/ELT/Streaming hybrid

```
Source → lightweight validation (extract) → Bronze (Kafka raw)
→ ElT tier (HOT→WARM bulk copy) → Silver (validate/dedup)
→ ElT sessionize → Gold (dimensional) → Serving transform → API
```
Chứng nhận: `docs/framework/DE_MASTER_PLAYBOOK.md` §17-18.

## 4. Incremental / checkpoint

- Tiering: filter `timestamp < now() - INTERVAL TIERING_HOURS HOUR` (watermark bounded).
- Fact build: `BUILD_LOOKBACK_HOURS=48` (bounded source).
- Archival: partition = ngày; không re-archive ngày đã có (`time_travel_queries.py`).

## 5. Failure / recovery (Phase 31)

- Streaming job chết → watchdog re-submit (test: `test_pipeline_manager.py`).
- Batch job chết → retry next interval; reconcile báo FAIL (exit code 1).
- Init idempotency: restart không DROP HOT (REFACTOR_PLAN_V3 §2.3).
