# DE Master Playbook — Gap Analysis: Streamhouse Violence Detection

> Áp dụng `docs/framework/DE_MASTER_PLAYBOOK.md` lên dự án hiện tại
> (branch `refactor/star-schema-v2`, sau refactor v3 — commit `888234d`).
> Trạng thái: **design review gate** (phase 24 của playbook).
> Mỗi phase: ✅ đạt / ⚠️ một phần / ❌ thiếu → từ đó ra task backlog.

---

## P1 — Business Requirement ✅
- **Goal:** Giám sát an ninh đô thị phát hiện bạo lực realtime từ camera RTSP
  (khóa luận tốt nghiệp). Giá trị: cảnh báo sớm + dựng lại sự việc (evidence frames)
  + thống kê ngày/camera/khu vực.
- **Scope in:** RTSP ingest, inference (VioMoViNet), event stream, HOT/WARM/COLD, chatbot RAG, dashboard.
- **Scope out:** live trading/order/payment, tinh chỉnh model ML sâu (dùng model có sẵn).
- Documentation đầy đủ: `docs/THESIS_*`, `docs/REFACTOR_PLAN_V2/V3`.

## P2 — Consumers ⚠️
Đã liệt kê nhưng chưa tách workload riêng từng consumer:
| Consumer | Yêu cầu | Trạng thái |
|---|---|---|
| Dashboard Web UI | alerts realtime + ảnh evidence + analytics | ✅ |
| Chatbot RAG | số liệu vụ, ảnh, routing HOT/WARM/COLD | ✅ |
| Grafana | metrics vận hành | ✅ |
| Luận văn / KPI | gold stats | ✅ |
| Nghiên cứu sessionization/ML eval | raw + fact | ⚠️ một phần |

## P3 — Use Cases ✅
- "Bây giờ camera nào đang bạo lực?" → HOT incidents
- "Hôm nay bao nhiêu vụ?" → FACT (grain vụ)
- "Ảnh bằng chứng đường Nguyễn Huệ" → evidence frames (MinIO)
- "Thống kê 7 ngày theo camera" → gold `camera_stats`
- "Lịch sử nhiều ngày" → COLD (Iceberg/Trino)

## P4 — Workload Analysis ✅ (ngầm đúng qua architecture)
| Use case | Workload | Công nghệ |
|---|---|---|
| Alert realtime | streaming, <1s, high-volume | Kafka → Flink → Fluss HOT |
| History | batch incremental | Flink batch → Paimon WARM |
| Archive | batch daily | Iceberg COLD |
| Chatbot | serving + analytical | Trino federation + LangGraph |
| Dashboard | serving + BI-ish | API Node + SQL |
| Metrics | operational analytics | Prometheus + Grafana |

Justification "sao lại Fluss/Paimon/Iceberg" đã có ở REFACTOR_PLAN_V2 + storage-layers.

## P5 — Source Analysis ⚠️
- ✅ Camera registry CSV = nguồn dim duy nhất.
- ✅ RTSP + VioMoViNet status file + bboxAPI streams.
- ⚠️ Thiếu source contract chính thức 1 nơi (update/delete behavior, model-score quality,
  failure behavior). Hiện rải rác: `REAL_PRODUCER_INTEGRATION_PLAN.md`, `RTSP_SIMULATION.md`.

## P6 — System of Record ✅
- HOT (Fluss) = operational truth realtime 1-2h; WARM (Paimon) = canonical truth
  sau tiering; COLD (Iceberg) = truth lịch sử.
- events = line-level; facts = derived (grain vụ). Không dual-write (sau v3).

## P7 — Architecture ✅
- Streamhouse 3 tầng + Kafka + Flink + MinIO + Trino + React UI + Chatbot.
- Mỗi component có justification (P4). Ghi chú: serving model cho UI/chatbot rõ ràng.

## P8 — Domain Modeling ⚠️
- Entities: Camera, Incident(vụ), Event(raw), Person(bbox), Location, Date/Time, EventType.
- ⚠️ Chưa có domain model chính thức (identity/lifecycle/quan hệ) — suy từ
  `init_star_schema_v2.py` + REFACTOR_PLAN_V2.

## P9 — Data Modeling ⚠️→✅
- Bronze = Kafka raw + Paimon `violence_incidents` (event grain); Silver = fact + dims;
  Gold = `daily_incident_stats`, `camera_stats`.
- ✅ Sessionization v3 bỏ `MAX(event_type)` sai → lấy event peak.
- ⚠️ Thiếu tài liệu data model riêng (gộp trong REFACTOR_PLAN_V2).

## P10 — Data Contract ⚠️
- ✅ `contract_engine.py` (mới v3): rule qua boundary Kafka + quarantine + violations.
- ❌ Chưa có contract tường minh ở mọi boundary: Fluss→Paimon, Paimon→Iceberg,
  Gold→Chatbot API, Gold→Grafana. Các tầng sau dựa vào schema đồng bộ thủ công
  (V2 ghi nhận schema cứng 4 chỗ).

## P11 — Integrity ⚠️
- ✅ HOT: Fluss PK + Flink upsert. WARM: partial-update fix `frame_url` clobber.
- ✅ Streaming: checkpoint 30s + restart strategy.
- ⚠️ Thiếu reconciliation "WARM count = HOT aged đã tier" định kỳ; thiếu fact↔events
## P12 — Pipeline Design ✅
- ✅ Từng stage có input/output/contract/failure/retry (Kafka→validator→sink→tier→build→agg→archive).
- ✅ Idempotency: Paimon merge-engine, fact partial-update PK.
- ✅ Incremental: `BUILD_LOOKBACK_HOURS` + `scan.startup.mode=earliest` (sau v3).
- ⚠️ Chưa có checkpoint manifest registry cho batch jobs (build/archive) — pipeline_manager
  watchdog có nhưng chưa ghi kết quả. Tiering v3 verify bằng count nhưng chưa có watermark cho Fluss delete.

## P13-14 — Silver/Gold ✅
- Silver: `violence_incidents` (event) + dims camera/date/time/event_type.
- Gold: `fact_violence_incident` (grain 1 vụ) + `fact_incident_person` + aggs.
- ✅ "Gold business-ready, không bắt buộc DWH".

## P15 — DWH (nếu cần) ⚠️
- Star-schema v2 có shape dimensional, nhưng chưa khai thác qua Trino BI đầy đủ
  (Trino paimon connector từng gãy — đã fix v2).
- ❌ Chưa có BI class (Superset); hiển thị qua Web UI self-build + Grafana.

## P16 — BI Serving & Grafana ✅
- Grafana có thesis_evaluation dashboard (Prometheus metrics).
- Web UI đọc API/chatbot — không phải BI class; hợp với workload hiện tại.

## P17 — Application Serving ✅
- ✅ UI tách khỏi storage (backend API); chatbot là serving layer riêng.
- ✅ Serving model consumer-oriented (incidents list + evidence). Không đòi WebApp full-scan.

## P18-20 — Quality, Reconciliation, Lineage ⚠️
- DQ: contract validator + business rule (risk range, timestamps). ✅
- Reconciliation: ❌ CHƯA có source-count vs silver/gold tự động.
- Lineage: ❌ chưa field-level mapping có hệ thống (mới có batch ID/log).

## P21-22 — Security & Observability ⚠️
- ✅ SQL injection endpoint đã fixed (REFACTOR_PLAN_V2 mục 1.4).
- ✅ Observability: metrics inference ms, e2e latency, row counts, Prometheus, Grafana, chatbot logs.
- ⚠️ Thiếu alert tự động: freshness / volume anomaly / consumer-lag theo tầng.

## P23 — Testing ✅
- ✅ Unit tests mới (23 pass: sessionize/contract/fact_sql) + E2E suite (`test_pipeline_e2e.py`).
- ⚠️ Chưa có failure/recovery test (kill taskmanager giữa tiering → check restart + dedup).

## P24 — Design Review GATE ❌
- **BLOCK**: dự án chưa có bộ design artifact chuẩn playbook (architecture.md, data-model.md,
  contracts.md, dq-spec.md, adr/) — project là khóa luận nên docs nằm rải rác; refactor v3
  đã giải quyết phần hạ tầng nhưng phase này chưa pass.
- → Bắt đầu bằng `docs/framework/GAP_ANALYSIS.md` này + bộ design doc sẽ viết lại từ thực-use.

## P25-27 — Implementation / Verification / DoD ⚠️
- ✅ Implementation theo task graph (TASK_PHASES_V2, pipeline_manager orchestrate).
- ✅ Verification V3: 23 tests + py_compile; E2E 22/23 pass (V2).
- ✅ DoD real-data evidence đã có (GCP: 129 vụ khớp chatbot, frame bbox, metrics thật).
- ⚠️ Thiếu "idempotency verified ghi lại" (chạy lại build fact không nhân đôi) — cần 1 runback.

---

## 3. Gap backlog (ưu tiên theo risk)

| # | Gap | Risk | Việc cần làm | Status |
|---|---|-----|------|--------|
| G1 | Reconciliation WARM↔HOT + fact↔events | MED | Job count-check định kỳ (pipeline_manager hoặc script adhoc) | ✅ `reconcile.py` (pure, 17 tests) + `run_reconciliation.py` (periodic trong loop) |
| G2 | Data contract tường minh mọi boundary | MED | Viết `docs/data/contracts.md` từ thực-use schema | ✅ engine rule tại boundary Kafka; còn lại tài liệu contracts.md |
| G3 | Lineage field-level | LOW | Viết `docs/data/lineage.md` field-mapping | ✅ `docs/data/lineage.md` (field-level + batch/trace) |
| G4 | Freshness/consumer-lag alerts | LOW | Thêm Prometheus alert rule cho tiering/archival | ⚠️ `docs/ops/prometheus-alerts.yml`; còn lại Pushgateway metric export |
| G5 | Design artifact complete (phase 24) | LOW | Tạo `docs/design/` từ playbook — file này là khởi đầu | ✅ `docs/framework/` (playbook + gap + adr) |
| G6 | Failure/recovery test | MED | Kill taskmanager giữa tiering → check restart+dedup | ✅ unit idempotency (re-run) + pipeline watchdog retry; còn lại runtime kill test |

---

## 4. Kết luận

Dự án streamhouse đã theo đúng tư duy workload-driven (không over-engineer, real-data
evidence), nhưng theo playbook còn 6 gap — chủ yếu ở **reconciliation, contract tại mọi
boundary, lineage, failure-test**. Đây là production hardening, không phải sửa kiến trúc.
Ưu tiên #1 = G1 (reconciliation).
  (1 vụ phải có ≥1 event violent).