---
name: de-master-playbook
description: "Data Engineering Master Playbook — quy trình chuẩn end-to-end cho MỌI dự án DE (DSH/agent coding). THỨ TỰ BẮT BUỘC: Business → Consumer → Use Case → Workload → Source → System-of-Record → Architecture → Domain/Data Model → Data Contract → Integrity → Pipeline → Serving → Quality → Verification → Code → E2E Proof. Cấm bắt đầu bằng technology. Load khi nhận BẤT KỲ task data engineering nào."
whenToUse: "Bất kỳ task DE nào: pipeline mới, data platform, lakehouse/DWH/OLTP/serving, data modeling, contract, DQ, reconciliation, lineage, ETL/ELT/streaming, chọn stack, đánh giá/refactor dự án dữ liệu."
version: "1.0.0"
author: Dataguy
license: MIT
tags: [data-engineering, playbook, architecture, workload, data-modeling, data-contract, data-quality, serving, verification]
metadata:
  version: "1.0.0"
  author: Dataguy
  tags: [data-engineering, playbook, dwh, lakehouse, contract, dq, e2e]
---

# DE Master Playbook — End-to-End Data Engineering Design & Implementation Framework

> Đây là CHUẨN of record cho mọi dự án DE của Dataguy (DSH + agent coding).
> Không phải gợi ý — là order of operations bắt buộc.
> Điểm mấu chốt: **KHÔNG có một pipeline duy nhất áp cho mọi project.** Agent
> phải đi qua các bước quyết định; architecture được chọn theo workload.

---

## 0. Nguyên tắc nền tảng

KHÔNG bắt đầu bằng:
```
"Project này dùng Kafka hay Airflow?"
"DWH hay Lakehouse?"
"PostgreSQL hay ClickHouse?"
"ETL hay ELT?"
```

Mà bắt đầu bằng chuỗi bắt buộc:

```
BUSINESS → CONSUMER → USE CASE → WORKLOAD → DATA REQUIREMENTS → ARCHITECTURE
→ DATA MODEL → DATA CONTRACT → PIPELINE DESIGN → INTEGRITY + DQ → SERVING
→ VERIFICATION → IMPLEMENTATION → E2E PROOF
```

> **Technology selection là KẾT QUẢ CỦA architecture decision, không phải điểm bắt đầu.**
> Mỗi choice phải có workload justification. Không có bộ architecture bắt buộc.
---

## 1. Các phase — checklist bắt buộc (agent phải trả lời từng câu trước khi code)

### P1 — Business Requirement
- Business goal là gì (giá trị nghiệp vụ)? Nếu hệ thống không tồn tại thì vấn đề gì xảy ra?
- Scope: in-scope / out-of-scope (tránh over-engineer).
- Cấm viết "build Kafka + Spark pipeline" làm goal — đó là implementation.

### P2 — Consumers
- Ai sử dụng dữ liệu? (analyst / BA / ML / webapp / monitoring / ...)
- Mỗi consumer có thể tạo MỘT workload khác nhau — liệt kê riêng.

### P3 — Use Cases
- Họ dùng dữ liệu để làm gì? Liệt kê các câu hỏi cụ thể (input cho workload analysis).
- Ví dụ: "Sentiment của Tech 30 ngày?" / "Top company negative?" / "Latest news AAPL?"

### P4 — Workload Analysis (QUYẾT ĐỊNH ARCHITECTURE)
Với từng use case, xác định:
- read/write, latency, throughput, concurrency, data volume, historical depth
- aggregation, transactionality, streaming, consistency, freshness, access pattern
- Phân loại: OLTP / OLAP / Streaming / Batch / ML / App Serving / BI / Search / Operational Analytics.

### P5 — Source Analysis
Với từng source: owner, type, schema, identifiers, update/delete behavior, timestamp
semantics, frequency, batch/stream, rate limit, pagination, CDC availability, data
quality, historical availability, failure behavior.

### P6 — System of Record
- Câu hỏi: "Source of truth cho nghiệp vụ?" (Order→Postgres OLTP; News→Lakehouse Bronze;
  Tick→immutable raw).
- KHÔNG hai nơi tranh "operational truth".

### P7 — Architecture (bây giờ mới chọn tech)
- OLTP? / Lakehouse? / DWH? / Serving DB? / Cache? / Search? ... hay tổ hợp nào.
- Mỗi component phải có workload justification. Không thêm middleware vô cớ.

### P8 — Domain Modeling
- Xác định entities + relationships + identity + ownership + lifecycle TRƯỚC khi thiết kế
  physical. Đây là conceptual model, chưa phải bảng.

### P9 — Data Modeling theo layer/workload (QUAN TRỌNG)
| Layer | Modeling style |
|---|---|
| OLTP | Relational → normalized → ERD |
| DWH | Dimensional → fact/dimension/grain → Star/Snowflake |
| Lakehouse | KHÔNG bắt buộc 1 model — Bronze(raw) / Silver(canonical) / Gold(dimensional·wide·aggregate) |
| Serving | consumer-oriented: read model / denormalized / MV / search doc / KV |

- Lakehouse ≠ luôn Star Schema. Gold ≠ luôn DWH. DWH ≠ luôn WebApp query trực tiếp.

### P10 — Data Contract (tại MỌI boundary)
- Contract tồn tại: Source→Ingestion, Bronze→Silver, Silver→LLM, Gold→DWH, DWH→Serving, Serving→API.
- Mỗi contract mô tả: fields, types, nullability, identity, semantics, timestamps, uniqueness,
  valid ranges, evolution rules, invalid-data behavior.
- **Contract ≠ Constraint** (OLTP constraint do DB enforce; contract là "dữ liệu nào được phép
  qua boundary").

### P11 — Integrity theo hệ thống (KHÔNG dùng 1 kiểu cho mọi nơi)
- OLTP: PK/FK/UNIQUE/NOT NULL/CHECK/transaction.
- DWH: fact grain, dim validity, fact completeness, referential, SCD, business rules, reconciliation.
- Lakehouse: schema enforcement, contract, dedup, partition, CDC, lineage, idempotency, replay, reconciliation.
### P12 — Pipeline Design (bây giờ mới thiết kế pipeline)
- Mỗi stage: input / output / contract / transformation / failure / retry / checkpoint /
  idempotency / dq / observability.
- ETL or ELT: **chọn theo stage** (không chọn cho cả project).
- Batch or Streaming: **có thể hybrid** (backfill=batch, ingestion=stream, alert=stream, daily metric=batch).
- Idempotency: "chạy lại cùng input thì điều gì?" — natural key / dedup key / MERGE / upsert /
  checkpoint / exactly-once-or-at-least-once.
- Incremental: watermark/cursor/updated_at/event_time/partition/CDC offset + initial vs
  incremental vs backfill vs replay.

### P13-14 — Silver & Gold
- Silver: clean/canonical/validated/dedup/standardized. Không nhất thiết 3NF textbook.
- Gold: business-ready — dimensional (fact_news, dim_...) HOẶC wide (company_sentiment_daily)
  HOẶC aggregate (company_daily_metrics). Chọn theo consumer/workload.

### P15 — DWH (chỉ khi workload yêu cầu)
- Business process / grain / facts / dims / measures / keys / SCD / conformed dims.
- Không tạo DWH nếu workload không cần.

### P16 — BI Serving & Grafana
- BI (Superset): Gold → Trino/DWH → Superset. Không thêm DB trung gian không có lý do.
- Grafana: metrics/monitoring/time-series — có thể nguồn khác với BI.

### P17 — Application Serving
- Không mặc định WebApp đọc thẳng Lakehouse/DWH. Nếu cần low-latency/high-QPS/auth:
  Gold/DWH → Serving transformation → Serving DB (Postgres/ClickHouse/ES/Redis/Mongo tùy
  workload) → API → WebApp.
- Serving model ≠ DWH model: consumer-oriented read model (1 row = đủ thông số cho 1 view).

### P18-20 — Quality, Reconciliation, Lineage
- DQ tại mọi layer: source/bronze/silver/gold/dwh/serving (schema, dedup, grain, completeness,
  semantics).
- Reconciliation: source-count vs bronze vs silver vs gold — phải biết mất dữ liệu vì đúng hay bug.
- Lineage: source→...→API + field-level mapping. Không cần platform phức tạp ngay, nhưng
  architecture phải có lineage concept.

### P21-22 — Security & Observability
- Security: authn/z, secret, network, PII, input validation, audit — tại mọi boundary.
  Agent tool→DB→prod phải có policy.
- Observability: pipeline status/latency/throughput/freshness/volume/error-rate/dq-fail/
  consumer-lag/LLM-failures/API-latency/resource.

### P23-24 — Testing & Design Review
- Tests: unit/integration/contract/dq/pipeline/failure-recovery/security/api/e2e.
- TRƯỚC code: produce architecture.md, data-model.md, lakehouse.md, dwh.md, serving.md,
  pipeline.md, contracts.md, dq-spec.md, ADRs. Review coherence Business→...→Serving.
  **Contradiction = BLOCK**, không code tiếp.

### P25-26 — Implementation Plan & Code
- Task graph với dependencies explicit (T1 source adapter → T2 bronze → ... → T12 E2E).
- Code theo design: src/tests/infra/db/pipelines/configs/contracts.
- Phát hiện design sai → ADR proposal → review → update design → continue. Cấm tự ý đổi architecture.

### P27-29 — Verification, Evidence, DoD
- Verification ladder: static → unit → integration → contract → DQ → runtime → real data →
  serving → API → E2E.
- Evidence: mỗi requirement → design → impl → test → runtime evidence → verification.
- **DoD chỉ đạt khi**: requirement + architecture + contract + impl + tests + DQ + **real data
  reaches target** + idempotency + observability + E2E + evidence. Unit-test-xanh KHÔNG phải Done.

### P30-31 — Deployment & Operations
- initial/incremental/backfill/replay/rollback/disaster-recovery + config/secrets/metrics.
- Production cần: monitor/alerts/freshness/DQ/incident/reprocess/backfill/schema-evolution/
  cost/capacity. Pipeline không kết thúc khi code merge.
---

## 2. Agent rule — 10 "Không"

1. Không: technology → tìm chỗ dùng nó.
2. Không: Lakehouse → assume Star Schema.
3. Không: Gold → assume DWH.
4. Không: DWH → assume WebApp query trực tiếp.
5. Không: WebApp → assume bắt buộc serving DB.
6. Không: Pipeline → assume ETL-only.
7. Không: Pipeline → assume ELT-only.
8. Không: bỏ qua bước tư duy mà workload/risk yêu cầu.
9. Không: pytest xanh = Done.
10. Không: code trước khi design review coherence pass (contradiction = block).

---

## 3. Artifact structure bắt buộc (tạo trước/trong design)

```
project/
├── AGENTS.md
├── docs/
│   ├── requirements/         vision, scope, functional, non-functional
│   ├── architecture/         system-architecture, workload, data-model, lakehouse, dwh, serving, pipeline
│   ├── data/                 source-catalog, contracts, dq, lineage
│   ├── adr/
│   ├── verification/
│   └── operations/
├── contracts/
├── src/  tests/  pipelines/  db/  infra/  configs/  scripts/
```

---

## 4. Mental model cuối

```
BUSINESS → CONSUMERS → WORKLOADS → [OLTP·OLAP·STREAMING] → Model → Storage → Processing → Serving → Verification
```
và platform:
```
SOURCE → INGESTION → BRONZE → SILVER → GOLD → [DWH|Research|Serving|ML] → API/Customer
```
xuyên suốt: Contract · DQ · Integrity · Idempotency · Lineage · Observability · Security · Verification.

---

## 5. Nối với các skill DE khác (đã có)
- `de-standard`: Verify real-run, cấm DDL, dry-run SQL, spec WHAT-not-HOW → COMBINE.
- `lakehouse-design`: medallion, manifest registry, schema theo tầng.
- `data-modeling`: canonical schema, deep-typed nested, idempotent dedup.
- `elt-playbook`: 20 anti-patterns / rules-of-thumb → đọc kèm khi bắt đầu build.
- `new-elt-project`: scaffold nhanh project mới — chạy SAU các phase 0-24.

---

## 6. Workflow rút gọn (khi task nhỏ / agent tự chạy)

```
1. Business Goal → 2. Scope → 3. Consumers → 4. Use Cases → 5. Workload Analysis
6. Source Analysis → 7. System of Record → 8. Architecture → 9. Domain Modeling
10. Data Modeling → 11. Data Contracts → 12. Integrity → 13. Pipeline Design
14. ETL/ELT/Streaming → 15. Bronze → 16. Silver → 17. Gold → 18. DWH (nếu cần)
19. BI serving → 20. App serving → 21. Data Quality → 22. Reconciliation
23. Lineage → 24. Security → 25. Observability → 26. Testing → 27. Design Review
28. Implementation Plan → 29. Code → 30. Verification → 31. Evidence → 32. E2E
33. Deployment → 34. Operations → 35. DONE
```

> Agent không nhất thiết đi qua mọi bước ở mức độ như nhau, nhưng **không được bỏ
> qua bước tư duy mà workload/risk của project yêu cầu**.
- Streaming: event identity, ordering, checkpoint, idempotency, state correctness, replay.