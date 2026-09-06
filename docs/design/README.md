> Thiết kế này là baseline v3. Các quyết định đang refactor và giới hạn xác minh xem [v4](../architecture/refactor-v4.md).

# Design Artifacts (Phase 24 — Design Review Gate)

> Theo DE Master Playbook phase 24: project phải có bộ design artifact chuẩn
> trước khi implementation review. File này là **index** — tránh duplicate docs
> bằng cách gắn mỗi artifact tới nguồn thông tin chi tiết đã tồn tại trong project.

## 0. DoD checklist (Phase 29)

| Yêu cầu | Artifact | Status |
|---|---|---|
| Business goal + scope | `01-business.md` | ✅ |
| Consumers phân biệt workload | `03-consumers-workloads.md` | ✅ |
| Workload analysis → tech choice | `04-workload-analysis.md` | ✅ |
| Source analysis + SoR | `05-source-sor.md` | ✅ |
| Architecture decision | `06-architecture.md` | ✅ |
| Domain model | `07-domain-model.md` | ✅ |
| Data model (OLTP/DWH/Lakehouse/Serving) | `08-data-model.md` | ✅ |
| Data contracts (mọi boundary) | `09-contracts.md` → `docs/data/contracts.md` | ✅ |
| Integrity strategy | `10-integrity.md` | ✅ |
| Pipeline design (stages, idempotency, incremental) | `11-pipeline.md` | ✅ |
| Transformation design | `12-transformations.md` | ✅ |
| Lakehouse layers | `13-lakehouse.md` → `docs/agent-guides/storage-layers.md` | ✅ |
| Gold / DWH | `14-gold-dwh.md` | ✅ |
| Serving model (Trino + Gateway) | `15-serving.md` | ✅ |
| BI / Grafana | `16-bi-grafana.md` → `docs/agent-guides/dashboard-monitoring.md` | ✅ |
| Data Quality | `17-dq.md` | ✅ |
| Reconciliation | `18-reconciliation.md` → `docs/data/lineage.md` + `scripts/transform/reconcile.py` | ✅ |
| Lineage | `19-lineage.md` → `docs/data/lineage.md` | ✅ |
| Security | `20-security.md` | ✅ |
| Observability | `21-observability.md` → `docs/ops/prometheus-alerts.yml` | ✅ |
| Testing strategy | `22-testing.md` | ✅ |
| ADRs | `adr/` → `docs/framework/adr/README.md` | ✅ |

## 1. Artifact index (link ngắn tới nguồn chi tiết)

### Architecture
- **`06-architecture.md`** — system overview + layer topology (tóm tắt); chi tiết xem
  `docs/agent-guides/architecture.md`, `docs/agent-guides/storage-layers.md`,
  `docs/REFACTOR_PLAN_V2.md`, `docs/THEROJECT/README.md`.

### Data model
- **`08-data-model.md`** — domain entities + data model theo layer (OLTP/Lakehouse/DWH/Serving).
  Schema thực: `scripts/transform/init_star_schema_v2.py` (DDL Fluss/Paimon/Iceberg).

### Pipeline
- **`11-pipeline.md`** — các stage, trigger (pipeline_manager), idempotency, incremental.
  Chi tiết: `scripts/transform/pipeline_manager.py`, `docs/TASK_PHASES_V2.md`.

### Transformations
- **`12-transformations.md`** — mapping source→silver→gold, sessionization, entity resolution.
  Code: `scripts/transform/sessionize.py`, `build_incident_facts.py`, `fact_sql.py`.

### Contracts
- **`09-contracts.md`** — re-export `docs/data/contracts.md` (boundary rules).

### Serving
- **`15-serving.md`** — Trino federation (Iceberg COLD) + Flink SQL Gateway (Fluss HOT).
  Chi tiết: `docs/agent-guides/trino-query-federation.md`, `docs/agent-guides/agentic-rag.md`.

### DQ / Reconciliation / Lineage
- `09-contracts.md`, `18-reconciliation.md`, `19-lineage.md` (docs chuẩn),
  code: `scripts/transform/reconcile.py`, `run_reconciliation.py`, `contract_engine.py`.

### Operations
- `20-security.md`, `21-observability.md`, `docs/ops/prometheus-alerts.yml`.

## 2. Coherence review (Phase 24)

```
BUSINESS → Consumers → Workloads → Architecture → Model → Contract → Pipeline → Serving
```

- ✅ Workload-driven: stream (HOT) + batch (WARM/COLD archive) + serving (Trino/Gateway).
- ✅ Không over-engineer: không có DWH riêng (Gold = Paimon dimensional, Trino query).
- ✅ Identity: natural key (event_id/incident_id/incident_uid) + reconcile R2 (PK dedup).
- ✅ Idempotency: init STAR v2 CREATE IF NOT EXISTS; fact partial-update; reconcile idempotent (50 tests).

Xem chi tiết mỗi file `0N-*.md` bên dưới.
