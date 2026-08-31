# Architecture Decision Record (ADR) — Streamhouse Violence Detection

> Theo DE Master Playbook phase 24: mỗi architectural decision ghi lại dưới dạng ADR.

| Mục số | Quyết định | Trạng thái | Ngày |
|---|---|---|---|
| ADR-001 | Streamhouse 3-tầng (HOT/WARM/COLD) thay vì dual-write | ✅ accepted | 2025-07 |
| ADR-002 | Sessionization server-side (gaps-and-islands), không dựa client incident_uid | ✅ accepted | 2025-07 (v3) |
| ADR-003 | Reconciliation engine pure-Python, chạy periodic trong pipeline_manager | ✅ accepted | refactor-v3 |
| ADR-004 | Data contract engine tách rule thành contract_engine.py (test được) | ✅ accepted | refactor-v3 |
| ADR-005 | Serving layer = Trino federation (không cần DWH riêng) | ✅ proposed | |
| ADR-006 | Fact grain = 1 vụ (incident), event grain lưu ở violence_incidents để drill-down | ✅ accepted | v2 |

## ADR-003 — Reconciliation periodic job

**Status:** accepted
**Context:** Dự án chưa có cơ chế biết data mất vì đúng (filtered) hay vì bug;
Gap G1 trong `docs/framework/GAP_ANALYSIS.md`.
**Decision:** Tạo `reconcile.py` (pure Python, không pyflink) với 5 controls R1–R5,
chạy qua `run_reconciliation.py` (PyFlink batch) trong pipeline_manager loop mỗi
`RECONCILE_INTERVAL_MINS`.
**Consequences:** 
- Unit-test được (17 tests, 40 total pass).
- Các control thiếu input trả SKIP, không crash pipeline.
- Exit code 1 nếu FAIL → pipeline-manager alert.

## ADR-004 — Data contract engine tách rule

**Status:** accepted
**Context:** `data_contract_validator.py` (PyFlink) cần test rule logic.
**Decision:** Tách pure rule `contract_engine.py` (`validate_record`) — validator chỉ
nối Kafka source/sink vào engine.
**Consequences:** 14 tests contract_engine pass; warning vs critical violations rõ rệt.

## Cách thêm ADR mới

1. Tạo `docs/framework/adr/0NNN-short-title.md`.
2. Thêm hàng vào bảng trên.
3. Cập nhật GAP_ANALYSIS.md nếu ADR giải quyết 1 gap.
