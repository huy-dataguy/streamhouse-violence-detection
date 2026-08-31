# 04 — Workload Analysis (Phase 4)

Workload quyết định architecture (không phải ngược lại).

## Use case → workload → tech

| Use case | read/write | latency | throughput | access pattern | Workload |
|---|---|---|---|---|---|
| "Camera nào bạo lực ngay?" | stream/append | <1s | high | point/temporal | Streaming / Operational |
| "Hôm nay bao nhiêu vụ?" | batch read | <5min | low | agg by day | Batch-analytics |
| "Ảnh chứng đường X" | read | <10s | med | point lookup | Application serving |
| "Thống kê 7 ngày theo camera" | batch agg | <5min | low | scan + agg | OLAP |
| "Lịch sử nhiều ngày" | batch scan | <5s | high | scan | OLAP |
| Chatbot "số liệu vụ" | serving+analytical | <2s | med | federated | Serving |
| Grafana | write metrics | real-time | high | time-series | Operational analytics |

## Classification
- **OLTP**: không có (transactional workload không yêu cầu).
- **OLAP (batch)**: WARM/COLD aggregation, daily stats.
- **Streaming**: HOT real-time events.
- **Serving**: Trino/Gateway API cho UI/chatbot.
- **Operational analytics**: metrics → Prometheus.

Chi tiết: `docs/framework/GAP_ANALYSIS.md` P4, `docs/agent-guides/architecture.md`.
