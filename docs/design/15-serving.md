# 15 — Serving Model (Phase 17/30)

## 1. Workloads requiring serving

| Consumer | Yêu cầu | Workload |
|---|---|---|
| Dashboard Web UI | alerts realtime + ảnh evidence + analytics | serving + BI |
| Chatbot RAG | số liệu vụ, ảnh, routing HOT/WARM/COLD | serving + analytical |
| Grafana | metrics vận hành | operational analytics |

## 2. Engine routing (đúng workload-driven)

```
Realtime alert (<2s)
    → Flink SQL Gateway → Fluss HOT (Trino catalog DISABLE Fluss)
    docs/agent-guides/agentic-rag.md:22 "If time < 1hr -> Fluss (HOT)"

1-10 min analytics
    → Trino → Paimon WARM
History (>7d)
    → Trino → Iceberg COLD

Metrics
    → Flink → Prometheus → Grafana
```

→ Trino catalog **Fluss disabled** (`README.md:391`) — Trino chỉ query Iceberg/WARM.
Chatbot/API HOT phải dùng **Flink SQL Gateway** (được dùng `_seed_dim_camera_via_gateway`
trong pipeline_manager) chứ không phải Trino. Đây là intentional split, ghi chép để audit.

## 3. Read model (consumer-oriented — không bắt buộc Star Schema)

API phục vụ 2 mẫu:

```
/api/incidents/hot        → Fluss hot_violence_alerts (Gateway)
/api/incidents/:uid       → HOT(1h) → WARM(tier) → COLD(archive) tùy thời gian
/api/stats/daily          → Gold daily_incident_stats (Trino Paimon)
/api/frame/:id            → MinIO (pre-signed frame_url)
```

## 4. SLA

| endpoint | source | freshness | latency |
|---|---|---|---|
| /api/incidents/hot | Fluss HOT | ≤1s | <100ms |
| /api/incidents/history | Paimon WARM | ≤1min | <2s |
| /api/incidents/:uid (cũ) | Iceberg COLD | ≤1h | <5s |
| /api/stats/daily | Gold | ≤5min | <2s |

Chi tiết SQL routing: `docs/agent-guides/trino-query-federation.md`,
`docs/agent-guides/trino-quick-reference.md`,
`docs/agent-guides/agentic-rag.md`.
