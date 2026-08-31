# 06 — System Architecture (Phase 8)

## 1. Workload → architecture mapping

Project workload (từ `docs/framework/GAP_ANALYSIS.md` P4) không chọn technology trước;
technology là kết quả của workload quyết định.

| Use case | Workload | Architecture component | Tech |
|---|---|---|---|
| "Camera nào bạo lực ngay?" | streaming, <100ms, high-volume | Hot alerting | RTSP → Kafka → Flink → Fluss |
| "Lịch sử nhiều ngày" | batch, scan lớn | Warm analytics | Paimon |
| "Lưu trữ lâu dài" | batch daily archive | Cold archive | Iceberg |
| Chatbot "hôm nay X vụ?" | serving + analytical | Trino federation | Trino (COLD) + Gateway (HOT) |
| Dashboard | serving + BI | API Node + SQL | Trino |
| Metrics | operational analytics | time-series | Flink → Prometheus |

→ **Không dual-write** (REFACTOR_PLAN_V3): Kafka → Fluss HOT (write-once) →
periodic tier → Paimon WARM → daily archive → Iceberg COLD.

## 2. Layer topology

```
┌──────────┐   ┌──────────┐   ┌──────────┐
│   HOT    │   │  WARM    │   │  COLD    │
│  Fluss   │   │  Paimon  │   │ Iceberg  │
│<1-2h      │   │<7-30d     │   │<forever  │
└────┬─────┘   └────┬─────┘   └────┬─────┘
     │              │              │
     │ tier (30m)   │ archive(d)   │
     └──────┬───────┴───────┬──────┘
            │               │
   ┌────────┴────────┐  ┌───┴──────┐
   │   Trino         │  │ Flink    │
   │ (federation)    │  │ SQL      │
   │ Iceberg reader  │  │ Gateway  │ (HOT read)
   └────────┬────────┘  └──────────┘
            │
     ┌──────┴──────┐
     │ Backend UI   │  /api/incidents/hot (HOT<2s)
     │ + Chatbot     │  /api/stats (gold)
     └──────────────┘
```

Chi tiết: `docs/agent-guides/architecture.md`, `docs/agent-guides/storage-layers.md`,
`docs/REFACTOR_PLAN_V2.md` §1.1.

## 3. Key decisions (link tới ADR)

| Quyết định | ADR |
|---|---|
| Streamhouse replace dual-write | `docs/framework/adr/README.md#adr-001` |
| Sessionization server-side | `#adr-002` |
| Reconciliation periodic | `#adr-003` |
| Contract rule tách test | `#adr-004` |
