# 01 — Business Requirement (Phase 1)

## Business Goal
Giám sát an ninh đô thị: phát hiện bạo lực realtime từ camera RTSP qua mô hình VioMoViNet,
cảnh báo sớm + dựng lại vụ việc (evidence frames) + thống kê theo ngày/camera/khu vực.
Giá trị: nâng cao an ninh công cộng (khóa luận tốt nghiệp).

## Scope
- **In scope:** RTSP ingest, inference, event stream, HOT/WARM/COLD, chatbot RAG, dashboard,
  evidence storage (MinIO), metrics (Prometheus/Grafana).
- **Out of scope:** live trading/order/payment, train lại model sâu (dùng model có sẵn).

Chi tiết: `docs/REFACTOR_PLAN_V2.md` §1, `docs/THESIS_CHAPTER_ARCHITECTURE.md`.
