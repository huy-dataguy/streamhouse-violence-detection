# Refactor v4 — đúng grain và tách application serving

Ngày 2026-09-05. Thay thế các khẳng định SLA/identity/serving mâu thuẫn trong
`docs/design/` và V2/V3; các tài liệu cũ giữ làm lịch sử. Đây là thiết kế mục tiêu,
không phải tuyên bố đã triển khai production. Theo dõi bằng verification report.

## Business, consumer, workload

Mục tiêu: người trực nhận biết cảnh báo bạo lực, đúng camera/vị trí/thời gian,
xem bằng chứng; admin vận hành pipeline và quản lý quyền. Không sửa model/training
để đạt một chỉ số độ chính xác mới. Không suy từ person bbox ra người gây bạo lực,
không suy từ nhãn Fight ra STABBING/SHOOTING hoặc GPS của người trong ảnh.

Giả định sizing chờ xác nhận: 1.000 camera, 10.000 người dùng đồng thời; dùng
15 camera làm pilot. Alert rate 2 Hz khi violent, heartbeat 0,2 Hz, tỷ lệ violent
10% → 380 event/s (burst 2.000/s). Event JSON 2 KiB → ~67,2 GB/ngày chưa nén;
Kafka 72 giờ × replication 3 → ~605 GB, cộng ≥30% headroom → ~787 GB.
Nếu nhét JPEG base64 40 KiB/event, tải tăng 20 lần; media phải ở object store.
Công thức: E=C*(p*alert_hz+(1-p)*heartbeat_hz); bytes/day=E*bytes*86400.
Đây là dự toán, phải đo payload thực, compression, retention và burst.

10.000 browser polling camera 5 giây → 2.000 HTTP req/s; khi tất cả mở thêm danh sách detection, tổng ~4.000 req/s. 6 camera/browser polling AI mỗi
3 giây → 20.000 req/s vào inference: bỏ đường này. Một projector consumer group
cập nhật Redis theo event, API replica đọc shared read model. API response bounded,
phân quyền theo camera trước khi đọc; dashboard chỉ một poll, không query SQL/AI.
Video 2 Mbps × 10.000 viewers = 20 Gbps: cần media relay/CDN, không đặt việc encode
vào từng HTTP request hay xem Redis là giải pháp cho bandwidth video.
GPU: C*f_sample*t_step/u_target, với số liệu đo riêng cả decode/bbox/inference.
17ms/step, 2Hz, u=0,7 cho ví dụ ~20 camera/GPU chỉ là trần compute lý thuyết.

## Source, truth và các tầng

- AI server: RTSP ingest + inference + bbox có frame/time identity, producer.
  Không chạy inference/simulator trên máy dev. Confidence là model confidence,
  không phải xác suất đã hiệu chỉnh và không được boost score ở transform.
- Kafka raw: event nguồn append-only, event_id bất biến qua retry, key=camera_id.
  Retention Kafka là replay ngắn hạn; chưa có immutable raw archive lâu dài.
- Canonical: validator kiểm tra kiểu/identity/range, chuẩn hóa UTC, giữ raw topic.
  `event_id` là event, producer `incident_uid` chỉ hint. Camera registry là truth
  cho vị trí địa lý; bbox là vị trí pixel trên frame, không thay thế địa lý.
- Fluss/Paimon/Iceberg: HOT/WARM/COLD là placement, không đồng nghĩa Bronze/Silver/Gold.
  `violence_incidents` hiện là canonical EVENT dù tên có chữ incidents.
- Incident transform: gom violent events theo camera + event-time gap; chọn peak
  deterministic. ID server phải phân biệt camera và từng session, không dùng UID
  producer làm PK. Late data nối session cần correction/retraction và lineage;
  batch lookback không phải giải pháp session streaming hoàn chỉnh.
- Gold: một fact/vụ; daily grain=(business_date,location), camera grain=(date,camera).
  So sánh SUM(total_incidents) theo ngày, không ghi đè từng location trong dict.
- Serving: Redis là read projection có thể rebuild từ Kafka, không là truth duy nhất.
  Camera latest / bounded detection alerts phục vụ user; không gọi detection là vụ.
  Incident history/BI từ fact qua dịch vụ analytic riêng, không query/event mỗi viewer.
  Auth và camera scope do backend kiểm; frontend chỉ phản ánh quyền.

## Contracts, integrity, pipeline

Raw→canonical: JSON object, event_id/camera_id nonempty, bool thực, số finite [0,1],
people_count integer >=0, timestamp ISO chuẩn hóa UTC; invalid→quarantine giữ raw.
Các field mở rộng nullable backward compatible; camera ID tối đa 80 ký tự safe.
Không bỏ timezone bằng SUBSTR trước normalization. Metadata/bbox/evidence cần giữ
nguyên source; không gắn bbox khác frame mà không có temporal match tolerance.

Canonical→serving: 1 row/event_id, 1 latest/camera; duplicate không tăng list/count;
out-of-order event không làm camera latest lùi. TTL/freshness độc lập: stale hiển thị
unknown/offline, tuyệt đối không đổi thành normal. Redis failure→503 + consumer
không commit. Kafka commit chính xác partition/offset sau Redis ack; rebuild bằng
consumer group mới, cache namespace mới rồi cutover. Không flush shared Redis.

Evidence: commit chỉ sau S3 + Kafka delivery ack hoặc DLQ delivery ack. Consumer
không vượt failed record rồi commit offset sau nó. Không dùng commit toàn bộ poll.
Tier: count(WARM)>0 không chứng minh đã copy hết HOT. Disable destructive cleanup
cho đến khi có immutable batch manifest + anti-join ID/content + checkpoint completion.
Archive NOT EXISTS chỉ chống retry tuần tự, không xử lý concurrent writer/late correction.
Cần single owner, snapshot reconciliation và migration trước khi bật retention deletion.

## Serving, security và operations

OIDC access token issuer/audience/signature/expiry; claims role=user|admin,
camera_ids=[...], '*' chỉ khi issuer cấp rõ. Không tin role từ localStorage/header.
User: camera được cấp, trạng thái mới nhất, detection cảnh báo; admin: health/metrics,
analytics/pipeline controls qua private services. Media phải có ACL cùng camera.
Legacy chatbot/admin/Trino/Flink/Grafana không được public bypass gateway.
Redis không exposed host port trong deployment; bounded memory, noeviction, AOF,
consumer backpressure khi full. Cache loss cần replay không tự coi dữ liệu trống là safe.

## Decisions

1. Giữ engine hiện hữu, sửa correctness trước; không thêm Kafka/Redis tùy hứng.
2. Redis tách tải web khỏi AI/SQL, stateless API replica; bounded query/pagination.
3. Không xóa HOT dựa trên count tổng. Copy overlap chấp nhận tạm thời, có báo cáo.
4. Đổi session ID cần rebuild vào dataset/version mới; không upsert xen ID v3/v4.
5. Vị trí lịch sử cần camera-version/SCD event-time; current registry join hiện tại
   không đủ để tái lập vị trí quá khứ. Không tự tuyên bố đã hỗ trợ SCD2 đúng.

## Implementation dependencies và verification

T1 contract + delivery → T2 transform identity/retention safety → T3 Redis projection
→ T4 authenticated API + camera scope → T5 user/admin UI → T6 deployment & real E2E.
Static/unit/contract/security → Redis integration → API HTTP smoke → frontend build
→ real AI/Kafka/Flink/storage/serving on AI+GCP → load/failure/replay benchmark.
Không đạt E2E khi chỉ pytest xanh. Không chạy DDL/data migration hiện hữu trong task
này; tạo artifacts reviewable trước, rollout schema qua migrate và human gate.

## Open issues / rollout gates

- Cần xác nhận inference deployment source thực tế và target camera/users.
- vastVidStream không có .git; không tự biến research tree thành repo mới.
- Hai checkout web khác HEAD: giữ thay đổi riêng, đồng bộ refactor bằng commit.
- Cần OIDC provider + camera grants; không có default admin/password/demo bypass.
- Session late merge/retraction, immutable raw archive, bbox frame alignment, SCD2,
  durable Flink restore, manifest-driven tiering là gates của rollout đầy đủ.

## Primary references

- Kafka idempotence/acks: https://kafka.apache.org/26/configuration/producer-configs/
- Flink 1.18 time: https://nightlies.apache.org/flink/flink-docs-release-1.18/docs/dev/table/concepts/time_attributes/
- Redis client bounds: https://redis.io/docs/latest/develop/reference/clients/


## Luồng đã tách trong code refactor

```mermaid
flowchart LR
    RTSP --> AI[Inference / sample identity]
    AI --> K[Kafka raw]
    K --> V[Contract + UTC normalization]
    V --> C[Validated events]
    C --> R[Redis projection]
    R --> API[Auth + camera ACL API]
    API --> U[Operator: camera / detection / evidence]
    C --> H[Fluss HOT events]
    H --> T[Copy to WARM; cleanup gated]
    T --> W[Paimon canonical events]
    W --> F[Session facts; v4 migration gated]
    F --> G[Gold aggregates]
    G --> A[Private analytic API]
    A --> ADM[Admin]
```

Serving realtime dùng canonical event projection vì nhu cầu phản ứng ngay; thống kê
vụ dùng fact/gold và phải có coverage đầy đủ. Redis không được dùng để thay thế
lịch sử canonical hoặc suy tổng số vụ từ danh sách event có giới hạn.
