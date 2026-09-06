# Refactor v4 — kết quả và phần chưa nghiệm thu

Ngày cập nhật: 2026-09-06 (Asia/Ho_Chi_Minh).

**Trạng thái: đã triển khai và kiểm chứng cục bộ phần refactor dưới đây; chưa
hoàn tất refactor toàn tuyến hoặc nghiệm thu production.** Không deploy AI/GCP,
không chạy migration, không xóa dữ liệu thật. Các số camera/người dùng trong
[thiết kế](../architecture/refactor-v4.md) là giả định sizing, chưa là kết quả load test.

## Phạm vi kiểm tra

Đã đọc các phân tích thiết kế cũ và rà các đường runtime ingest, contract,
transform, query, serving, web và deployment trong platform, `../buildAPI`,
hai checkout `Violence-Urban-Safety-UI`, các thư mục API trong `../vastVidStream`.
[Inventory nguồn](runtime-inventory.json) ghi đường dẫn, hash, số dòng và parse
Python. Inventory không chứng minh đã review ngữ nghĩa từng dòng. Không coi
archives, training notebooks, model binaries và dependencies là runtime đã audit.
`vastVidStream` không có Git; chưa sửa tree nghiên cứu này.

## Thay đổi đã làm

| Tầng | Lỗi trước đó | Thay đổi có trong code |
|---|---|---|
| Inference handoff | Status thiếu có thể bị hiểu là normal; publish không bền | Atomic status, stale/unknown; outbox đĩa theo camera, giữ event identity khi retry, Kafka ACK trước xóa pending |
| Contract | Chấp nhận sai kiểu, nonobject JSON, timestamp không thống nhất | Validate identity/type/range/finite; UTC millisecond; tách detection event khỏi incident |
| Incident transform | Reuse producer UID gây collision/overwrite; replay đếm lại | PK session theo camera/time/first-event hash, dedup, guard không ghi lẫn v3/v4; giữ precision và business timezone |
| Delivery/evidence | Offset có thể vượt record lỗi, send chưa ACK | Commit đúng partition offset+1 sau ACK; lỗi không bị vượt qua; backlog frame đọc từ earliest |
| Tiering/reconcile | WARM có một dòng đã coi đủ để xóa HOT; daily bị ghi đè theo location | Tắt cleanup thiếu transfer proof; SUM theo stat_date; nguồn thiếu là SKIP, lỗi không thành thành công |
| SQL/chatbot | Xóa predicate/DISTINCT/order/limit; partial success; cộng trùng tiers | Giữ ngữ nghĩa SQL, read-only policy, lấy đủ pages đến EOS, chỉ cancel operation sở hữu; coverage chưa rõ thì báo lỗi |
| Application serving | Mỗi viewer gọi trực tiếp AI/SQL | Kafka projector → Redis bounded projection → API; replay idempotent, late event không lùi latest, Redis lỗi không commit |
| Phân quyền | Public legacy controls và chưa có camera ACL | OIDC JWT/JWKS, server camera grants, CSRF, rate limit dùng Redis; service token cho legacy backend; media/evidence qua ACL |
| Web | User thấy nhiều chức năng vận hành | Trang giám sát camera/cảnh báo; admin routes riêng, lazy load; polling có giới hạn và dừng khi tab ẩn |

Producer trực tiếp trong `buildAPI/serverBuildAPI` đang **opt-in, metadata-only**.
Chưa cung cấp bbox/evidence chung frame identity. Không chạy song song hai producer
cho cùng camera. Việc disable query fallback/cleanup có thể làm đường cũ báo lỗi
hoặc tăng HOT storage; đây là hành vi có chủ đích để không trả sai hoặc xóa thiếu.

## Bằng chứng

- [Kết quả test/build và exit code](refactor-v4-local-results.json): **102 test
  Python pass**, compile pass, shell syntax pass, serving Compose config pass;
  build cả hai checkout web và lint phần giao diện mới pass. Không phải toàn bộ
  legacy frontend đã lint sạch. Hai warning Python thuộc test-client dependencies;
  Vite còn cảnh báo browser data cũ và HLS lazy chunk khoảng 528 kB.
- [HTTP smoke](refactor-v4-http-results.json): **21 kiểm tra pass** trên HTTP server
  thật ở loopback với Redis test riêng và OIDC fixture RSA/JWKS/PKCE. Kiểm tra user,
  admin, cookie session, camera ACL, CSRF và logout. Fixture không phải IdP production.
  Script tái chạy: `scripts/verification/verify_serving_http.py`.
- Compose local cũ cũng đã validate sau khi sửa service token và healthcheck;
  biến credentials chưa cấu hình gây warning, không có service nào được deploy.
- Browser automation không khả dụng trong phiên này; **chưa có visual/browser QA**.
- HTTP read-only đến GCP endpoints cũ `:8081/overview`, `:5002/health` timeout.
  Không suy ra trạng thái cluster hiện tại từ tài liệu cũ.
- Chưa chạy RTSP/GPU/Kafka/Flink/Trino/S3 thật; Kafka delivery unit tests dùng fake
  producer. Không có bằng chứng throughput, recovery hay accuracy model production.

## Các việc còn bắt buộc để đạt mục tiêu toàn tuyến

| Ưu tiên | Việc còn thiếu | Điều kiện nghiệm thu |
|---|---|---|
| P0 | Xác định source và deployment AI/GCP hiện tại | Đối chiếu commit/config đang chạy, endpoint truy cập được; một owner producer/camera |
| P0 | Session state và late correction hoàn chỉnh | Event muộn nối hai session phải retract fact/gold/bridge cũ; replay và session xuyên lookback không đổi tổng |
| P0 | Bbox/evidence đồng bộ frame; vị trí lịch sử | Frame identity xuyên producer/S3; camera version có hiệu lực theo event time, không lấy current location cho quá khứ |
| P0 | Migration fact/gold v4 và immutable raw retention | Dataset/version riêng, đủ nguồn replay, lineage membership và đối soát; rollback có snapshot |
| P0 | Copy/archive có transfer manifest | Anti-join ID/content và checkpoint proof trước retention cleanup; xử lý concurrent writer/late correction |
| P0 | Identity/network production | IdP và grants thật; TLS; legacy/Flink/Trino/Grafana private; quyền DB read-only thực thi ở DB |
| P1 | Real E2E và failure/replay tests | RTSP → Kafka ACK → valid/quarantine → storage/fact/gold → Redis/API → evidence/HLS; restart và network failure có bằng chứng |
| P1 | Sizing theo workload thực | Đo camera/GPU, event burst, Redis memory, Kafka ISR/disk, API p95/p99 và video bandwidth; thiết kế CDN/HA theo số đo |
| P1 | Nghiệm thu trình duyệt | Login/logout, user/admin, mobile, HLS/evidence, expired token, offline/stale và màn hình lỗi |

[Runbook triển khai/rollback](../operations/serving-rollout.md) mô tả cấu hình
và các gate. Không dùng test xanh cục bộ để bỏ qua các việc P0 này.

## Git và bảo toàn công việc trước đó

Cả bốn working copy Git dùng branch `refactor/scalable-serving-transform`.
Đã checkpoint thay đổi có sẵn trước khi checkout branch: `buildAPI` **91ce08b**,
web ngoài platform **f30772b**. Platform ban đầu sạch tại **5a172bb**, submodule
web ban đầu sạch tại **d4250f3**, nên không tạo empty checkpoint.
Web refactor ở checkout ngoài là **2c08ef0**, ở submodule là **ceaeed2**; khác biệt
HEAD trước đó được giữ, không reset hoặc ghi đè lịch sử. Commit platform chứa
report này và gitlink mới; commit inference riêng trong `../buildAPI` là **bd5fe5e**.
