# Bàn giao refactor — đọc trước khi làm tiếp

Cập nhật: **2026-09-06**, theo yêu cầu người dùng tạm dừng để tiếp tục ở session khác.
Mục tiêu toàn tuyến vẫn còn mở; đây không phải bản nghiệm thu production.

## Mục tiêu và phạm vi đã thống nhất

Refactor dự án trong thư mục cha `KLTN`: RTSP → AI nhận diện bạo lực/bbox → Kafka
→ canonical/incident/gold → platform. Thiết kế phải đúng grain, thời gian, vị trí,
replay và ranh giới serving; web tách người dùng giám sát khỏi admin vận hành.
Người dùng đã cho phép sửa các repo và yêu cầu checkpoint trước khi tạo branch.
Đã thực hiện checkpoint; tiếp tục trên branch hiện tại, không reset công việc cũ.

## Git tại thời điểm bàn giao

Tất cả working copy dùng **`refactor/scalable-serving-transform`**.

| Working copy, tính từ platform root | Commit implementation | Ghi chú |
|---|---|---|
| `.` | `0eda4cc` | Contract, transform, query, Redis/API/auth, deployment, verification |
| `../buildAPI` | `bd5fe5e` | Atomic status và opt-in disk outbox của `serverBuildAPI` |
| `../Violence-Urban-Safety-UI` | `2c08ef0` | Web user/admin, OIDC, gateway |
| `./Violence-Urban-Safety-UI` | `ceaeed2` | Submodule; đồng bộ refactor nhưng giữ lịch sử riêng |

Commit docs bàn giao nằm sau `0eda4cc`; dùng `git log -1` để lấy HEAD mới nhất.
Checkpoint công việc có sẵn: buildAPI `91ce08b`, web ngoài `f30772b`.
Platform trước refactor sạch tại `5a172bb`, submodule sạch tại `d4250f3`.
Hai checkout web khác lịch sử: không copy đè toàn bộ hoặc reset về cùng HEAD.
`../vastVidStream` không có `.git`, chưa sửa; chưa biết có phải source đang chạy
trên máy AI không. Chưa push hoặc deploy những commit refactor này.

## Đọc theo thứ tự

1. [Thiết kế v4](docs/architecture/refactor-v4.md): business/workload, truth,
   semantic layers, storage tiers, contracts và quyết định.
2. [Báo cáo kiểm chứng](docs/verification/refactor-v4-report.md): thay đổi thực tế,
   bằng chứng và các P0 chưa xong.
3. [Runbook](docs/operations/serving-rollout.md): OIDC, Redis replay, media,
   inference modes, migration và rollback.
4. Code liên quan đến phần đang tiếp tục. Các tài liệu V2/V3 và devlog cũ là lịch
   sử; không dùng số liệu hay trạng thái VM trong đó làm bằng chứng hiện tại.

## Đã làm và giới hạn cần nhớ

- Event contract nghiêm kiểu/identity/range, UTC millisecond. Detection event
  không phải một vụ; `violence_incidents` cũ vẫn có grain event dù tên gây nhầm.
- Session ID v4 tránh collision/rekey do producer UID; replay không đếm lại.
  **Chưa giải quyết đầy đủ late merge/retraction hoặc session xuyên lookback**.
  Guard chặn ghi lẫn fact v3/v4; không chỉ chạy lại job 48 giờ để gọi là migration.
- HOT cleanup bị tắt do chưa có transfer proof. Không bật lại dựa trên count WARM.
  Copy/archive và fact/gold vẫn cần xử lý correction, lineage và coverage.
- SQL adapter giữ predicate/order/limit/DISTINCT, đọc đến EOS, không trả partial
  thành công hoặc đổi tier khi lỗi; chỉ cancel operation mình sở hữu.
  Chatbot cross-tier tổng chưa có coverage thì trả lỗi, không cộng trùng HOT/WARM.
- Kafka ACK trước commit đúng partition/offset; Redis projector bounded,
  idempotent, không lùi latest khi event muộn. Redis là cache có thể rebuild,
  không là source of truth; AOF everysec không tự rewind Kafka khi mất cache.
- API OIDC/JWKS + camera ACL, service token cho legacy backend, user/admin web
  riêng. Cần IdP, grants, TLS và private networking thật trước rollout.
- Inference trực tiếp `EVENT_PUBLISHER_ENABLED=true` là **opt-in metadata-only**,
  chưa có evidence/bbox chung frame identity; không bật cùng polling producer
  cho một camera. Status thiếu/stale là unknown, không coi là normal.
- 1.000 camera/10.000 concurrent users là giả định thiết kế đang chờ xác nhận,
  chưa là benchmark hoặc cam kết khả năng chịu tải. Video cần sizing relay/CDN.

## Điểm bắt đầu cho session kế tiếp

1. Kiểm tra `git status`/branch/HEAD ở cả bốn checkout; đọc tài liệu trên trước
   khi sửa. Không cần làm lại các thay đổi đã commit.
2. Xác nhận source inference thực tế (`buildAPI/serverBuildAPI` hay bản trong
   `vastVidStream`), endpoint và cách truy cập AI/GCP hiện tại, target workload.
   Đã hỏi ở session này nhưng người dùng chưa cung cấp các thông tin đó.
   Endpoint GCP cũ ở `34.124.131.144` timeout khi đọc HTTP; trạng thái hiện tại chưa rõ.
3. Có thể làm độc lập trong lúc chờ môi trường: hoàn thiện thiết kế và code
   session state/correction + event membership, camera location theo event time,
   immutable raw retention và transfer manifest. Chuẩn bị migration artifacts
   và regression cases, không tuyên bố đã chạy migration từ unit tests.
4. Khi xác định được AI source: nối sample/frame identity xuyên metadata,
   bbox và evidence; kiểm tra một producer owner/camera, outbox/retry/restart.
5. Chuẩn bị dataset v4 riêng và kế hoạch rollback, đối soát canonical → fact →
   bridge → gold; nghiệm thu late event nối hai session, ngày UTC/VN, di chuyển
   camera, replay, source thiếu và concurrent writers trước chuyển read model.
6. Cấu hình IdP/grants/private services; nghiệm thu API, HLS/evidence và web
   trên trình duyệt. Chạy real E2E trên AI/GCP rồi load/failure/recovery benchmark.

Topology hiện tại: inference/RTSP/producer trên máy AI, platform trên GCP;
máy dev dành cho code/frontend và kiểm thử cô lập. Không tự khởi động inference,
RTSP simulator hoặc Kafka producer trên dev. Migration/DDL thực hiện theo quy
trình review và human gate của project skills; không chạy reset/drop từ runbook cũ.

## Bằng chứng kiểm chứng và môi trường tạm

- **102 Python tests pass**, compile, shell syntax, Compose validation pass.
  Build hai web checkout và lint phần UI mới pass; không có toàn bộ legacy lint.
  [Output và exit codes](docs/verification/refactor-v4-local-results.json).
- **21 HTTP assertions pass** với HTTP API + OIDC RSA/JWKS/PKCE fixture + Redis
  cô lập: user/admin, camera ACL, cookie, CSRF, logout.
  [Output](docs/verification/refactor-v4-http-results.json).
- [Inventory](docs/verification/runtime-inventory.json): 263 runtime/config files,
  37.995 dòng, không có Python parse error ở thời điểm tạo. Đây là inventory,
  không chứng minh review ngữ nghĩa từng dòng hoặc thực thi toàn bộ code.
- Chưa visual/browser QA (không có browser khả dụng), chưa real RTSP/Kafka/Flink/
  Trino/S3 E2E, chưa benchmark GPU/load, chưa deploy hoặc migrate dữ liệu thật.
- Đã dừng các tài nguyên test do session tạo: Redis container
  `kltn-refactor-redis` (16379), OIDC fixture (5011), serving fixture (5010), Vite
  dev server (5173). Không giả định chúng còn chạy ở session sau.
- `/tmp/kltn-refactor-venv` có thể còn nhưng không bền. Dependencies ghi tại
  `scripts/serving/requirements.lock`; frontend dùng `npm ci` theo lockfile.
  Harness `scripts/verification/verify_refactor.py` yêu cầu `TEST_REDIS_URL`
  trỏ Redis **test riêng** và dependencies frontend của cả hai checkout.
  HTTP smoke cần tự khởi động fixture/API với đúng cấu hình loopback; không
  đưa `scripts/serving/tests/oidc_fixture.py` vào production.

Gợi ý prompt mở phiên sau:

> Tiếp tục refactor KLTN theo NEXT_SESSION.md. Đọc trạng thái và commits hiện tại,
> làm tiếp các P0 còn mở, phân biệt bằng chứng local với real E2E và cập nhật
> tài liệu/commit sau mỗi phần đã kiểm chứng.
