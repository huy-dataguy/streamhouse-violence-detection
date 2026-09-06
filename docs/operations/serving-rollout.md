# Serving v1 / refactor v4 — triển khai và rollback

## Phạm vi và trạng thái

Code đã chuẩn bị trên branch `refactor/scalable-serving-transform`. Không tự deploy
lên AI/GCP, không chạy migration hoặc xóa dữ liệu thật. Serving mới chạy độc lập
với việc migrate fact, nên có thể nghiệm thu đường event read trước.

## Cấu hình identity và web

1. Cấp public OIDC client cho web: authorization code + PKCE S256, redirect URI
   `https://<web>/auth/callback`, access token RS256 audience `monitoring-api`.
2. Issuer cấp claims `sub`, `role=user|admin`, `camera_ids=["cam_01", ...]`.
   Admin toàn hệ thống cần cả `role=admin` và `camera_ids=["*"]`. Không cho người
   dùng tự sửa claims. Chọn token lifetime ngắn (5–10 phút); thay grant có hiệu lực
   khi token mới được cấp. Chưa có cơ chế revoke ngay một access token đã phát.
3. Sao chép `deploy/.env.serving.example` thành `.env.serving`, điền OIDC issuer,
   JWKS, audience, media relay và S3 public signing endpoint. Tạo secret ngẫu nhiên
   cho SERVICE_AUTH_TOKEN; đặt cùng giá trị trên chatbot/admin/serving.
   Compose cloud đọc token từ `.env.cloud`; Compose GCP/local lấy từ environment
   hoặc `.env` của Compose. Tên TRINO_USER không tự cấp quyền: cấu hình access
   control của Trino để tài khoản analytic chỉ có SELECT trên schema được phép.
4. Điền `frontend/.env.example` và build web; không đưa secret vào VITE_*.
   Production ingress cùng origin: `/api/*`, `/media/*` → serving:5010;
   `/auth/callback` và routes còn lại → SPA index.html. TLS termination bắt buộc
   cho production; PUBLIC_ORIGIN phải khớp origin trình duyệt.
5. Không publish legacy Express, chatbot/admin, SQL Gateway, Flink, Trino/Grafana
   trực tiếp ra Internet. Bản Python/Express đã yêu cầu service token; Flink/Trino
   cần private networking/firewall riêng. Admin proxy chỉ forward path allowlist.
   Admin role toàn cục được đọc SQL toàn hệ thống; operator không có chatbot SQL.

## Redis / Kafka / media

- `docker compose -f deploy/docker-compose.serving.yml config --no-env-resolution --quiet`
  kiểm tra cấu hình không khởi động service. Deploy sau khi cấu hình và review:
  `docker compose -f deploy/docker-compose.serving.yml up -d --build` (trên platform).
- Redis volume + AOF everysec, maxmemory/noeviction. Đây vẫn là cache rebuildable:
  Redis crash có thể mất phần đã ACK trong 1 giây; Kafka offsets đã commit không tự
  rewind khi Redis mất dữ liệu. Rebuild dùng namespace/group mới, replay raw valid
  topic, so sánh coverage, đổi SERVING_NAMESPACE của API rồi mới retire bản cũ.
  Không dùng FLUSHDB. Chưa triển khai Redis HA/Sentinel tự động trong compose pilot.
- Projector dùng một consumer group, commit từng partition/offset sau Redis ack.
  Redis lỗi/full → process fail + restart, không nuốt lỗi rồi tiến offset.
  Topic retention phải đủ cửa sổ rebuild. Memory mỗi camera ≈ max_events × JSON bytes
  × overhead Redis, nhân số camera; 512 MiB là cấu hình pilot, không phải sizing 1.000 cam.
- Kafka NEW topics: `KAFKA_TOPIC_PARTITIONS`, `KAFKA_TOPIC_REPLICATION_FACTOR`,
  `KAFKA_TOPIC_MIN_ISR`, retention và readiness timeout. RF=1/minISR=1 là pilot;
  cluster thật ≥3 brokers mới đặt RF=3/minISR=2. Script không tự repartition topic cũ.
- HTTP API 120 requests/phút/subject (API_REQUESTS_PER_MINUTE); media không tính vào
  quota polling. Ingress cần connection limits/rate limits riêng cho HLS và login.
- Media relay không được là tác vụ inference theo viewer. Gateway HLS là đường ACL
  pilot; 10.000 viewers cần edge/CDN với signed URLs/cookies, benchmark bandwidth.
- S3: bucket evidence-frames private; S3 signer có quyền GetObject theo bucket/prefix.
  URL ký sống 60 giây; backend chỉ ký object camera người dùng được cấp.

## Inference checkout và chế độ producer

`../buildAPI/serverBuildAPI` là bản có Git và có các thay đổi streaming mới nhất
trong working copy đã thấy. `../vastVidStream` không có Git, chưa xác nhận đó có
phải code đang chạy trên Vast. Không tự copy đè model/research hoặc chạy GPU local.

- `status_io.py`: ghi file atomically, timestamp là lúc nhận frame từ decoder;
  missing/stale/warming-up → unknown. Không gọi đó là hardware capture timestamp.
- `EVENT_PUBLISHER_ENABLED=true` bật producer trực tiếp từ visualizer đã sửa;
  `KAFKA_BROKER`, `EVENT_OUTBOX_DIR`, `MODEL_VERSION` phải được cấu hình.
  Mount outbox trên persistent local disk; một process/camera có file lock.
  Outbox đầy thì fail acquisition thay vì mất event; các file pending được replay.
- Chế độ trực tiếp hiện phát detection metadata, không có bbox/evidence đồng bộ.
  Không bật song song producer polling `rtsp_inference_mock.py` cho cùng camera.
  Đường polling cũ vẫn được giữ để tương thích evidence demo, có stale checking.
  Muốn cutover đầy đủ phải nối evidence/bbox chung frame identity vào event producer
  và nghiệm thu trên AI server. Đây là rollout gate, không phải đã xong.

## Migration fact / transform

- Session PK mới có prefix `sess-v4-` + camera + first event time + event hash.
  Không còn dùng producer UID làm PK. Job phát hiện fact v3 sẽ fail trước khi ghi.
- Business date/time dimension = Asia/Ho_Chi_Minh (BUSINESS_TIMEZONE có thể đổi),
  timestamp vẫn UTC và giữ millisecond. Rebuild facts/gold cần áp dụng cùng timezone.
- Trước migrate: snapshot/tag Paimon và Iceberg hiện hữu, thống kê identity/event
  membership/date/location, xác định cửa sổ nguồn còn đầy đủ. Chuẩn bị dataset v4
  riêng, replay toàn bộ phạm vi cần rebuild, đối soát source membership + fact + gold.
  Chỉ chuyển read model sau nghiệm thu; rollback về snapshot/catalog v3.
- Không chỉ chạy lại lookback=48h lên fact v3 hoặc append fact v4 vào archive v3.
  Late arrival nối hai session, session xuyên lookback, xóa bridge person cũ sau đổi
  peak và current-camera join thay vị trí lịch sử còn cần pipeline v4 hoàn chỉnh.
- Cleanup HOT đã tắt vì count(WARM)>0 không chứng minh đủ batch. Chưa có transfer
  manifest/anti-join/checkpoint proof nên không được tự bật lại xóa HOT.
- Query adapter không xóa WHERE/is_violent/ORDER BY/LIMIT, không đổi aggregate thành
  raw COUNT, không trả partial khi thiếu EOS, không đổi HOT→COLD khi service lỗi.
  Chatbot cross-tier total chưa có coverage manifest trả lỗi rõ thay vì cộng trùng.

## Verify và giới hạn bằng chứng

- `python -m pytest scripts/transform/tests scripts/chatbot/tests -q`
- `TEST_REDIS_URL=redis://127.0.0.1:16379/0 python -m pytest scripts/serving/tests -q`
  (Redis test riêng; không trỏ production, chỉ namespace test được tạo/xóa).
- `python -m pytest ../buildAPI/serverBuildAPI/tests -q`
- `npm run build --prefix ../Violence-Urban-Safety-UI/frontend`
- Full gate trên AI/GCP: RTSP thật → sample identity → Kafka ACK → valid/quarantine
  → Fluss/Paimon → incident facts/gold → Redis/API → authorized evidence/HLS;
  test restart, replay, late event, timezone/day boundary, network fail, load.
  Kiểm thử Python/Redis/HTTP cục bộ không thay thế gate này.
