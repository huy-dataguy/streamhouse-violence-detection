# REFACTOR PLAN V3 — Phân tích end-to-end + Sửa phương pháp/toán học

> Branch: `refactor/star-schema-v2`. Ngày lập: 2026-09-01.
> Căn cứ: đọc mã nguồn (scripts/transform, scripts/streaming, chatbot), đối chiếu
> REFACTOR_PLAN_V2.md, TASK_PHASES_V2.md và kết quả nghiệm thu E2E 08/07.
> Mục tiêu: đóng các lỗ hổng còn lại khiến pipeline "không mượt" và các điểm
> phương pháp/toán học chưa chuẩn — DÙ V2 đã đạt nghiệm thu E2E.

---

## 0. Tóm tắt đánh giá

| Hạng mục | V2 (08/07) | V3 (đợt này) |
|---|---|---|
| Số vụ thổi phồng | ✅ đã fix (fact grain = 1 vụ) | ✅ giữ, + sessionization server-side |
| Fake data | ⚠️ producer vẫn bơm fake JPEG khi semaphore bận | ✅ **xoá hoàn toàn** |
| Mất data khi restart | ⚠️ 3 job Kafka dùng `latest-offset`; init DROP bảng HOT | ✅ **earliest-offset + init idempotent** |
| Frame đầu vụ 160×90 | ⚠️ lag 1 vòng | ✅ **recapture 640×360 khi phát hiện violent** |
| Evidence trùng lặp | ⚠️ gửi lại frame cũ mỗi 0.5s | ✅ **chỉ publish khi có frame mới** |
| Sessionization | ⚠️ tin tuyệt đối uid client | ✅ **server-side gaps-and-islands** |
| Tiering | ⚠️ "sleep rồi cancel" mù | ✅ **verify số dòng thật trước khi cancel** |
| Validator | ⚠️ parse JSON 3 lần/record | ✅ **parse 1 lần qua (payload, is_valid)** |
| Archive COLD | ⚠️ `get_job_client()` None → crash tiềm ẩn | ✅ **`.wait()` đúng chuẩn** |

---

## 1. Vấn đề end-to-end đã xác minh (evidence trong code)

### 1.1 Restart pipeline-manager = mất toàn bộ dữ liệu HOT
- `pipeline_manager._run_star_schema_setup()` (scripts/transform/pipeline_manager.py:351)
  chạy **mỗi lần service boot** và gọi `init_star_schema_v2.py`.
- `init_star_schema_v2._create_fluss_tables` (init_star_schema_v2.py:76,100) DROP +
  CREATE lại 2 bảng Fluss (`hot_violence_alerts`, `hot_violence_incidents`).
- Hệ quả: crash/rebuild container pipeline-manager → mọi vụ trong ~1h chưa tier
  bị xoá sạch, chatbot HOT rỗng. Đây là nguyên nhân chính gây cảm giác "chạy
  không mượt" (số liệu thất thường).

### 1.2 Fake JPEG chui vào pipeline làm evidence/thống kê nhiễu
- `rtsp_inference_mock.capture_jpeg` (rtsp_inference_mock.py:117-119): semaphore bận
  → trả `(True, fake_jpeg_b64)`; các lỗi khác trả `(False, fake_jpeg_b64)` nhưng
  caller chỉ lọc theo `success` → nhánh fallback `_bbox → raw` (313-317) là dead
  code, ảnh fake vẫn đi vào Kafka/Paimon/Iceberg.

### 1.3 Frame đầu tiên của vụ luôn 160×90 (lag 1 vòng)
- `rtsp_inference_mock.run` (dòng 307): `frame_scale` quyết định bằng `self.is_violent`
  của vòng TRƯỚC → vòng đầu phát hiện violent chỉ có ảnh nhỏ.

### 1.4 Replay/duplicate frame
- Khi violent gửi mỗi 0.5s trong khi `CAPTURE_FPS=1` → event thứ 2 mỗi giây tái
  sử dụng frame cũ → 1 vụ 20s ≈ 40 event với ~20 frame trùng → tải Kafka x2 + by
  chứng lặp.

### 1.5 Kafka consumers dùng `latest`
- `sink_to_fluss_enriched.py:131` (`scan.startup.mode='latest-offset'`),
  `data_contract_validator.py` (`auto.offset.reset: latest`),
  `frame_extractor_sink.py:224` (`auto_offset_reset=latest`, auto-commit).
### 1.6 Sessionization phụ thuộc hoàn toàn client
- `build_incident_facts` (build_incident_facts.py:53-86) GROUP BY `incident_uid` do
  producer gắn. `event_type` = `MAX(event_type)` (string) → sai ngữ nghĩa.
- Hệ quả: producer chết/mất state giữa vụ → vụ tách đôi/mất; event_type vụ vô
  nghĩa; không xử lý được data cũ thiếu uid.

### 1.7 Tiering không xác định được "đã đủ chưa"
- `tier_fluss_to_paimon.phase1` (tier_fluss_to_paimon.py:168-182): submit streaming
  job rồi `time.sleep(120s)` rồi `cancel()` — nếu 120s không đủ (data nhiều) thì
  cancel → **mất dữ liệu chưa tier xong**.

### 1.8 `archive_to_iceberg` crash tiềm ẩn
- `archive_to_iceberg.py:162`: `result.get_job_client().get_job_status()` — batch
  mode trả `None` → AttributeError mỗi đêm (log false-fail).

### 1.9 Producer mock không idempotent
- `rtsp_inference_mock.py:414-416`: `acks=1, enable_idempotence=False` → mất/trùng
  event khi network chớp mắt.

### 1.10 Validator parse JSON nhiều lần
- `data_contract_validator`: map parse 1 lần + mỗi filter parse lại 1 lần nữa → 3
  lần parse/record (phí CPU + chậm).

---

## 2. Fix đã triển khai trong đợt này

### 2.1 Sessionization server-side (phương pháp đúng)
- Mới: `scripts/transform/sessionize.py` — engine thuần Python, gaps-and-islands
  theo (camera_id, event_time), `INCIDENT_GAP_SECONDS` (30s):
  - cùng uid + gap nhỏ → 1 vụ; uid thay đổi (kể cả gap nhỏ) → vụ mới;
  - uid = None (producer mất state) → nối tiếp vụ đang mở;
  - event_type/frame_url của vụ = giá trị tại event PEAK (risk_score cao nhất).
- `build_incident_facts.py` viết lại: collect events → `sessionize()` → INSERT fact
  VALUES (chunked). Bỏ GROUP BY client-uid, bỏ ROW_NUMBER window (tốn network
  buffers), bỏ `time.sleep(20)`, bỏ scan Paimon lần 2 (bridge dùng peak đã tính).
- Fixture: `tests/test_sessionization.py` (9 tests) ✅ PASS.

### 2.2 Contract validator — engine thuần + 1-pass parse
- Mới: `scripts/transform/contract_engine.py` (rule contract thuần);
  `validate_record()` trả `(payload, is_valid)`.
- `data_contract_validator.py`: map → `Types.ROW([STRING, BOOLEAN])`, parse JSON
  đúng 1 lần; filter dùng boolean; `auto.offset.reset=earliest`.
- Fixture: `tests/test_contract_engine.py` (11 tests) ✅ PASS.

### 2.3 Producer/sidecar
- `rtsp_inference_mock.py`: xoá fake JPEG (lỗi/bận → `(False, "")`, bỏ qua vòng);
  recapture 640×360 ngay khi phát hiện violent trên ảnh nhỏ; `_fresh_frame` chỉ
  publish khi có frame mới; KafkaProducer idempotent (`acks=all`).
- `frame_extractor_sink.py`: `earliest` + commit thủ công sau upload OK (at-least-once,
  key S3 idempotent).

### 2.4 Tiering — verify trước khi cancel
- `tier_fluss_to_paimon.phase1`: đợi checkpoint đầu → `_wait_paimon_aged_rows()`
  đếm thật số dòng aged (< cutoff) trong Paimon (batch, retry 4×15s); chỉ cancel
  khi có dữ liệu đã commit (hoặc WARN rõ nếu = 0).

### 2.5 Archive COLD
- `archive_to_iceberg.py`: bỏ `get_job_client()` → `.wait()`.

### 2.6 Gold semantics rõ ràng
- `aggregate_paimon.py`: chú thích rõ `avg_risk_score`/`avg_confidence` là mean trên
  incident (1 vụ = 1 điểm), không phải trên raw event.

### 2.7 Init idempotent — hết DROP lan man
- `init_star_schema_v2._create_fluss_tables`: DROP bảng HOT chỉ khi
  `FLUSH_HOT_LAYER=true` (human-gated); mặc định `CREATE TABLE IF NOT EXISTS`.
  → pipeline-manager restart không còn xoá data HOT.

---

## 3. Còn lại để deploy/verify (cần môi trường thật)

| # | Việc | Nơi |
|---|------|------|
| 1 | Redeploy pipeline-manager + validator + sink (`docker compose up -d --force-recreate`) | GCP |
| 2 | Chỉ set `FLUSH_HOT_LAYER=true` khi cần reset HOT (mặc định không set) | GCP |
| 3 | Chạy `build_incident_facts` 1-2 kỳ; đối chiếu `fact_violence_incident` với view sessionized cũ ở Iceberg — kỳ vọng số vụ xấp xỉ nhau | GCP |
| 4 | Verify: producer chết giữa vụ → vụ vẫn gom đúng (sessionize server-side) | GCP |
| 5 | Verify frame đầu vụ trong MinIO là 640×360 CÓ bbox | GCP/UI |
| 6 | Chạy `pytest scripts/transform/tests/` + `scripts/tests/test_pipeline_e2e.py` | GCP jobmanager |
| 7 | Đối chiếu số liệu Grafana + chatbot | GCP |

> An toàn DDL: không thực hiện DDL trực tiếp lên môi trường thật từ agent; schema
> deploy qua `init_star_schema_v2` (batch) hoặc `migrate_v2` + nghiệm thu từng bước.

---

## 4. Thống kê thay đổi

| File | Loại |
|------|------|
| scripts/transform/sessionize.py | MỚI — engine sessionization thuần |
| scripts/transform/contract_engine.py | MỚI — rules contract thuần |
| scripts/transform/fact_sql.py | MỚI — SQL emission của fact (test được) |
| scripts/transform/build_incident_facts.py | Viết lại (server-side sessionization) |
| scripts/transform/data_contract_validator.py | Viết lại (engine thuần, 1-pass parse, earliest) |
| scripts/transform/tier_fluss_to_paimon.py | Sửa (verify trước khi cancel) |
| scripts/transform/archive_to_iceberg.py | Sửa (bỏ None job client) |
| scripts/transform/init_star_schema_v2.py | Sửa (init idempotent, FLUSH_HOT_LAYER gate) |
| scripts/transform/aggregate_paimon.py | Chú thích ngữ nghĩa gold |
| scripts/transform/frame_extractor_sink.py | Sửa (earliest + manual commit) |
| scripts/streaming/rtsp_inference_mock.py | Sửa (hết fake, hi-res frame, fresh-frame, idempotent) |
| scripts/transform/tests/test_sessionization.py | MỚI — 9 tests |
| scripts/transform/tests/test_contract_engine.py | MỚI — 11 tests |
- Hệ quả: job restart lúc Kafka còn backlog → **bỏ qua dữ liệu chưa xử lý**.