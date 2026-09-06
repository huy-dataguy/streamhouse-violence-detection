"""
Flink Batch Job: Paimon events -> fact_violence_incident (grain = 1 VỤ) + bridge bbox.

REFACTOR_PLAN_V3 §2.1 — PHƯƠNG PHÁP ĐÚNG (server-side sessionization):
  - Sessionization giờ do ENGINE SERVER-SIDE đảm nhiệm (sessionize.py):
    gaps-and-islands theo event_time + camera_id, tách vụ khi gap >
    INCIDENT_GAP_SECONDS. incident_uid từ producer chỉ là HINT để nối liền
    các đoạn cùng uid — KHÔNG còn là nguồn quyết định duy nhất.
      · producer chết giữa chừng / data cũ không uid vẫn gom đúng.
      · uid thay đổi chủ động giữa 2 vụ liền nhau vẫn tách đúng.
  - event_type/frame_url của vụ lấy từ event PEAK (risk_score cao nhất) —
    không còn MAX(event_type) sai ngữ nghĩa.
  - Bỏ GROUP BY SQL cũ (phụ thuộc hoàn toàn client uid), bỏ ROW_NUMBER window
    (tốn network buffers) và sleep 20s chờ buffer — gom bằng Python thuần.

Chạy định kỳ sau tiering (pipeline_manager, mỗi TIERING_INTERVAL_MINS):
    flink run -py /opt/flink/scripts/build_incident_facts.py

Idempotent: fact_violence_incident dùng merge-engine='partial-update', PK
incident_id -> chạy lại chỉ upsert, không tạo dòng trùng.
"""
import json
import os
import sys
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyflink.table import EnvironmentSettings, TableEnvironment  # noqa: E402

from sessionize import Event, event_type_id, sessionize  # noqa: E402
from fact_sql import esc, fact_values  # noqa: E402

BUILD_LOOKBACK_HOURS = int(os.getenv("BUILD_LOOKBACK_HOURS", "48"))
INCIDENT_GAP_SECONDS = float(os.getenv("INCIDENT_GAP_SECONDS", "30"))
# TIMESTAMP literal thay vì INTERVAL 'N' HOUR — Flink giới hạn HOUR(2) <= 99
CUTOFF_TS = (datetime.now(timezone.utc) - timedelta(hours=BUILD_LOOKBACK_HOURS)).strftime(
    "%Y-%m-%d %H:%M:%S"
)

# Cột của fact_violence_incident (grain = 1 vụ) — khớp DDL trong init_star_schema_v2
_FACT_COLS = (
    "incident_id, camera_id, date_id, time_id, event_type_id, start_ts, end_ts, "
    "duration_sec, event_count, max_risk_score, avg_confidence, is_violent, "
    "people_count, frame_url, created_at"
)


def _register_paimon(t_env: TableEnvironment) -> None:
    s3_endpoint = os.getenv("S3_ENDPOINT", "http://minio:9000")
    s3_access_key = os.getenv("MINIO_ROOT_USER", "minio")
    s3_secret_key = os.getenv("MINIO_ROOT_PASSWORD", "mypassword")
    warehouse = os.getenv("PAIMON_WAREHOUSE", "s3://warehouse/paimon")
    t_env.execute_sql(f"""
        CREATE CATALOG paimon WITH (
            'type'                 = 'paimon',
            'warehouse'            = '{warehouse}',
            's3.endpoint'          = '{s3_endpoint}',
            's3.access-key'        = '{s3_access_key}',
            's3.secret-key'        = '{s3_secret_key}',
            's3.path.style.access' = 'true'
        )
    """)

def _collect_incident_events(t_env: TableEnvironment) -> list[Event]:
    """Đọc events trong cửa sổ BUILD_LOOKBACK_HOURS (bounded) -> list Event.

    Filter mở rộng: `incident_uid IS NOT NULL OR is_violent = true` — gom cả
    event violent chưa kịp mang uid (producer restart), thay vì bỏ sót như cũ.
    """
    rows: list[Event] = []
    sql = f"""
        SELECT incident_id, incident_uid, camera_id, `timestamp`, is_violent,
               risk_score, confidence, event_type, people_count,
               frame_url, people_json
        FROM `paimon`.`security`.`violence_incidents`
        WHERE is_violent = true
          AND COALESCE(is_deleted, false) = false
          AND `timestamp` >= TIMESTAMP '{CUTOFF_TS}'
        ORDER BY camera_id, `timestamp`
    """
    print(f"[INFO] Collecting incident events (lookback {BUILD_LOOKBACK_HOURS}h)...")
    with t_env.execute_sql(sql).collect() as rs:
        for r in rs:
            if len(rows) >= int(os.getenv("MAX_FACT_BUILD_EVENTS", "100000")):
                raise RuntimeError("Fact batch exceeds memory bound; partition/backfill required")
            rows.append(
                Event.from_row(
                    {
                        "incident_id": r[0],
                        "incident_uid": r[1],
                        "camera_id": r[2],
                        "event_ts": r[3],
                        "is_violent": r[4],
                        "risk_score": r[5] if r[5] is not None else 0.0,
                        "confidence": r[6] if r[6] is not None else 0.0,
                        "event_type": r[7],
                        "people_count": r[8] if r[8] is not None else 0,
                        "frame_url": r[9],
                        "people_json": r[10],
                    },
                    ts_key="event_ts",
                    uid_key="incident_uid",
                )
            )
    print(f"[INFO] Collected {len(rows)} events.")
    return rows


def _esc(value: str) -> str:
    """Giữ alias `_esc` cho backward-compat (bridge dùng)."""
    return esc(value)


def _prepare_dims(incidents: list[dict]) -> list[dict]:
    """Bổ sung event_type_id cho từng vụ (dùng trong fact_sql.fact_values)."""
    for inc in incidents:
        inc["event_type_id"] = event_type_id(inc.get("event_type"))
    return incidents


def _build_bridge(
    t_env: TableEnvironment,
    incidents: list[dict],
) -> int:
    """Parse peak_people_json của từng vụ -> fact_incident_person (bridge bbox).

    Dùng chính dictate peak đã tính trong lúc sessionize — không cần scan Paimon
    lần 2 (bản cũ phải sleep 20s chờ buffer rồi re-scan bằng ROW_NUMBER).
    """
    values = []
    for inc in incidents:
        peak_people = inc.get("peak_people_json")
        if not peak_people:
            continue
        try:
            people = json.loads(peak_people)
        except (json.JSONDecodeError, TypeError):
            continue
        if not isinstance(people, list):
            continue
        incident_id = _esc(str(inc["incident_id"]))
        for idx, person in enumerate(people):
            if not isinstance(person, dict):
                continue
            track_id = person.get("track_id", person.get("id", idx))
            bbox = person.get("bbox", person.get("box", []))
            score = person.get(
                "conf", person.get("score", person.get("confidence", 0.0))
            )
            try:
                values.append(
                    f"('{incident_id}', {int(track_id)}, CAST(NULL AS STRING), "
                    f"'{_esc(json.dumps(bbox))}', {float(score or 0.0)})"
                )
            except (TypeError, ValueError):
                continue

    if not values:
        print("[INFO] No bbox data to bridge.")
        return 0

    chunk = 200
    for i in range(0, len(values), chunk):
        t_env.execute_sql(
            "INSERT INTO `paimon`.`security`.`fact_incident_person` VALUES\n    "
            + ",\n    ".join(values[i:i + chunk])
        ).wait()
    print(
        f"[INFO] fact_incident_person upserted: {len(values)} person rows "
        f"from {len(incidents)} incidents."
    )
    return len(values)


def build_facts(t_env: TableEnvironment) -> list[dict]:
    """Collect events -> server-side sessionize -> upsert fact_violence_incident."""
    # Mixing v3 producer UID facts with v4 session facts would double-count history.
    with t_env.execute_sql(
        "SELECT incident_id FROM paimon.security.fact_violence_incident "
        "WHERE incident_id NOT LIKE 'sess-v4-%' LIMIT 1"
    ).collect() as rows:
        if next(iter(rows), None) is not None:
            raise RuntimeError("Legacy incident identities found: migrate/rebuild the fact dataset before v4 writes")
    events = _collect_incident_events(t_env)
    incidents = sessionize(events, gap_seconds=INCIDENT_GAP_SECONDS)
    print(f"[INFO] Sessionization: {len(events)} events -> {len(incidents)} incidents "
          f"(gap={INCIDENT_GAP_SECONDS}s).")

    if incidents:
        incidents = _prepare_dims(incidents)
        values = fact_values(incidents)
        chunk = 300
        for i in range(0, len(values), chunk):
            t_env.execute_sql(
                "INSERT INTO `paimon`.`security`.`fact_violence_incident`"
                f" ({_FACT_COLS}) VALUES\n    "
                + ",\n    ".join(values[i:i + chunk])
            ).wait()
    print(f"[INFO] fact_violence_incident upserted: {len(incidents)} incidents.")
    return incidents


def main() -> None:
    settings = EnvironmentSettings.in_batch_mode()
    t_env = TableEnvironment.create(settings)
    # Tránh "Insufficient number of network buffers" trên TaskManager nhỏ
    t_env.get_config().set("parallelism.default", "1")
    t_env.get_config().set("table.exec.resource.default-parallelism", "1")
    # Paimon sink không hỗ trợ Adaptive Parallelism của batch scheduler
    t_env.get_config().set("execution.batch.adaptive.auto-parallelism.enabled", "false")
    _register_paimon(t_env)

    incidents = build_facts(t_env)
    _build_bridge(t_env, incidents)
    print("[SUCCESS] Incident facts build complete (server-side sessionization).")


if __name__ == "__main__":
    main()