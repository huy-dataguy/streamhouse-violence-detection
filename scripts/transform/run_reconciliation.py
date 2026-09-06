"""
Reconciliation Runtime Job (DE Master Playbook phase 19 — Verification).
====================================================
Chạy batch (sau tiering + fact_build, mỗi TIERING_INTERVAL_MINS) để:
  1. Thu thập control counts từ Paimon WARM (event grain, fact, gold).
  2. Chạy reconcile engine (reconcile.py — pure Python, unit-tested).
  3. Log markdown report; exit code 1 nếu có control FAIL (pipeline-manager alert).

Chạy:
    flink run -py /opt/flink/scripts/run_reconciliation.py
    -Dexecution.runtime-mode=BATCH -Dpipeline.name=run_reconciliation
"""
import logging
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyflink.table import EnvironmentSettings, TableEnvironment  # noqa: E402

from reconcile import run_all_controls, render, ReconContext  # noqa: E402

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("run-reconciliation")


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


def _scalar(t_env: TableEnvironment, sql: str) -> int:
    rows = list(t_env.sql_query(sql).execute().collect())
    return int(rows[0][0]) if rows and rows[0] else 0


def _rows(t_env: TableEnvironment, sql: str) -> list[tuple]:
    return list(t_env.sql_query(sql).execute().collect())


def collect_context(t_env: TableEnvironment) -> ReconContext:
    """Thu thập counts → ReconContext. Thiếu bảng → trả SKIP (0/None)."""
    # R2 — paimon event grain: tổng + số duplicate theo PRIMARY KEY incident_id
    total = _scalar(t_env,
                    "SELECT COUNT(*) FROM paimon.security.violence_incidents")
    distinct = _scalar(t_env,
                       "SELECT COUNT(DISTINCT incident_id) FROM paimon.security.violence_incidents")
    dup = max(total - distinct, 0)

    # R3 — fact incident_ids + event_violent_by_uid (uid -> số violent event)
    fact_ids: list[str] = [r[0] for r in _rows(
        t_env, "SELECT DISTINCT incident_id FROM paimon.security.fact_violence_incident")]
    ev = _rows(t_env,
        "SELECT f.incident_id, COUNT(e.incident_id) "
        "FROM paimon.security.fact_violence_incident f "
        "LEFT JOIN paimon.security.violence_incidents e "
        "ON f.camera_id=e.camera_id AND e.`timestamp` BETWEEN f.start_ts AND f.end_ts "
        "AND e.is_violent=TRUE AND COALESCE(e.is_deleted, false)=false "
        "GROUP BY f.incident_id")
    events_violent_by_uid = {str(r[0]): int(r[1]) for r in ev}

    # R5 — fact + gold theo ngày
    fc = _rows(t_env,
               "SELECT CAST(date_id AS STRING), COUNT(*) FROM paimon.security.fact_violence_incident "
               "GROUP BY date_id")
    fact_by_day = {str(r[0]): int(r[1]) for r in fc}
    gc = _rows(t_env,
               "SELECT CAST(stat_date AS STRING), SUM(total_incidents) FROM paimon.security.daily_incident_stats GROUP BY stat_date")
    gold_by_day = {str(r[0]): int(r[1]) for r in gc}

    return ReconContext(
        total_records=0,                      # R1 (source boundary) gated ở validator, skip ở đây
        valid_records=0,
        invalid_records=0,
        paimon_event_rows=total,
        paimon_dup_by_pk=dup,
        fact_incident_ids=fact_ids,
        event_violent_by_uid=events_violent_by_uid,
        hot_aged_count=None,                     # R4 tiering count = 0 (không query được watermark safe) → SKIP
        warm_inserted=total,
        fact_count_by_day=fact_by_day if fact_by_day else None,
        gold_count_by_day=gold_by_day if gold_by_day else None,
    )


def main() -> None:
    settings = EnvironmentSettings.in_batch_mode()
    t_env = TableEnvironment.create(settings)
    _register_paimon(t_env)

    ctx = collect_context(t_env)
    results = run_all_controls(ctx)

    log.info("Reconciliation report:\n%s", render(results))

    fails = [r for r in results if r.status == "FAIL"]
    if fails:
        log.warning("Reconciliation FAIL: %s", [r.control for r in fails])
        sys.exit(1)
    log.info("Reconciliation OK.")


if __name__ == "__main__":
    main()
