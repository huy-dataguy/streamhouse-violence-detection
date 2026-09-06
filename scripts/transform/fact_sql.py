"""
Fact SQL emission (pure Python — KHÔNG phụ thuộc PyFlink)
==========================================================
Sinh VALUES clauses khi upsert `fact_violence_incident` từ kết quả của
sessionize engine. Tách riêng để unit-test phần chuỗi SQL — lỗi ở đây
làm hỏng toàn bộ fact (đường ghi 1 vụ = 1 dòng).
"""
from __future__ import annotations

import datetime as _dt
import os
from zoneinfo import ZoneInfo
from typing import Any, Optional


def esc(value: str) -> str:
    """Escape single-quote cho SQL string literal."""
    return value.replace("'", "''")


def fact_values(
    incidents: list[dict[str, Any]],
    now: Optional[_dt.datetime] = None,
) -> list[str]:
    """Chuyển incidents (từ sessionize) thành VALUES clauses của fact.

    Lưu ý thứ tự cột phải khớp `_FACT_COLS` trong build_incident_facts.py
    (và DDL fact_violence_incident trong init_star_schema_v2.py).
    """
    now = now or _dt.datetime.now(_dt.timezone.utc)
    values = []
    for inc in incidents:
        start: _dt.datetime = inc["start_ts"]
        end: _dt.datetime = inc["end_ts"]
        start = start.replace(tzinfo=start.tzinfo or _dt.timezone.utc).astimezone(_dt.timezone.utc)
        end = end.replace(tzinfo=end.tzinfo or _dt.timezone.utc).astimezone(_dt.timezone.utc)
        business_start = start.astimezone(ZoneInfo(os.getenv('BUSINESS_TIMEZONE', 'Asia/Ho_Chi_Minh')))
        frame_url = inc.get("frame_url")
        frame_literal = "CAST(NULL AS STRING)" if frame_url is None else "'" + esc(frame_url) + "'"
        values.append(
            "("
            f"'{esc(inc['incident_id'])}', "
            f"'{esc(inc['camera_id'])}', "
            f"DATE '{business_start:%Y-%m-%d}', "
            f"{business_start.hour}, "
            # event_type_id chuyển qua sessionize.event_type_id (mặc định 0)
            f"{inc['event_type_id']}, "
            f"TIMESTAMP '{start.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]}', "
            f"TIMESTAMP '{end.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]}', "
            f"{int(inc['duration_sec'])}, "
            f"{int(inc['event_count'])}, "
            f"{float(inc['max_risk_score'])}, "
            f"{float(inc['avg_confidence'])}, "
            f"{'true' if inc['is_violent'] else 'false'}, "
            f"{int(inc['people_count'])}, "
            f"{frame_literal}, "
            f"TIMESTAMP '{now:%Y-%m-%d %H:%M:%S}'"
            ")"
        )
    return values