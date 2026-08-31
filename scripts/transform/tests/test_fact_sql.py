"""
Unit tests cho SQL emission của fact (fact_sql.py).
"""
import os
import sys
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from fact_sql import esc, fact_values  # noqa: E402
from sessionize import Event, event_type_id, sessionize  # noqa: E402

T0 = datetime(2026, 7, 8, 10, 0, 0, tzinfo=timezone.utc)


def _incidents():
    events = [
        Event.from_row({
            "incident_id": "e1",
            "incident_uid": "uid-1",
            "camera_id": "cam_01",
            "event_ts": T0,
            "is_violent": True,
            "risk_score": 0.5,
            "confidence": 0.8,
            "event_type": "FIGHTING",
            "people_count": 1,
            "frame_url": "http://localhost:9000/evidence-frames/cam_01/x.jpg",
            "people_json": '[{"id":1,"bbox":[1,2,3,4]}]',
        }, ts_key="event_ts", uid_key="incident_uid"),
        Event.from_row({
            "incident_id": "e2",
            "incident_uid": "uid-1",
            "camera_id": "cam_01",
            "event_ts": T0 + timedelta(seconds=5),
            "is_violent": True,
            "risk_score": 0.9,
            "confidence": 0.95,
            "event_type": "STABBING",
            "people_count": 2,
            "frame_url": "http://localhost:9000/evidence-frames/cam_01/y.jpg",
            "people_json": '[{"id":1,"bbox":[1,2,3,4]}]',
        }, ts_key="event_ts", uid_key="incident_uid"),
    ]
    return sessionize(events, gap_seconds=30)


def test_esc_quotes():
    assert esc("abc'def") == "abc''def"


def test_fact_values_shape():
    incs = _incidents()
    for inc in incs:
        inc["event_type_id"] = event_type_id(inc.get("event_type"))
    vals = fact_values(incs, now=T0)
    assert len(vals) == 1
    sql = vals[0]
    # 15 cột (theo _FACT_COLS) — hỏng ở đây là hỏng cả fact
    assert sql.count(",") == 14
    assert "DATE '2026-07-08'" in sql
    assert "TIMESTAMP '2026-07-08 10:00:00'" in sql
    assert "( 'uid-1', " in sql.replace("(", " ( ")
    assert "true" in sql
    # peak event STABBING risk 0.9 -> event_type != FIGHTING->id 1, mà 3 (STABBING)
    assert ", 3, " in sql
    assert "0.9" in sql  # max_risk_score
    assert "0.875" in sql  # avg_confidence = (0.8+0.95)/2
    assert "y.jpg" in sql  # frame_url peak


def test_fact_values_single_quoted_link_preserved():
    incs = _incidents()
    incs[0]["frame_url"] = "http://x/evidence/o'brien.jpg"
    for inc in incs:
        inc["event_type_id"] = 0
    vals = fact_values(incs, now=T0)
    assert "o''brien.jpg" in vals[0]