"""
Unit tests cho server-side sessionization engine (sessionize.py).

Chạy:
    python -m pytest scripts/transform/tests/test_sessionization.py -v
"""
import os
import sys
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from sessionize import Event, event_type_id, sessionize  # noqa: E402

T0 = datetime(2026, 7, 8, 10, 0, 0, tzinfo=timezone.utc)


def ev(cam, ts, uid, risk=0.5, conf=0.9, etype="FIGHTING", violent=True,
       frame=None, people=None, pid="e"):
    return Event.from_row({
        "incident_id": f"{pid}-{cam}-{ts.isoformat()}",
        "incident_uid": uid,
        "camera_id": cam,
        "event_ts": ts,
        "is_violent": violent,
        "risk_score": risk,
        "confidence": conf,
        "event_type": etype,
        "people_count": 2 if people else 0,
        "frame_url": frame,
        "people_json": people,
    }, ts_key="event_ts", uid_key="incident_uid")


def test_same_uid_close_gap_single_session():
    events = [
        ev("cam_01", T0, "u1", risk=0.5, frame="f1"),
        ev("cam_01", T0 + timedelta(seconds=10), "u1", risk=0.7, frame="f2"),
        ev("cam_01", T0 + timedelta(seconds=20), "u1", risk=0.8, frame="f3"),
    ]
    s = sessionize(events, gap_seconds=30)
    assert len(s) == 1
    assert s[0]["incident_id"].startswith("sess-v4-cam_01-")
    assert s[0]["event_count"] == 3
    assert s[0]["start_ts"] == T0
    assert s[0]["end_ts"] == T0 + timedelta(seconds=20)
    assert s[0]["duration_sec"] == 20


def test_gap_over_threshold_splits_session():
    events = [
        ev("cam_01", T0,                          "u1", risk=0.5),
        ev("cam_01", T0 + timedelta(seconds=40),  "u1", risk=0.7),
    ]
    s = sessionize(events, gap_seconds=30)
    assert len(s) == 2


def test_uid_change_splits_session_even_with_small_gap():
    events = [
        ev("cam_01", T0,                          "u1"),
        ev("cam_01", T0 + timedelta(seconds=5),   "u2"),
    ]
    s = sessionize(events, gap_seconds=30)
    assert len(s) == 2
    assert s[0]["incident_id"].startswith("sess-v4-cam_01-")
    assert s[1]["incident_id"] != s[0]["incident_id"]


def test_null_uid_continues_open_session():
    # producer mất state giữa vụ -> các event sau không có uid — vẫn nối đúng vụ
    events = [
        ev("cam_01", T0,                          "u1", risk=0.5),
        ev("cam_01", T0 + timedelta(seconds=5),   None, risk=0.6),
        ev("cam_01", T0 + timedelta(seconds=10),  None, risk=0.7),
    ]
    s = sessionize(events, gap_seconds=30)
    assert len(s) == 1
    assert s[0]["incident_id"].startswith("sess-v4-cam_01-")


def test_all_null_uid_uses_deterministic_session_id():
    events = [
        ev("cam_01", T0,                          None, risk=0.5),
        ev("cam_01", T0 + timedelta(seconds=5),   None, risk=0.6),
    ]
    s = sessionize(events, gap_seconds=30)
    assert len(s) == 1
    assert s[0]["incident_id"].startswith("sess-v4-cam_01-")


def test_peak_selection_for_event_type_and_frame():
    events = [
        ev("cam_01", T0,                          "u1", risk=0.4, etype="FIGHTING", frame="low.jpg"),
        ev("cam_01", T0 + timedelta(seconds=5),   "u1", risk=0.9, etype="STABBING", frame="peak.jpg"),
    ]
    s = sessionize(events, gap_seconds=30)
    assert len(s) == 1
    assert s[0]["event_type"] == "STABBING"
    assert s[0]["frame_url"] == "peak.jpg"
    assert s[0]["max_risk_score"] == 0.9


def test_average_and_people():
    events = [
        ev("cam_01", T0,                          "u1", risk=0.6, conf=0.7, people='[{"id":1}]'),
        ev("cam_01", T0 + timedelta(seconds=5),   "u1", risk=0.8, conf=0.9, people='[{"id":1},{"id":2}]'),
    ]
    s = sessionize(events, gap_seconds=30)
    assert len(s) == 1
    assert abs(s[0]["avg_confidence"] - 0.8) < 1e-9
    assert s[0]["people_count"] == 2   # max people
    assert s[0]["peak_people_json"] == '[{"id":1},{"id":2}]'


def test_cameras_are_independent():
    events = [
        ev("cam_01", T0, "uA"),
        ev("cam_02", T0, "uB"),
    ]
    s = sessionize(events, gap_seconds=30)
    assert len(s) == 2
    assert {i["camera_id"] for i in s} == {"cam_01", "cam_02"}


def test_event_type_id_mapping():
    assert event_type_id("FIGHTING") == 1
    assert event_type_id("SHOOTING") == 4
    assert event_type_id(None) == 0
    assert event_type_id("weird") == 0