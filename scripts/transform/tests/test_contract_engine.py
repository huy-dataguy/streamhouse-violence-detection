"""
Unit tests cho data-contract rules (contract_engine.py).

Chạy:
    python -m pytest scripts/transform/tests/test_contract_engine.py -v
"""
import json
import os
import sys
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from contract_engine import validate_record  # noqa: E402


def _rec(**over):
    base = {
        "event_id": "evt-1",
        "incident_uid": "uid-1",
        "camera_id": "cam_01",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "is_violent": True,
        "risk_score": 0.7,
        "confidence": 0.9,
        "event_type": "FIGHTING",
        "people_count": 2,
        "location": {"district": "1"},
    }
    base.update(over)
    return json.dumps(base)


def _valid(payload_str):
    return json.loads(payload_str).get("is_valid") is True


def test_clean_record_is_valid():
    payload, ok = validate_record(_rec())
    assert ok is True
    assert _valid(payload) is True
    assert json.loads(payload)["violations"] == []


def test_parsing_error_is_invalid():
    payload, ok = validate_record("not-json{{{")
    assert ok is False
    data = json.loads(payload)
    assert "PARSING_ERROR" in data["violations"]


def test_bad_camera_id_invalid():
    payload, ok = validate_record(_rec(camera_id="camera1"))
    assert ok is False
    assert "INVALID_CAMERA_ID" in json.loads(payload)["violations"]


def test_risk_out_of_range_invalid():
    payload, ok = validate_record(_rec(risk_score=1.5))
    assert ok is False
    assert "RISK_SCORE_OUT_OF_RANGE" in json.loads(payload)["violations"]


def test_confidence_out_of_range_invalid():
    payload, ok = validate_record(_rec(confidence=-0.1))
    assert ok is False
    assert "CONFIDENCE_OUT_OF_RANGE" in json.loads(payload)["violations"]


def test_invalid_timestamp_format():
    payload, ok = validate_record(_rec(timestamp="yesterday-khong-phai-iso"))
    assert ok is False
    assert "INVALID_TIMESTAMP_FORMAT" in json.loads(payload)["violations"]


def test_future_timestamp_violation():
    ts = (datetime.now(timezone.utc) + timedelta(minutes=10)).isoformat()
    _, ok = validate_record(_rec(timestamp=ts))
    assert ok is False


def test_missing_event_type_for_violent_invalid():
    payload, ok = validate_record(_rec(event_type=None))
    assert ok is False
    assert "MISSING_EVENT_TYPE" in json.loads(payload)["violations"]


def test_missing_incident_uid_is_warning_only():
    # producer cũ chưa có incident_uid -> WARNING, không chặn pipeline
    _, ok = validate_record(_rec(incident_uid=None))
    assert ok is True


def test_low_conf_critical_is_warning_only():
    payload, ok = validate_record(_rec(event_type="SHOOTING", confidence=0.5))
    assert ok is True
    assert "LOW_CONFIDENCE_CRITICAL" in json.loads(payload)["violations"]


def test_naive_timestamp_accepted_as_utc():
    # timestamp không tz (naive) phải được coi là UTC, không fail format
    now_naive = datetime.now(timezone.utc).replace(tzinfo=None).isoformat()
    _, ok = validate_record(_rec(timestamp=now_naive))
    assert ok is True