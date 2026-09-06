"""
Data Contract Rules (pure Python — KHÔNG phụ thuộc PyFlink)
===========================================================
Tách các rule validate dữ liệu ra module thuần để unit-test (data_contract_validator.py
chỉ đóng vai trò nối Kafka source/sink vào engine này).

REFACTOR_PLAN_V3 §2.2:
  - Một record = 1 contract; `validate_record` trả `(json_str, is_valid)` với
    danh sách `violations` bơm vào JSON gốc (giữ nguyên thông tin cho quarantine).
  - Critical violations -> invalid (bỏ quarantine); warnings -> vẫn hợp lệ
    (phục vụ quan sát, không chặn pipeline).
"""

from __future__ import annotations

import json
import re
import math
from datetime import datetime, timezone, timedelta
from typing import Any

# Warning-only rules — không làm record fail contract
_WARNING_RULES = frozenset({
    "LOW_CONFIDENCE_CRITICAL",
    "MISSING_INCIDENT_UID",
})

_CAMERA_ID_RE = re.compile(r"^cam_[A-Za-z0-9_-]{1,76}$")
MAX_FUTURE_SKEW = timedelta(minutes=1)


def validate_record(record_str: str) -> tuple[str, bool]:
    """
    Validate 1 record theo data contract.

    Args:
        record_str: JSON string từ Kafka.

    Returns:
        (payload_json, is_valid)
          payload_json: JSON gốc + 2 key mới (violations, is_valid) —
                        dùng để publish valid / quarantine.
          is_valid    : False nếu có critical violation.
    """
    try:
        record = json.loads(record_str, parse_constant=lambda value: (_ for _ in ()).throw(ValueError(f"Non-finite JSON number: {value}")))
    except Exception as exc:  # noqa: BLE001 - record lạ phải bị bắt triệt để
        return json.dumps({
            "error": str(exc),
            "raw_data": record_str,
            "is_valid": False,
            "violations": ["PARSING_ERROR"],
        }), False

    if not isinstance(record, dict):
        return json.dumps({"raw_data": record_str, "is_valid": False,
                           "violations": ["EXPECTED_OBJECT"]}), False
    violations = _validate(record)

    critical = [v for v in violations if v not in _WARNING_RULES]
    is_valid = len(critical) == 0

    if is_valid:
        ts = datetime.fromisoformat(record["timestamp"].replace("Z", "+00:00"))
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=timezone.utc)
        record["timestamp"] = ts.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
        record["event_time_ms"] = int(ts.timestamp() * 1000)
        record["contract_version"] = 1
    record["violations"] = violations
    record["is_valid"] = is_valid
    return json.dumps(record, ensure_ascii=False), is_valid


def _validate(record: dict[str, Any]) -> list[str]:
    """Các rule contract — trả danh sách mã violation (rỗng = hợp lệ)."""
    violations: list[str] = []

    if not isinstance(record.get("event_id"), str) or not record["event_id"].strip() or len(record["event_id"]) > 200:
        violations.append("INVALID_EVENT_ID")
    if type(record.get("is_violent")) is not bool:
        violations.append("INVALID_IS_VIOLENT")
    people = record.get("people_count")
    if people is not None and (type(people) is not int or not 0 <= people <= 100000):
        violations.append("INVALID_PEOPLE_COUNT")
    uid = record.get("incident_uid")
    if uid is not None and (not isinstance(uid, str) or len(uid) > 200):
        violations.append("INVALID_INCIDENT_UID")

    # 1. Timestamp: phải parse được + không quá xa tương lai
    try:
        ts = datetime.fromisoformat(record.get("timestamp", "").replace("Z", "+00:00"))
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=timezone.utc)  # naive = UTC theo chuẩn pipeline
        if ts > datetime.now(timezone.utc) + MAX_FUTURE_SKEW:
            violations.append("FUTURE_TIMESTAMP")
    except (TypeError, ValueError, AttributeError):
        violations.append("INVALID_TIMESTAMP_FORMAT")

    # 2. Camera ID đúng chuẩn cam_xx
    if not _CAMERA_ID_RE.match(str(record.get("camera_id", ""))):
        violations.append("INVALID_CAMERA_ID")

    # 3-4. Risk score / confidence trong [0,1]
    _check_range(record, "risk_score", violations, "RISK_SCORE_OUT_OF_RANGE")
    _check_range(record, "confidence", violations, "CONFIDENCE_OUT_OF_RANGE")

    # 5. Sự kiện bạo lực phải khai event_type
    is_violent = record.get("is_violent")
    event_type = record.get("event_type")
    if event_type is not None and (not isinstance(event_type, str) or len(event_type) > 80):
        violations.append("INVALID_EVENT_TYPE")
    if is_violent is True and not event_type:
        violations.append("MISSING_EVENT_TYPE")

    # 6. Cảnh báo (không chặn): loại nguy hiểm cao mà confidence thấp
    if event_type in ("STABBING", "SHOOTING") and _num(record, "confidence") < 0.85:
        violations.append("LOW_CONFIDENCE_CRITICAL")

    # 7. Cảnh báo (không chặn): event violent thiếu incident_uid (producer cũ)
    if is_violent is True and not record.get("incident_uid"):
        violations.append("MISSING_INCIDENT_UID")

    return violations


def _num(record: dict[str, Any], key: str) -> float:
    try:
        return float(record.get(key, -1))
    except (TypeError, ValueError):
        return -1.0


def _check_range(
    record: dict[str, Any],
    key: str,
    violations: list[str],
    code: str,
) -> None:
    val = record.get(key)
    if type(val) not in (int, float) or not math.isfinite(val) or not (0.0 <= val <= 1.0):
        violations.append(code)