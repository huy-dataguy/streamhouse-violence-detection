"""
Sessionization Engine (pure Python — KHÔNG phụ thuộc PyFlink)
================================================================
Tách logic gom raw events -> 1 vụ (incident) ra module thuần để unit-test.

Tại sao (phương pháp — fix REFACTOR_PLAN_V3 xem chi tiết):
  - Việc gom vụ là nghiệp vụ DUY NHẤT của tầng transform, KHÔNG được phụ thuộc
    hoàn toàn vào `incident_uid` do producer sinh: producer có thể chết giữa
    chừng, sinh uid mới giữa vụ, hoặc data cũ chưa có uid.
  - Chuẩn DE: sessionization server-side theo **event_time** (gaps-and-islands)
    + camera_id, tách vụ khi gap > INCIDENT_GAP_SECONDS; dùng uid từ producer
    làm HINT để nối liền các đoạn cùng uid (chống tách nhầm khi score dao động).

Quy tắc tách vụ mới:
  Một event thuộc vụ đang mở nếu:
    - cùng camera, VÀ
    - gap (event_time - last_event_time) <= gap_seconds, VÀ
    - uid không xung đột:
        · event có uid khác uid đang mở -> bắt đầu vụ mới (chủ động đổi vụ)
        · event có uid = None (producer mất state) -> vẫn NỐI vào vụ đang mở;
          chỉ một gap lớn mới đóng vụ.
"""

from __future__ import annotations

import datetime as _dt
import math
import hashlib
from dataclasses import dataclass
from typing import Any, Optional

# ── Enum nghiệp vụ (nguồn duy nhất; init_star_schema_v2 chép lại để tránh
#    import chéo khi Flink schedule từng script độc lập) ────────────────────
EVENT_TYPES: list[tuple[int, str, str, int]] = [
    # (event_type_id, event_code, event_name, severity)
    (0, "UNKNOWN",  "Không xác định",  0),
    (1, "FIGHTING", "Ẩu đả",            3),
    (2, "ASSAULT",   "Hành hung",          4),
    (3, "STABBING",  "Đâm chém",           5),
    (4, "SHOOTING",  "Nổ súng",            5),
]

_EVENT_TYPE_ID_BY_CODE: dict[str, int] = {
    code: eid for eid, code, _name, _sev in EVENT_TYPES
}
@dataclass
class Event:
    """Một raw event (1 dòng từ Paimon violence_incidents)."""

    incident_id: str
    camera_id: str
    event_ts: _dt.datetime
    is_violent: bool
    risk_score: float = 0.0
    confidence: float = 0.0
    event_type: Optional[str] = None
    people_count: int = 0
    frame_url: Optional[str] = None
    people_json: Optional[str] = None
    # uid từ producer — không nằm trong dataclass chính vì từng script gọi khác nhau
    producer_uid: Optional[str] = None

    @classmethod
    def from_row(
        cls,
        row: dict[str, Any],
        ts_key: str = "event_ts",
        uid_key: str = "incident_uid",
    ) -> "Event":
        """Tạo Event từ row dict. `uid_key` trỏ tới cột producer uid (nếu có)."""
        return cls(
            incident_id=str(row.get("incident_id") or ""),
            camera_id=str(row.get("camera_id") or ""),
            event_ts=row[ts_key],
            is_violent=bool(row.get("is_violent", False)),
            risk_score=float(row.get("risk_score") or 0.0),
            confidence=float(row.get("confidence") or 0.0),
            event_type=row.get("event_type"),
            people_count=int(row.get("people_count") or 0),
            frame_url=row.get("frame_url"),
            people_json=row.get("people_json"),
            producer_uid=row.get(uid_key) or None,
        )


@dataclass
class Session:
    """Một vụ đang mở."""  # noqa: D101

    incident_id: str
    camera_id: str
    start_ts: _dt.datetime
    last_ts: _dt.datetime
    event_count: int
    producer_uid: Optional[str] = None


def _build_session_id(camera_id: str, first_ts: _dt.datetime, event_id: str) -> str:
    """Id mặc định khi không có uid producer nhất quán (deterministic)."""
    suffix = hashlib.sha256(event_id.encode()).hexdigest()[:16]
    return f"sess-v4-{camera_id}-{first_ts:%Y%m%d%H%M%S%f}-{suffix}"


def sessionize(
    events: list[Event],
    gap_seconds: float = 30.0,
) -> list[dict[str, Any]]:
    """
    Gaps-and-islands server-side theo (camera_id, event_time).

    Input : raw events (nhiều camera được nhóm riêng). Không yêu cầu pre-sort.
    Output: list fact-incident dicts (grain = 1 vụ):
        incident_id, camera_id, start_ts, end_ts, duration_sec, event_count,
        max_risk_score, avg_confidence, event_type (của event PEAK), is_violent,
        people_count, frame_url (của event peak), peak_people_json.
    """
    if not math.isfinite(gap_seconds) or gap_seconds <= 0:
        raise ValueError("gap_seconds must be finite and positive")
    # Event identity is immutable. Exact Kafka replay is harmless; conflicts are not.
    unique = {}
    for event in events:
        key = (event.camera_id, event.incident_id)
        if not event.incident_id:
            raise ValueError("Missing event identity")
        if key in unique and unique[key] != event:
            raise ValueError(f"Conflicting payload for event {key}")
        unique[key] = event
    events = [event for event in unique.values() if event.is_violent]
    if not events:
        return []

    # 1. Sort ổn định theo (camera, event_time)
    events = sorted(events, key=lambda e: (e.camera_id, e.event_ts, e.incident_id))

    sessions: list[dict[str, Any]] = []
    cur: Optional[dict[str, Any]] = None
    cur_uid: Optional[str] = None
    cur_last_ts: Optional[_dt.datetime] = None
    cur_camera: Optional[str] = None

    def _close() -> None:
        nonlocal cur, cur_uid, cur_last_ts, cur_camera
        if cur is not None:
            cur["end_ts"] = cur_last_ts
            cur["duration_sec"] = int(
                (cur_last_ts - cur["start_ts"]).total_seconds()
            )
            sessions.append(cur)
        cur, cur_uid, cur_last_ts, cur_camera = None, None, None, None

    for e in events:
        uid = e.producer_uid
        if cur is None or e.camera_id != cur_camera:
            _close()
        elif (
            cur_last_ts is not None
            and (e.event_ts - cur_last_ts).total_seconds() > gap_seconds
        ):
            _close()
        elif uid is not None and cur_uid is not None and uid != cur_uid:
            # Producer chủ động MỞ vụ mới (uid thay đổi) — cho dù gap nhỏ.
            _close()

        if cur is None:
            session_uid = uid
            incident_id = _build_session_id(e.camera_id, e.event_ts, e.incident_id)
            cur = {
                "incident_id": incident_id,
                "producer_uid": session_uid,
                "camera_id": e.camera_id,
                "start_ts": e.event_ts,
                "event_count": 0,
                "conf_sum": 0.0,
                "max_risk": -1.0,
                "peak": None,               # event có risk_score cao nhất
                "people_max": 0,
                "is_violent": False,
            }
            cur_uid = session_uid
            cur_camera = e.camera_id
        elif uid is not None and cur_uid is None:
            # Vụ đang mở bằng gap thuần (không uid) — giờ có uid -> khoá lại uid
            cur_uid = uid
            cur["producer_uid"] = uid

        cur["event_count"] += 1
        cur["conf_sum"] += e.confidence
        if e.risk_score > cur["max_risk"]:
            cur["max_risk"] = e.risk_score
            cur["peak"] = e
        if e.people_count > cur["people_max"]:
            cur["people_max"] = e.people_count
        if e.is_violent:
            cur["is_violent"] = True
        cur_last_ts = e.event_ts

    _close()

    # 2. Materialize thành fact dicts (grain = 1 vụ)
    out: list[dict[str, Any]] = []
    for s in sessions:
        peak: Event = s["peak"] or Event(
            incident_id=s["incident_id"],
            camera_id=s["camera_id"],
            event_ts=s["start_ts"],
            is_violent=s["is_violent"],
        )
        out.append({
            "incident_id": s["incident_id"],
            "producer_uid": s["producer_uid"],
            "camera_id": s["camera_id"],
            "start_ts": s["start_ts"],
            "end_ts": s["end_ts"],
            "duration_sec": s["duration_sec"],
            "event_count": s["event_count"],
            "max_risk_score": s["max_risk"],
            "avg_confidence": (
                s["conf_sum"] / s["event_count"] if s["event_count"] else 0.0
            ),
            "event_type": peak.event_type,
            "is_violent": s["is_violent"],
            "people_count": s["people_max"],
            "frame_url": peak.frame_url,
            "peak_people_json": peak.people_json,
        })
    return out


def event_type_id(code: Optional[str]) -> int:
    """Ánh xạ event_code -> event_type_id (mặc định 0/UNKNOWN)."""
    return _EVENT_TYPE_ID_BY_CODE.get((code or "UNKNOWN").upper(), 0)