"""Regression cases discovered while auditing the cross-repo data path."""
import json
from datetime import datetime, timedelta, timezone
import pytest
from scripts.transform.contract_engine import validate_record
from scripts.transform.sessionize import Event, sessionize


def record(**changes):
    result = dict(event_id='e1', camera_id='cam_1000', timestamp='2026-01-01T07:00:00+07:00',
                  is_violent=True, risk_score=0.9, confidence=0.9, event_type='FIGHTING')
    return json.dumps(result | changes)


@pytest.mark.parametrize('raw', ['[]', 'null', '42', '"text"'])
def test_non_object_quarantined(raw):
    assert validate_record(raw)[1] is False


@pytest.mark.parametrize('changes', [dict(event_id=None), dict(event_id=' '),
    dict(is_violent='false'), dict(risk_score=True), dict(confidence='0.9'),
    dict(people_count=-1), dict(people_count=1.5), dict(timestamp=42), dict(event_type=['FIGHTING'])])
def test_invalid_types_quarantined(changes):
    assert validate_record(record(**changes))[1] is False


def test_timezone_is_normalized_before_sql_parsing():
    payload, valid = validate_record(record())
    assert valid
    parsed = json.loads(payload)
    assert parsed['timestamp'] == '2026-01-01T00:00:00.000Z'
    assert parsed['event_time_ms'] == 1767225600000


def event(identity, ts, camera='cam_01', uid='u1', **kwargs):
    return Event(identity, camera, ts, True, producer_uid=uid, **kwargs)


T0 = datetime(2026, 1, 1, tzinfo=timezone.utc)


def test_same_producer_uid_after_gap_cannot_overwrite_previous_incident():
    sessions = sessionize([event('e1', T0), event('e2', T0 + timedelta(seconds=40))])
    assert len({s['incident_id'] for s in sessions}) == 2


def test_same_uid_on_two_cameras_cannot_collide():
    sessions = sessionize([event('e1', T0), event('e2', T0, camera='cam_02')])
    assert len({s['incident_id'] for s in sessions}) == 2


def test_retry_does_not_inflate_event_count():
    e = event('e1', T0)
    assert sessionize([e, e])[0]['event_count'] == 1


def test_conflicting_event_identity_fails_visibly():
    with pytest.raises(ValueError, match='Conflicting'):
        sessionize([event('e1', T0), event('e1', T0, risk_score=0.9)])


def test_late_uid_does_not_rename_session():
    first = event('e1', T0, uid=None)
    assert sessionize([first])[0]['incident_id'] == sessionize([first, event('e2', T0 + timedelta(seconds=5))])[0]['incident_id']


def test_peak_tie_is_deterministic_under_input_shuffle():
    first = event('a', T0, risk_score=.9, frame_url='a.jpg')
    second = event('b', T0, risk_score=.9, frame_url='b.jpg')
    assert sessionize([first, second]) == sessionize([second, first])


def test_normal_heartbeat_not_counted_as_incident_event():
    normal = Event('n', 'cam_01', T0, False, producer_uid='u1')
    assert sessionize([normal]) == []


def test_uid_split_at_same_timestamp_has_unique_primary_keys():
    sessions = sessionize([event('a', T0, uid='u1'), event('b', T0, uid='u2')])
    assert len({s['incident_id'] for s in sessions}) == 2


def test_business_day_and_milliseconds_are_not_lost(monkeypatch):
    from scripts.transform.fact_sql import fact_values
    monkeypatch.setenv('BUSINESS_TIMEZONE', 'Asia/Ho_Chi_Minh')
    e = event('e', datetime(2026, 1, 1, 18, 0, 0, 123000, tzinfo=timezone.utc))
    inc = sessionize([e])[0] | {'event_type_id': 1}
    sql = fact_values([inc], now=T0)[0]
    assert "DATE '2026-01-02'" in sql
    assert "TIMESTAMP '2026-01-01 18:00:00.123'" in sql
    assert 'CAST(NULL AS STRING)' in sql  # cannot overwrite previously attached evidence
