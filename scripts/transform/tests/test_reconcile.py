"""
Unit tests cho reconciliation engine (reconcile.py).

Chay:
    python -m pytest scripts/transform/tests/test_reconcile.py -v
"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from reconcile import (  # noqa: E402
    run_control, dedup_check,
    incident_has_violent_event, source_valid_quarantine,
    gold_matches_fact, warm_equals_hot_aged,
         run_all_controls, ReconContext,
)


def test_source_valid_quarantine_ok():
    r = source_valid_quarantine(total=100, valid=95, invalid=5)
    assert r.status == "OK"
    assert r.expected == 100


def test_source_valid_quarantine_fail():
    r = source_valid_quarantine(total=100, valid=90, invalid=5)
    assert r.status == "FAIL"
    assert r.expected == 100 and r.actual == 95


def test_source_valid_quarantine_skip_zero():
    r = source_valid_quarantine(total=0, valid=0, invalid=0)
    assert r.status == "SKIP"


def test_dedup_ok():
    r = dedup_check(count_rows=1000, dup_count=0)
    assert r.status == "OK" and r.actual == 0


def test_dedup_fail():
    r = dedup_check(count_rows=1000, dup_count=3)
    assert r.status == "FAIL" and r.actual == 3


def test_incident_has_violent_event_ok():
    uids = ["uid-1", "uid-2", "uid-3"]
    events = {"uid-1": 2, "uid-2": 1, "uid-3": 3}
    r = incident_has_violent_event(uids, events)
    assert r.status == "OK"
    assert r.expected == 3 and r.actual == 3


def test_incident_has_violent_event_fail():
    uids = ["uid-1", "uid-2", "uid-3"]
    events = {"uid-1": 2, "uid-3": 3}
    r = incident_has_violent_event(uids, events)
    assert r.status == "FAIL"
    assert "uid-2" in r.detail


def test_incident_has_violent_event_empty():
    r = incident_has_violent_event([], {})
    assert r.status == "OK" and r.expected == 0


def test_gold_matches_fact_ok():
    fact = {"2025-01-01": 5, "2025-01-02": 3}
    gold = {"2025-01-01": 5, "2025-01-02": 3}
    r = gold_matches_fact(fact, gold)
    assert r.status == "OK"


def test_gold_matches_fact_fail():
    fact = {"2025-01-01": 5}
    gold = {"2025-01-01": 3}
    r = gold_matches_fact(fact, gold)
    assert r.status == "FAIL"


def test_warm_equals_hot_aged_ok():
    r = warm_equals_hot_aged(hot_aged_count=100, warm_inserted=100)
    assert r.status == "OK"


def test_warm_equals_hot_aged_fail_big_diff():
    r = warm_equals_hot_aged(hot_aged_count=100, warm_inserted=10)
    assert r.status == "FAIL"


def test_warm_equals_hot_aged_zero():
    r = warm_equals_hot_aged(hot_aged_count=0, warm_inserted=0)
    assert r.status == "OK"


def test_run_all_controls_skip_when_no_inputs():
    ctx = ReconContext()
    results = run_all_controls(ctx)
    assert len(results) == 5
    statuses = {r.control: r.status for r in results}
    assert statuses["source_valid_quarantine"] == "SKIP"
    assert statuses["paimon_events_duplicate_pk"] == "OK"
    assert statuses["fact_has_violent_event"] == "SKIP"
    assert statuses["warm_equals_hot_aged"] == "OK"
    assert statuses["gold_matches_fact"] == "SKIP"


def test_run_all_controls_full_ok():
    ctx = ReconContext(
        total_records=1000, valid_records=980, invalid_records=20,
        paimon_event_rows=5000, paimon_dup_by_pk=0,
        fact_incident_ids=["uid-1", "uid-2"],
        event_violent_by_uid={"uid-1": 5, "uid-2": 2},
        hot_aged_count=100, warm_inserted=100,
        fact_count_by_day={"2025-01-01": 2},
        gold_count_by_day={"2025-01-01": 2},
    )
    results = run_all_controls(ctx)
    assert all(r.status == "OK" for r in results)


def test_run_all_controls_detect_fail():
    ctx = ReconContext(
        total_records=100, valid_records=90, invalid_records=5,
        paimon_event_rows=500, paimon_dup_by_pk=5,
        fact_incident_ids=["uid-1"],
        event_violent_by_uid={},
        hot_aged_count=100, warm_inserted=10,
        fact_count_by_day={"2025-01-01": 1},
        gold_count_by_day={"2025-01-01": 5},
    )
    results = run_all_controls(ctx)
    by = {r.control: r.status for r in results}
    assert by["source_valid_quarantine"] == "FAIL"
    assert by["paimon_events_duplicate_pk"] == "FAIL"
    assert by["fact_has_violent_event"] == "FAIL"
    assert by["warm_equals_hot_aged"] == "FAIL"
    assert by["gold_matches_fact"] == "FAIL"


def test_run_control_swallows_exception():
    def bad():
        raise ValueError("boom")
    r = run_control("boom-test", bad)
    assert r.status == "FAIL"
    assert "boom" in r.detail


def test_run_all_controls_is_idempotent():
    """DoD: chay lai cung input (re-run) tra ve ket qua nhu nhau — khong tao duplicate."""
    ctx = ReconContext(
        total_records=1000, valid_records=980, invalid_records=20,
        paimon_event_rows=5000, paimon_dup_by_pk=0,
        fact_incident_ids=["uid-1", "uid-2"],
        event_violent_by_uid={"uid-1": 5, "uid-2": 2},
        hot_aged_count=100, warm_inserted=100,
        fact_count_by_day={"2025-01-01": 2},
        gold_count_by_day={"2025-01-01": 2},
    )
    r1 = [r.to_dict() for r in run_all_controls(ctx)]
    r2 = [r.to_dict() for r in run_all_controls(ctx)]
    assert r1 == r2  # pure func, idempotent


