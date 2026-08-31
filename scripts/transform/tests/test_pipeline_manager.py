"""
Unit tests cho scheduler predicates của pipeline_manager (G6 — retry/idempotency logic).

Chạy:
    python -m pytest scripts/transform/tests/test_pipeline_manager.py -v
"""
import os
import sys
from datetime import datetime, timedelta

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import pipeline_manager as pm  # noqa: E402  (không import pyflink)


def test_should_run_tiering_first_run():
    assert pm.should_run_tiering(None) is True


def test_should_run_tiering_within_interval():
    last = datetime.now() - timedelta(minutes=5)
    # TIERING_INTERVAL_MINS default 30
    assert pm.should_run_tiering(last) is False


def test_should_run_tiering_after_interval():
    last = datetime.now() - timedelta(minutes=35)
    assert pm.should_run_tiering(last) is True


def test_should_run_archival_after_hour_same_day():
    last = datetime.now().replace(hour=1, minute=0)
    # nếu giờ hiện tại >= ARCHIVE_HOUR=2 và ngày mới hơn
    now = datetime.now()
    assert pm.should_run_archival(last) == (
        now.hour >= pm.ARCHIVE_HOUR and now.date() > last.date()
    )


def test_should_run_reconcile_respects_flag():
    pm.RECONCILE_ENABLED = False
    assert pm.should_run_reconcile(None) is False
    pm.RECONCILE_ENABLED = True
    assert pm.should_run_reconcile(None) is True


def test_should_run_reconcile_first_run_when_disabled_resets():
    pm.RECONCILE_ENABLED = True
    assert pm.should_run_reconcile(None) is True


def test_should_run_reconcile_within_interval():
    pm.RECONCILE_ENABLED = True
    last = datetime.now() - timedelta(seconds=30)
    assert pm.should_run_reconcile(last) is False


def test_should_run_reconcile_after_interval():
    pm.RECONCILE_ENABLED = True
    last = datetime.now() - timedelta(
        minutes=pm.RECONCILE_INTERVAL_MINS + 5
    )
    assert pm.should_run_reconcile(last) is True


def test_config_defaults():
    assert pm.STREAMING_JOBS  # non-empty
    assert "Contract Validator" in pm.STREAMING_JOBS
    assert pm.TIERING_INTERVAL_MINS >= 1
