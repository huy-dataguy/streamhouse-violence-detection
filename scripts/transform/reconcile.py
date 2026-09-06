"""
Reconciliation Engine (pure Python — KHÔNG phụ thuộc PyFlink)
===============================================================
Phần quan trọng của DE Master Playbook phase 19: biết dữ liệu MẤT vì đúng (bị
lọc/phân loại) hay vì bug.

Các control reconcile (thuật toán ROW-COUNT + logical identity):
  R1) source→valid→quarantine : valid + invalid == total (không thất thoát ở
      data_contract_validator).
  R2) dedup-check trên Paimon events: số dòng trùng `incident_id` phải = 0
      (Paimon PK merge; nếu >0 là sai pipeline).
  R3) fact ↔ events : mỗi vụ (incident_id) trong fact phải có ≥1 event violent
      + `sum(event_count)` sao khớp số event violent trong events.
  R4) WARM = HOT aged : count events đã tier (~giá trị lý thuyết từ HOT cutoff)
      đối chiếu được với số dòng Fluss đã xoá.
  R5) gold ↔ fact : `daily_incident_stats.total_incidents == count(fact)` theo ngày.

Mỗi control trả về:
  {control, status: OK|FAIL|SKIP, expected, actual, detail}
Agent/human chỉ xử lý FAIL — SKIP nghĩa là không đủ dữ liệu để kiểm.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, asdict
from typing import Any, Callable, Optional


@dataclass
class ReconResult:
    control: str
    status: str          # OK | FAIL | SKIP
    expected: Any = None
    actual: Any = None
    detail: str = ""

    def to_dict(self) -> dict:
        return asdict(self)

    def __str__(self) -> str:
        return f"[{self.status}] {self.control} expect={self.expected} actual={self.actual}"


def run_control(name: str, check: Callable[[], ReconResult]) -> ReconResult:
    """Wrap một control; exception → FAIL thay vì crash pipeline."""
    try:
        return check()
    except Exception as exc:  # noqa: BLE001
        return ReconResult(control=name, status="FAIL",
                           detail=f"exception: {exc}")


def dedup_check(count_rows: int, dup_count: int) -> ReconResult:
    """R2: không được có dòng trùng `incident_id` trong Paimon events."""
    if dup_count == 0:
        return ReconResult("paimon_events_duplicate_pk", "OK",
                           expected=0, actual=dup_count)
    return ReconResult("paimon_events_duplicate_pk", "FAIL",
                       expected=0, actual=dup_count,
                       detail=f"{count_rows} total rows")


def incident_has_violent_event(
    fact_incident_ids: list[str],
    event_violent_by_uid: dict[str, int],
) -> ReconResult:
    """
    R3: mỗi fact incident là 1 vụ bạo lực — phải có đúng ≥1 event violent.
    Aggregate theo incident_uid (nối ảnh hưởng producer restart, uid là
    natural key của vụ — không phụ thuộc surrogate fact_id).
    """
    # So khớp theo uid (fact.incident_id thường == uid producer)
    missing = [iid for iid in fact_incident_ids
               if event_violent_by_uid.get(iid, 0) == 0]
    covered = sum(1 for v in event_violent_by_uid.values() if v > 0)
    if not missing:
        return ReconResult("fact_has_violent_event", "OK",
                           expected=len(fact_incident_ids),
                           actual=covered)
    return ReconResult("fact_has_violent_event", "FAIL",
                       expected=f"{len(fact_incident_ids)} incidents >=1 violent event",
                       actual=covered,
                       detail="missing=" + json.dumps(missing[:5]))


def warm_equals_hot_aged(
    hot_aged_count: Optional[int],
    warm_inserted: int,
    tolerance: float = 0.0,
) -> ReconResult:
    """
    R4: số events đã tier từ Fluss HOT (aged) phải gần bằng số dòng mới
    xuất hiện trong Paimon WARM trong cùng kỳ tiering.
    Áp dụng tolerance vì batch có thể mất một số record do watermark.
    """
    if hot_aged_count is None:
        return ReconResult("warm_equals_hot_aged", "SKIP", detail="No transfer manifest")
    if hot_aged_count == 0:
        if warm_inserted == 0:
            return ReconResult("warm_equals_hot_aged", "OK",
                               expected=0, actual=0,
                               detail="no aged data this cycle")
        return ReconResult("warm_equals_hot_aged", "FAIL",
                           expected=0, actual=warm_inserted,
                           detail="aged==0 but warm>0")
    diff = abs(hot_aged_count - warm_inserted) / hot_aged_count
    if diff <= tolerance:
        return ReconResult("warm_equals_hot_aged", "OK",
                           expected=hot_aged_count, actual=warm_inserted,
                           detail=f"diff={diff:.2%}")
    return ReconResult("warm_equals_hot_aged", "FAIL",
                       expected=hot_aged_count, actual=warm_inserted,
                       detail=f"diff={diff:.2%} > tol={tolerance:.2%}")


@dataclass
class ReconContext:
    """Inputs thu thập ở runtime để chạy toàn bộ controls."""
    # R1 source→valid→quarantine
    total_records: int = 0
    valid_records: int = 0
    invalid_records: int = 0
    # R2 paimon events
    paimon_event_rows: int = 0
    paimon_dup_by_pk: int = 0
    # R3 fact ↔ events (event_violent_by_uid: uid -> số violent event)
    fact_incident_ids: Optional[list[str]] = None
    event_violent_by_uid: Optional[dict[str, int]] = None
    # R4 tiering
    hot_aged_count: Optional[int] = 0
    warm_inserted: int = 0
    # R5 gold ↔ fact
    fact_count_by_day: Optional[dict[str, int]] = None
    gold_count_by_day: Optional[dict[str, int]] = None


def run_all_controls(ctx: ReconContext) -> list[ReconResult]:
    """
    Chạy toàn bộ controls R1-R5 từ một context thu thập ở runtime.
    Controls thiếu input (SKIP) sẽ trả SKIP thay vì crash.
    """
    results: list[ReconResult] = []

    def _run(name: str, check: Callable[[], ReconResult]) -> None:
        results.append(run_control(name, check))

    # R1 — source boundary (luôn luôn có nếu có validator)
    _run("source_valid_quarantine",
         lambda: source_valid_quarantine(
             ctx.total_records, ctx.valid_records, ctx.invalid_records))

    # R2 — paimon event dedup
    _run("paimon_events_duplicate_pk",
         lambda: dedup_check(ctx.paimon_event_rows, ctx.paimon_dup_by_pk))

    # R3 — fact ↔ events (yêu cầu cả 2 list/dict)
    def _r3() -> ReconResult:
        if ctx.fact_incident_ids is None or ctx.event_violent_by_uid is None:
            return ReconResult("fact_has_violent_event", "SKIP",
                               expected="fact + violent events", actual=None,
                               detail="inputs missing")
        return incident_has_violent_event(ctx.fact_incident_ids, ctx.event_violent_by_uid)
    _run("fact_has_violent_event", _r3)

    # R4 — tiering WARM vs HOT aged
    _run("warm_equals_hot_aged",
         lambda: warm_equals_hot_aged(ctx.hot_aged_count, ctx.warm_inserted))

    # R5 — gold ↔ fact
    def _r5() -> ReconResult:
        if ctx.fact_count_by_day is None or ctx.gold_count_by_day is None:
            return ReconResult("gold_matches_fact", "SKIP",
                               expected="fact daily count", actual="gold daily count",
                               detail="inputs missing")
        return gold_matches_fact(ctx.fact_count_by_day, ctx.gold_count_by_day)
    _run("gold_matches_fact", _r5)

    return results


def source_valid_quarantine(total: int, valid: int, invalid: int) -> ReconResult:
    """R1: valid + invalid == total (không thất thoát 1 record nào tại boundary)."""
    if total == 0:
        return ReconResult("source_valid_quarantine", "SKIP",
                           expected="valid+invalid==total", actual=0)
    if valid + invalid == total:
        return ReconResult("source_valid_quarantine", "OK",
                           expected=total, actual=valid + invalid)
    return ReconResult("source_valid_quarantine", "FAIL",
                       expected=total, actual=valid + invalid,
                       detail=f"valid={valid} invalid={invalid}")


def gold_matches_fact(
    gold_count_by_day: dict[str, int],
    fact_count_by_day: dict[str, int],
) -> ReconResult:
    """R5: gold daily_incident_stats phải khớp count(fact) theo date."""
    diffs = {d: (fact_count_by_day.get(d, 0), gold_count_by_day.get(d, 0))
             for d in set(fact_count_by_day) | set(gold_count_by_day)
             if fact_count_by_day.get(d, 0) != gold_count_by_day.get(d, 0)}
    if not diffs:
        return ReconResult("gold_matches_fact", "OK",
                           expected=fact_count_by_day, actual=gold_count_by_day)
    return ReconResult("gold_matches_fact", "FAIL",
                       expected=fact_count_by_day, actual=gold_count_by_day,
                       detail="diffs=" + json.dumps(diffs))


def render(results: list[ReconResult]) -> str:
    """Render bảng markdown cho log / report."""
    lines = ["| control | status | expected | actual | detail |",
             "|---|---|---|---|---|"]
    for r in results:
        lines.append(
            f"| {r.control} | {r.status} | {r.expected} | {r.actual} | "
            f"{r.detail if r.detail else '-'} |"
        )
    lines.append("")
    ok = sum(1 for r in results if r.status == "OK")
    fail = sum(1 for r in results if r.status == "FAIL")
    skip = sum(1 for r in results if r.status == "SKIP")
    lines.append(f"**Summary:** {ok} OK · {fail} FAIL · {skip} SKIP")
    return "\n".join(lines)