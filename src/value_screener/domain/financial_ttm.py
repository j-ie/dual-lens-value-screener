"""TTM from consolidated year-to-date statements, never a sum of YTD rows."""
from __future__ import annotations

from datetime import datetime
from math import isfinite
from typing import Any, Iterable, Mapping


def _period(value: Any) -> str | None:
    text = str(value or "").strip()[:10].replace("-", "")
    if len(text) != 8 or not text.isdigit():
        return None
    try:
        datetime.strptime(text, "%Y%m%d")
    except ValueError:
        return None
    return text


def cumulative_ttm(
    rows: Iterable[Mapping[str, Any]],
    keys: str | tuple[str, ...],
    *,
    period_key: str = "end_date",
) -> float | None:
    """Latest FY, or prior FY + latest YTD - prior-year matching YTD.

    TuShare report types 1/4 are consolidated cumulative statements. Parent-only
    and single-quarter records cannot be mixed into this calculation. A missing
    prerequisite stays missing; reported zero and losses remain valid values.
    """
    fields = (keys,) if isinstance(keys, str) else keys
    selected: dict[str, tuple[tuple[str, int], Mapping[str, Any]]] = {}
    for row in rows:
        report_type = str(row.get("report_type") or "").removesuffix(".0")
        if report_type not in ("", "1", "4"):
            continue
        end = _period(row.get(period_key))
        if end is None or end[4:] not in ("0331", "0630", "0930", "1231"):
            continue
        rank = (_period(row.get("f_ann_date")) or _period(row.get("ann_date")) or "", int(report_type or 0))
        if end not in selected or rank > selected[end][0]:
            selected[end] = (rank, row)
    if not selected:
        return None

    def amount(end: str) -> float | None:
        row = selected.get(end, (None, {}))[1]
        for field in fields:
            try:
                value = float(row.get(field))
            except (TypeError, ValueError):
                continue
            if isfinite(value):
                return value
        return None

    latest = max(selected)
    current = amount(latest)
    if latest.endswith("1231") or current is None:
        return current
    prior_year = str(int(latest[:4]) - 1)
    annual = amount(prior_year + "1231")
    previous = amount(prior_year + latest[4:])
    if annual is None or previous is None:
        return None
    return annual + current - previous
