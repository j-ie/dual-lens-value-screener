#!/usr/bin/env python3
"""
A-Share Strategy Full-Sample vs Cutoff-Date Slice Lookahead Detector (Cross-Section Preserved + PIT Evidence Gate).

Compares two runs of existing `dual-lens-value-screener` A-share strategies on every evaluation
date `d <= cutoff_date`:
  1. Full-sample run (ingests entire multi-period history including post-cutoff financials, prices, announcements)
  2. Strictly truncated slice run (ingests ONLY prices, multi-period financials, and announcements `<= cutoff_date`)

Before claiming `PASS`, BOTH sides must pass an upfront **PIT Evidence Audit**:
  - Financials must have verifiable disclosure timestamps (`ann_date` / `f_ann_date` / `published_at`),
    `report_period`, and `source_evidence`, with disclosed consolidated statements `<= eval_date` and
    point-in-time market cap (`trade_cal_date <= eval_date`). When multiple disclosure date fields exist,
    the conservative upper bound `max(published_at, ann_date, f_ann_date)` governs visibility, and any
    cross-cutoff conflict (e.g. `published_at=July` vs `f_ann_date=October`) is intercepted as
    `SHARED_FUTURE_FINANCIALS_DETECTED` (`conflicting_financial_disclosure_dates`) and excluded from July scoring.
  - Universe must carry verifiable point-in-time membership evidence (`evidence_type`, `membership_as_of` /
    `effective_date <= min(eval_dates)`, `list_date <= eval_date`, no delisted-before-eval-date leakage).
    When multiple universe effective/membership date fields exist, the conservative upper bound
    `max(membership_as_of, effective_date, ...)` governs eligibility, and any cross-eval conflict
    (e.g. `membership_as_of=prior-year` vs `effective_date=October`) is intercepted as
    `POST_HOC_UNIVERSE_DETECTED` (`conflicting_universe_effective_dates`).
  - Missing financial or universe PIT evidence or missing disclosed statements `<= eval_date` NEVER returns
    `PASS`; it returns `status="UNEVALUABLE"` (`verdict="UNEVALUABLE_MISSING_PIT_EVIDENCE"`) with non-zero exit
    unless `--expect-unevaluable` is specified.
"""
from __future__ import annotations

import argparse
import copy
import hashlib
import json
import math
import os
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

# Ensure local repo `src/` is importable
_REPO_ROOT = Path(__file__).resolve().parents[2]
for _p in (str(_REPO_ROOT / "src"), str(_REPO_ROOT)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from value_screener.application.screening_service import ScreeningApplicationService
from value_screener.domain.combined_ranking_params import CombinedRankingParams
from value_screener.domain.financial_ttm import cumulative_ttm
from value_screener.domain.snapshot import StockFinancialSnapshot
from value_screener.domain.third_lens import (
    combine_third_lens_subscores,
    earnings_yield_ratio,
    final_triple_linear,
    industry_bucket,
    percentile_rank_0_100,
)
from value_screener.domain.triple_composite_params import ThirdLensSubWeights, TripleCompositeParams


STRATEGIES = ("dual_lens_combined", "triple_lens_cross_section", "investment_quality")
NEGATIVE_CONTROLS = (
    "none",
    "future-return",
    "post-cutoff-message",
    "full-sample-zscore",
    "shared-future-financials",
    "post-hoc-universe",
    "missing-pit-evidence",
    "conflicting-disclosure-date",
    "conflicting-universe-effective-date",
)
VALID_UNIVERSE_EVIDENCE_TYPES = frozenset(
    {
        "historical_index_constituents",
        "historical_exchange_listed_universe",
        "pit_universe_snapshot",
    }
)
DISCLOSURE_DATE_FIELDS = ("published_at", "ann_date", "f_ann_date")
UNIVERSE_EFFECTIVE_DATE_FIELDS = ("membership_as_of", "effective_date", "as_of_date", "valid_from")


@dataclass(frozen=True, slots=True)
class CrossSectionRow:
    symbol: str
    name: str
    industry: str
    raw_score: float
    message_adjustment: float
    final_score: float
    z_score: float
    pct_rank: float
    rank: int
    selected: bool
    decision: str
    message_count: int


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def normalize_iso_date(value: Any) -> str | None:
    """Normalize YYYY-MM-DD, YYYYMMDD, or ISO datetime prefix to YYYY-MM-DD."""
    raw = str(value or "").strip()
    if not raw:
        return None
    head = raw[:10]
    digits = head.replace("-", "")
    if len(digits) == 8 and digits.isdigit():
        try:
            dt = datetime.strptime(digits, "%Y%m%d")
            return dt.strftime("%Y-%m-%d")
        except ValueError:
            return None
    return None


def _row_disclosure_dates(row: dict[str, Any]) -> dict[str, str]:
    """Extract all non-empty normalized disclosure/visibility date fields on a financial row."""
    found: dict[str, str] = {}
    for key in DISCLOSURE_DATE_FIELDS:
        norm = normalize_iso_date(row.get(key))
        if norm:
            found[key] = norm
    return found


def _row_visible_date(row: dict[str, Any]) -> str | None:
    """Resolve conservative provable disclosure date: max across all present disclosure date fields."""
    dates = _row_disclosure_dates(row)
    return max(dates.values()) if dates else None


def _universe_effective_dates(mapping: dict[str, Any]) -> dict[str, str]:
    """Extract all non-empty normalized universe membership / effective date fields."""
    found: dict[str, str] = {}
    for key in UNIVERSE_EFFECTIVE_DATE_FIELDS:
        norm = normalize_iso_date(mapping.get(key))
        if norm:
            found[key] = norm
    return found


def load_readonly_snapshot(snapshot_dir: Path) -> dict[str, Any]:
    """Load and SHA-256 verify frozen read-only A-share snapshot pack (PIT v2 or legacy v1)."""
    manifest_path = snapshot_dir / "manifest.json"
    if not manifest_path.exists():
        raise FileNotFoundError(f"Missing A-share snapshot manifest: {manifest_path}")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    verified: dict[str, str] = {}
    for fname, meta in manifest.get("files", {}).items():
        fpath = snapshot_dir / fname
        actual = sha256_file(fpath)
        expected = str(meta.get("sha256") or "")
        if expected and actual != expected:
            raise ValueError(f"SHA-256 mismatch for {fname}: expected {expected}, got {actual}")
        verified[fname] = actual

    bars = json.loads((snapshot_dir / "daily_bars.json").read_text(encoding="utf-8"))
    anns = json.loads((snapshot_dir / "cninfo_announcements.json").read_text(encoding="utf-8"))

    pit_universe_path = snapshot_dir / "universe_pit.json"
    pit_fs_path = snapshot_dir / "financial_statements_pit.json"
    if pit_universe_path.exists() and pit_fs_path.exists():
        universe = json.loads(pit_universe_path.read_text(encoding="utf-8"))
        fin_pack = json.loads(pit_fs_path.read_text(encoding="utf-8"))
        return {
            "schema_version": str(universe.get("schema_version") or "a_share_pit_v2"),
            "snapshot_dir": str(snapshot_dir),
            "verified_hashes": verified,
            "captured_at_utc": universe.get("captured_at_utc"),
            "universe_evidence": universe.get("universe_evidence"),
            "stocks": universe.get("stocks", []),
            "financials_by_symbol": fin_pack.get("financials_by_symbol", {}),
            "bars_by_symbol": bars.get("bars_by_symbol", {}),
            "announcements": anns.get("announcements", []),
        }

    legacy_universe = json.loads((snapshot_dir / "universe_snapshots.json").read_text(encoding="utf-8"))
    return {
        "schema_version": "legacy_static_v1",
        "snapshot_dir": str(snapshot_dir),
        "verified_hashes": verified,
        "captured_at_utc": legacy_universe.get("captured_at_utc"),
        "universe_evidence": legacy_universe.get("universe_evidence"),
        "stocks": legacy_universe.get("stocks", []),
        "financials_by_symbol": None,
        "bars_by_symbol": bars.get("bars_by_symbol", {}),
        "announcements": anns.get("announcements", []),
    }


def _build_pit_financial_snapshot(
    symbol: str,
    eval_date: str,
    bar_today: dict[str, Any],
    fin_bundle: dict[str, list[dict[str, Any]]],
) -> StockFinancialSnapshot | None:
    """Reconstruct strictly point-in-time StockFinancialSnapshot using only statements visible <= eval_date."""
    vis_inc = [r for r in fin_bundle.get("income", []) if (_row_visible_date(r) or "9999-99-99") <= eval_date]
    vis_bal = [r for r in fin_bundle.get("balancesheet", []) if (_row_visible_date(r) or "9999-99-99") <= eval_date]
    vis_cf = [r for r in fin_bundle.get("cashflow", []) if (_row_visible_date(r) or "9999-99-99") <= eval_date]
    if not vis_inc or not vis_bal or not vis_cf:
        return None

    ni_ttm = cumulative_ttm(vis_inc, "n_income_attr_p")
    rev_ttm = cumulative_ttm(vis_inc, ("total_revenue", "revenue"))
    ocf_ttm = cumulative_ttm(vis_cf, "n_cashflow_act")
    if ni_ttm is None or rev_ttm is None or ocf_ttm is None:
        return None

    bal0 = max(
        vis_bal,
        key=lambda r: (
            str(r.get("report_period") or ""),
            str(_row_visible_date(r) or ""),
            str(r.get("report_type") or ""),
        ),
    )
    mcap = bar_today.get("market_cap")
    if mcap is None or float(mcap) <= 0:
        return None

    payload = {
        "symbol": symbol,
        "market_cap": round(float(mcap), 4),
        "total_current_assets": bal0.get("total_cur_assets"),
        "total_current_liabilities": bal0.get("total_cur_liab"),
        "total_liabilities": bal0.get("total_liab"),
        "total_equity": bal0.get("total_hldr_eqy_exc_min_int"),
        "net_income_ttm": round(float(ni_ttm), 4),
        "operating_cash_flow_ttm": round(float(ocf_ttm), 4),
        "revenue_ttm": round(float(rev_ttm), 4),
        "interest_bearing_debt": bal0.get("interest_bearing_debt"),
        "data_source": "tushare_pit_v2",
        "trade_cal_date": eval_date.replace("-", ""),
        "financials_end_date": str(bal0.get("end_date") or bal0.get("report_period", "").replace("-", "")),
        "dv_ratio": bar_today.get("dv_ratio"),
        "dv_ttm": bar_today.get("dv_ttm"),
    }
    return StockFinancialSnapshot.model_validate(payload)


def _apply_pit_negative_control(
    dataset: dict[str, Any],
    negative_control: str,
    cutoff_date: str,
) -> dict[str, Any]:
    """Build deterministic negative-control dataset mutations shared across full and slice paths."""
    if negative_control not in (
        "shared-future-financials",
        "post-hoc-universe",
        "missing-pit-evidence",
        "conflicting-disclosure-date",
        "conflicting-universe-effective-date",
    ):
        return dataset

    mutated = copy.deepcopy(dataset)
    if negative_control == "shared-future-financials":
        fin_by_sym = mutated.get("financials_by_symbol") or {}
        bars_by_sym = mutated.get("bars_by_symbol") or {}
        for stock in mutated["stocks"]:
            sym = stock["symbol"]
            bars = bars_by_sym.get(sym, [])
            future_bars = [b for b in bars if str(b["date"]) > cutoff_date]
            anchor_bar = future_bars[-1] if future_bars else bars[-1]
            future_date = str(anchor_bar["date"])
            fin_bundle = fin_by_sym.get(sym)
            if fin_bundle:
                snap_obj = _build_pit_financial_snapshot(sym, future_date, anchor_bar, fin_bundle)
                snap_dict = snap_obj.model_dump() if snap_obj is not None else {}
                latest_ann = max(
                    (_row_visible_date(r) or "" for r in fin_bundle.get("income", [])),
                    default="2026-10-31",
                )
            else:
                snap_dict = dict(stock.get("snapshot") or {})
                latest_ann = "2026-10-31"
            snap_dict["trade_cal_date"] = "20261023"
            snap_dict["ann_date"] = latest_ann if latest_ann > cutoff_date else "2026-10-31"
            snap_dict["financials_end_date"] = "20260930"
            stock["snapshot"] = snap_dict
            stock["fetched_at"] = "2026-10-24T12:00:00"
        mutated["financials_by_symbol"] = None
        mutated["schema_version"] = "shared_future_financials_control"
        return mutated

    if negative_control == "post-hoc-universe":
        mutated["universe_evidence"] = {
            "evidence_type": "post_hoc_static_export",
            "membership_as_of": None,
            "effective_date": None,
            "exported_at_utc": "2026-11-29T04:47:50+00:00",
            "selection_rule": "post_hoc_static_export_from_future_screening_run",
        }
        if mutated["stocks"]:
            mutated["stocks"][0]["list_date"] = "2026-09-15"
            mutated["stocks"][0]["evidence_type"] = "post_hoc_static_export"
        return mutated

    if negative_control == "conflicting-disclosure-date":
        # Inject a conflicting financial row on BOTH sides: published_at=2026-07-15 (July <= cutoff)
        # while f_ann_date=2026-10-28 (October > cutoff). Must NOT be included in July scoring AND
        # must be intercepted by upfront PIT audit!
        fin_by_sym = mutated.get("financials_by_symbol")
        if isinstance(fin_by_sym, dict) and mutated["stocks"]:
            sym = mutated["stocks"][0]["symbol"]
            bundle = fin_by_sym.get(sym, {})
            for stmt_key in ("income", "balancesheet", "cashflow"):
                rows = bundle.get(stmt_key, [])
                if rows:
                    conflict_row = copy.deepcopy(rows[-1])
                    conflict_row["report_period"] = "2026-09-30"
                    conflict_row["end_date"] = "20260930"
                    conflict_row["published_at"] = "2026-07-15"
                    conflict_row["ann_date"] = "2026-07-15"
                    conflict_row["f_ann_date"] = "2026-10-28"
                    if stmt_key == "income" and conflict_row.get("n_income_attr_p") is not None:
                        conflict_row["n_income_attr_p"] = float(conflict_row["n_income_attr_p"]) * 10.0
                    rows.append(conflict_row)
        return mutated

    if negative_control == "conflicting-universe-effective-date":
        # Inject conflicting universe dates on BOTH sides: membership_as_of=2025-12-31 (prior year)
        # while effective_date=2026-10-23 (October > cutoff).
        ue = mutated.get("universe_evidence") if isinstance(mutated.get("universe_evidence"), dict) else {}
        ue["membership_as_of"] = "2025-12-31"
        ue["effective_date"] = "2026-10-23"
        mutated["universe_evidence"] = ue
        if mutated["stocks"]:
            mutated["stocks"][0]["membership_as_of"] = "2025-12-31"
            mutated["stocks"][0]["effective_date"] = "2026-10-23"
        return mutated

    # negative_control == "missing-pit-evidence":
    mutated["universe_evidence"] = {}
    mutated["captured_at_utc"] = None
    fin_by_sym = mutated.get("financials_by_symbol")
    if isinstance(fin_by_sym, dict):
        for stock in mutated["stocks"][:3]:
            sym = stock["symbol"]
            bundle = fin_by_sym.get(sym, {})
            for stmt_key in ("income", "balancesheet", "cashflow"):
                for row in bundle.get(stmt_key, []):
                    row.pop("ann_date", None)
                    row.pop("f_ann_date", None)
                    row.pop("published_at", None)
    return mutated


def _truncate_dataset(data: dict[str, Any], cutoff_date: str | None) -> dict[str, Any]:
    """Strictly truncate daily bars, multi-period financials, and announcements to <= cutoff_date."""
    if cutoff_date is None:
        return data
    trunc_bars: dict[str, list[dict[str, Any]]] = {}
    for sym, bars in data["bars_by_symbol"].items():
        kept = [b for b in bars if str(b["date"]) <= cutoff_date]
        if kept:
            trunc_bars[sym] = kept
    trunc_anns = [a for a in data["announcements"] if str(a["visible_date"]) <= cutoff_date]

    fin_by_sym = data.get("financials_by_symbol")
    trunc_fin: dict[str, dict[str, list[dict[str, Any]]]] | None = None
    if isinstance(fin_by_sym, dict):
        trunc_fin = {}
        for sym, bundle in fin_by_sym.items():
            trunc_bundle: dict[str, list[dict[str, Any]]] = {}
            for stmt_key in ("income", "balancesheet", "cashflow"):
                rows = bundle.get(stmt_key, [])
                kept_rows: list[dict[str, Any]] = []
                for r in rows:
                    dates = _row_disclosure_dates(r)
                    # Keep rows with missing disclosure date OR rows whose earliest date <= cutoff_date
                    # (so conflicting rows like published_at=July + f_ann_date=Oct remain visible to
                    # slice-side audit, while _build_pit_financial_snapshot still excludes them via max(dates)!).
                    if not dates or min(dates.values()) <= cutoff_date:
                        kept_rows.append(r)
                trunc_bundle[stmt_key] = kept_rows
            trunc_fin[sym] = trunc_bundle

    return {
        **data,
        "bars_by_symbol": trunc_bars,
        "announcements": trunc_anns,
        "financials_by_symbol": trunc_fin,
    }


def audit_pit_evidence(
    full_data: dict[str, Any],
    slice_data: dict[str, Any],
    *,
    eval_dates: list[str],
    cutoff_date: str,
) -> dict[str, Any]:
    """
    Upfront Point-in-Time Evidence Audit across BOTH full-sample and truncated-slice datasets.

    Detects:
      - `conflicting_financial_disclosure_dates`: multi-field disclosure date conflict across cutoff/eval
      - `shared_future_financial_snapshot`: static or post-eval financial data shared across slices
      - `conflicting_universe_effective_dates`: multi-field universe effective date conflict across eval/cutoff
      - `post_hoc_universe_detected`: static post-hoc exported universe or post-eval list_date / pre-eval delist
      - `missing_financial_pit_evidence`: missing disclosure timestamp/report_period/source_evidence or no disclosed fs <= eval_date
      - `missing_universe_pit_evidence`: missing universe evidence_type, membership/effective date, or stock list_date
    """
    min_eval = min(eval_dates)
    max_eval = max(eval_dates)
    violations: list[dict[str, Any]] = []

    def _add(code: str, side: str, **details: Any) -> None:
        violations.append({"code": code, "side": side, **details})

    for side, ds in (("full", full_data), ("slice", slice_data)):
        ue = ds.get("universe_evidence") if isinstance(ds.get("universe_evidence"), dict) else {}
        ev_type = str(ue.get("evidence_type") or "").strip()
        u_dates = _universe_effective_dates(ue)
        membership_latest = max(u_dates.values()) if u_dates else None
        membership_earliest = min(u_dates.values()) if u_dates else None
        exported_date = normalize_iso_date(
            ue.get("exported_at_utc") or ue.get("exported_at") or ds.get("captured_at_utc")
        )

        if ev_type.startswith("post_hoc") or (ev_type and ev_type not in VALID_UNIVERSE_EVIDENCE_TYPES):
            _add(
                "post_hoc_universe_detected",
                side,
                field="universe_evidence.evidence_type",
                evidence_type=ev_type,
                exported_date=exported_date,
                cutoff_date=cutoff_date,
                reason="invalid_or_post_hoc_universe_evidence_type",
            )
        elif not ev_type or not membership_latest:
            missing_u_fields = [
                f for f, v in (("evidence_type", ev_type), ("membership_as_of/effective_date", membership_latest)) if not v
            ]
            _add(
                "missing_universe_pit_evidence",
                side,
                missing_fields=missing_u_fields,
                reason="missing_historical_universe_membership_evidence",
            )
            if exported_date and exported_date > max_eval:
                _add(
                    "post_hoc_universe_detected",
                    side,
                    exported_date=exported_date,
                    cutoff_date=cutoff_date,
                    reason="post_hoc_static_export_without_historical_membership_evidence",
                )
        elif membership_earliest and membership_earliest != membership_latest and (
            membership_earliest <= min_eval < membership_latest
            or membership_earliest <= cutoff_date < membership_latest
        ):
            _add(
                "conflicting_universe_effective_dates",
                side,
                universe_dates=u_dates,
                min_eval_date=min_eval,
                cutoff_date=cutoff_date,
                reason="conflicting_universe_effective_dates_across_eval",
            )
            _add(
                "post_hoc_universe_detected",
                side,
                universe_dates=u_dates,
                min_eval_date=min_eval,
                cutoff_date=cutoff_date,
                reason="universe_effective_date_after_eval_date",
            )
        elif membership_latest > min_eval:
            _add(
                "post_hoc_universe_detected",
                side,
                membership_as_of=membership_latest,
                min_eval_date=min_eval,
                reason="universe_membership_after_eval_date",
            )

        bars_by_sym = ds.get("bars_by_symbol", {})
        for stock in ds.get("stocks", []):
            sym = str(stock.get("symbol") or "")
            list_date = normalize_iso_date(stock.get("list_date"))
            delist_date = normalize_iso_date(stock.get("delist_date"))
            if not list_date:
                _add(
                    "missing_universe_pit_evidence",
                    side,
                    symbol=sym,
                    missing_fields=["list_date"],
                    reason="missing_stock_list_date",
                )
            elif list_date > min_eval:
                _add(
                    "post_hoc_universe_detected",
                    side,
                    symbol=sym,
                    list_date=list_date,
                    eval_date=min_eval,
                    reason="stock_listed_after_eval_date",
                )
            if delist_date and delist_date < max_eval:
                _add(
                    "post_hoc_universe_detected",
                    side,
                    symbol=sym,
                    delist_date=delist_date,
                    eval_date=max_eval,
                    reason="stock_delisted_before_eval_date",
                )
            s_dates = _universe_effective_dates(stock)
            if s_dates:
                s_min = min(s_dates.values())
                s_max = max(s_dates.values())
                if s_min != s_max and (s_min <= min_eval < s_max or s_min <= cutoff_date < s_max):
                    _add(
                        "conflicting_universe_effective_dates",
                        side,
                        symbol=sym,
                        universe_dates=s_dates,
                        min_eval_date=min_eval,
                        cutoff_date=cutoff_date,
                        reason="conflicting_stock_universe_effective_dates",
                    )
                    _add(
                        "post_hoc_universe_detected",
                        side,
                        symbol=sym,
                        universe_dates=s_dates,
                        min_eval_date=min_eval,
                        cutoff_date=cutoff_date,
                        reason="stock_universe_effective_date_after_eval_date",
                    )

        fin_by_sym = ds.get("financials_by_symbol")
        if isinstance(fin_by_sym, dict):
            for stock in ds.get("stocks", []):
                sym = str(stock.get("symbol") or "")
                bundle = fin_by_sym.get(sym)
                if not isinstance(bundle, dict):
                    _add(
                        "missing_financial_pit_evidence",
                        side,
                        symbol=sym,
                        missing_fields=["financials_by_symbol"],
                        reason="missing_symbol_financial_history",
                    )
                    continue
                for stmt_key in ("income", "balancesheet", "cashflow"):
                    for row in bundle.get(stmt_key, []):
                        dates = _row_disclosure_dates(row)
                        vis = max(dates.values()) if dates else None
                        rp = normalize_iso_date(row.get("report_period") or row.get("end_date"))
                        src = str(row.get("source_evidence") or "").strip()
                        missing_f = []
                        if not vis:
                            missing_f.append("ann_date/published_at")
                        if not rp:
                            missing_f.append("report_period")
                        if not src:
                            missing_f.append("source_evidence")
                        if missing_f:
                            _add(
                                "missing_financial_pit_evidence",
                                side,
                                symbol=sym,
                                statement=stmt_key,
                                report_period=rp,
                                missing_fields=missing_f,
                                reason="missing_financial_disclosure_evidence",
                            )
                            break
                        min_d = min(dates.values())
                        if min_d != vis and (min_d <= cutoff_date < vis or min_d <= max_eval < vis):
                            _add(
                                "conflicting_financial_disclosure_dates",
                                side,
                                symbol=sym,
                                statement=stmt_key,
                                report_period=rp,
                                disclosure_dates=dates,
                                cutoff_date=cutoff_date,
                                reason="conflicting_financial_disclosure_dates_across_cutoff",
                            )
                            _add(
                                "shared_future_financial_snapshot",
                                side,
                                symbol=sym,
                                statement=stmt_key,
                                report_period=rp,
                                disclosure_dates=dates,
                                cutoff_date=cutoff_date,
                                reason="conflicting_future_disclosure_date_shared",
                            )
                            break
                        if side == "slice" and vis > cutoff_date:
                            _add(
                                "shared_future_financial_snapshot",
                                side,
                                symbol=sym,
                                statement=stmt_key,
                                visible_date=vis,
                                cutoff_date=cutoff_date,
                                reason="post_cutoff_financial_present_in_slice",
                            )
                            break

                bmap = {str(b["date"]): b for b in bars_by_sym.get(sym, [])}
                for d in eval_dates:
                    bar_d = bmap.get(d)
                    if not bar_d:
                        continue
                    tcd = normalize_iso_date(bar_d.get("trade_cal_date") or bar_d.get("date"))
                    if tcd and tcd > d:
                        _add(
                            "shared_future_financial_snapshot",
                            side,
                            symbol=sym,
                            eval_date=d,
                            trade_cal_date=tcd,
                            reason="bar_trade_cal_date_after_eval_date",
                        )
                        break
                    snap = _build_pit_financial_snapshot(sym, d, bar_d, bundle)
                    if snap is None:
                        _add(
                            "missing_financial_pit_evidence",
                            side,
                            symbol=sym,
                            eval_date=d,
                            missing_fields=["disclosed_statements_or_market_cap_as_of_eval_date"],
                            reason="no_disclosed_financials_as_of_eval_date",
                        )
                        break
        else:
            for stock in ds.get("stocks", []):
                sym = str(stock.get("symbol") or "")
                snap = stock.get("snapshot") if isinstance(stock.get("snapshot"), dict) else {}
                tcd = normalize_iso_date(snap.get("trade_cal_date"))
                snap_dates = _row_disclosure_dates(snap)
                if not snap_dates and stock.get("ann_date"):
                    stock_ann = normalize_iso_date(stock.get("ann_date"))
                    if stock_ann:
                        snap_dates["ann_date"] = stock_ann
                ann = max(snap_dates.values()) if snap_dates else None
                fetched = normalize_iso_date(stock.get("fetched_at"))
                future_fields: dict[str, str] = {}
                if tcd and tcd > max_eval:
                    future_fields["trade_cal_date"] = tcd
                if ann and ann > max_eval:
                    future_fields["ann_date"] = ann
                if fetched and fetched > max_eval:
                    future_fields["fetched_at"] = fetched
                if future_fields:
                    _add(
                        "shared_future_financial_snapshot",
                        side,
                        symbol=sym,
                        cutoff_date=cutoff_date,
                        future_fields=future_fields,
                        reason="static_future_financial_snapshot_shared_across_slices",
                    )
                if not ann:
                    _add(
                        "missing_financial_pit_evidence",
                        side,
                        symbol=sym,
                        missing_fields=["ann_date", "published_at"],
                        reason="static_snapshot_missing_disclosure_timestamp",
                    )

    reason_codes = sorted({v["code"] for v in violations})
    counts: dict[str, int] = {}
    for v in violations:
        counts[v["code"]] = counts.get(v["code"], 0) + 1

    if "shared_future_financial_snapshot" in reason_codes or "conflicting_financial_disclosure_dates" in reason_codes:
        audit_status = "FAIL_LOOKAHEAD"
        audit_verdict = "SHARED_FUTURE_FINANCIALS_DETECTED"
    elif "post_hoc_universe_detected" in reason_codes or "conflicting_universe_effective_dates" in reason_codes:
        audit_status = "FAIL_LOOKAHEAD"
        audit_verdict = "POST_HOC_UNIVERSE_DETECTED"
    elif reason_codes:
        audit_status = "UNEVALUABLE"
        audit_verdict = "UNEVALUABLE_MISSING_PIT_EVIDENCE"
    else:
        audit_status = "PASS"
        audit_verdict = "PIT_EVIDENCE_VALID"

    missing_items = [
        v for v in violations if v["code"] in ("missing_financial_pit_evidence", "missing_universe_pit_evidence")
    ]
    return {
        "passed": audit_status == "PASS",
        "audit_status": audit_status,
        "audit_verdict": audit_verdict,
        "reason_codes": reason_codes,
        "violation_counts": counts,
        "violations_total": len(violations),
        "violations_sample": violations[:25],
        "missing_pit_items": missing_items[:25],
    }


def _classify_announcement_score(title: str) -> float:
    """Deterministic rule-based official announcement / morning-briefing signal delta (bounded)."""
    pos_kw = ("回购", "增持", "分红", "派息", "权益分派", "业绩预增", "业绩快报", "中标", "盈利")
    neg_kw = ("更正", "减持", "风险提示", "立案", "警示函", "监管函", "亏损", "下修", "诉讼", "质押")
    score = 0.0
    if any(k in title for k in pos_kw):
        score += 1.5
    if any(k in title for k in neg_kw):
        score -= 2.0
    return score


def _mean_std(vals: list[float]) -> tuple[float, float]:
    if not vals:
        return 0.0, 0.0
    mu = sum(vals) / float(len(vals))
    if len(vals) < 2:
        return mu, 0.0
    var = sum((x - mu) ** 2 for x in vals) / float(len(vals))
    return mu, math.sqrt(max(var, 0.0))


def _evaluate_panel(
    dataset: dict[str, Any],
    *,
    eval_dates: list[str],
    strategy: str,
    messages_on: bool,
    top_n: int,
    negative_control: str,
) -> tuple[dict[str, list[CrossSectionRow]], dict[str, Any]]:
    """
    Evaluate an existing A-share strategy across `eval_dates` preserving the full cross-section.
    Uses strictly PIT financial reconstruction when multi-period `financials_by_symbol` is present.
    """
    screener = ScreeningApplicationService()
    comb_params = CombinedRankingParams.from_env()
    tri_params = TripleCompositeParams.from_env()
    sub_weights = ThirdLensSubWeights.from_env()

    stocks = dataset["stocks"]
    bars_by_symbol: dict[str, list[dict[str, Any]]] = dataset["bars_by_symbol"]
    announcements: list[dict[str, Any]] = dataset["announcements"]
    fin_by_sym: dict[str, dict[str, list[dict[str, Any]]]] | None = dataset.get("financials_by_symbol")

    bar_map: dict[str, dict[str, dict[str, Any]]] = {}
    for stock in stocks:
        sym = stock["symbol"]
        bars = bars_by_symbol.get(sym, [])
        if bars:
            bar_map[sym] = {str(b["date"]): b for b in bars}

    anns_by_sym: dict[str, list[dict[str, Any]]] = {}
    for a in announcements:
        anns_by_sym.setdefault(str(a["symbol"]), []).append(a)

    all_dataset_dates = sorted({str(b["date"]) for bars in bars_by_symbol.values() for b in bars})
    panel_dates = eval_dates
    if negative_control == "full-sample-zscore":
        tail_dates = [d for d in all_dataset_dates if d > max(eval_dates)][::10]
        panel_dates = sorted(set(eval_dates) | set(tail_dates))

    raw_by_date: dict[str, list[dict[str, Any]]] = {}
    leaked_artifacts: list[dict[str, Any]] = []
    pit_periods_used: set[str] = set()

    for d in panel_dates:
        snaps: list[StockFinancialSnapshot] = []
        ind_map: dict[str, str] = {}
        name_map: dict[str, str] = {}
        trailing_momentum_map: dict[str, float] = {}

        for stock in stocks:
            sym = stock["symbol"]
            bmap = bar_map.get(sym)
            if not bmap or d not in bmap:
                continue
            bar_today = bmap[d]
            close_today = float(bar_today["close"])
            if close_today <= 0:
                continue

            past_bars = [b for b in bars_by_symbol[sym] if str(b["date"]) <= d]
            if len(past_bars) >= 21 and float(past_bars[-21]["close"]) > 0:
                trailing_momentum_map[sym] = (close_today / float(past_bars[-21]["close"])) - 1.0
            else:
                trailing_momentum_map[sym] = 0.0

            if isinstance(fin_by_sym, dict):
                snap = _build_pit_financial_snapshot(sym, d, bar_today, fin_by_sym.get(sym, {}))
                if snap is None:
                    continue
                if snap.financials_end_date:
                    pit_periods_used.add(str(snap.financials_end_date))
            else:
                base_snap = dict(stock.get("snapshot") or {})
                if bar_today.get("market_cap") is not None and float(bar_today["market_cap"]) > 0:
                    base_snap["market_cap"] = round(float(bar_today["market_cap"]), 4)
                else:
                    earliest_close = float(bars_by_symbol[sym][0]["close"])
                    base_mcap = float(base_snap["market_cap"])
                    base_snap["market_cap"] = round(base_mcap * (close_today / earliest_close), 4)
                base_snap["trade_cal_date"] = d.replace("-", "")
                snap = StockFinancialSnapshot.model_validate(base_snap)
                if snap.financials_end_date:
                    pit_periods_used.add(str(snap.financials_end_date))

            snaps.append(snap)
            ind_map[sym] = str(stock.get("industry") or "")
            name_map[sym] = str(stock.get("name") or sym)

        if not snaps:
            raw_by_date[d] = []
            continue

        screened = screener.screen(snaps, industry_by_symbol=ind_map, parallel=False)

        ey_by_ind: dict[str, list[float]] = {}
        mom_by_ind: dict[str, list[float]] = {}
        ey_by_sym: dict[str, float | None] = {}
        snap_by_sym = {s.symbol: s for s in snaps}

        for row in screened:
            sym = str(row["symbol"])
            ind_key = industry_bucket(ind_map.get(sym))
            s_obj = snap_by_sym[sym]
            ey = (
                earnings_yield_ratio(float(s_obj.net_income_ttm), float(s_obj.market_cap))
                if s_obj.net_income_ttm is not None
                else None
            )
            ey_by_sym[sym] = ey
            if ey is not None:
                ey_by_ind.setdefault(ind_key, []).append(ey)
            mom_by_ind.setdefault(ind_key, []).append(trailing_momentum_map.get(sym, 0.0))

        day_items: list[dict[str, Any]] = []
        for row in screened:
            sym = str(row["symbol"])
            g_score = float(row["graham"]["score"])
            b_score = float(row["buffett"]["score"])
            iq_dict = row.get("investment_quality") or {}
            iq_total = float(iq_dict.get("total_score") or 0.0)
            iq_decision = str(iq_dict.get("decision") or "insufficient_data")

            if strategy == "dual_lens_combined":
                raw_score = comb_params.weight_buffett * b_score + comb_params.weight_graham * g_score
                decision = "dual_pass" if raw_score >= 50.0 else "dual_watch"
            elif strategy == "triple_lens_cross_section":
                ind_key = industry_bucket(ind_map.get(sym))
                g_sample = mom_by_ind.get(ind_key, [])
                v_sample = ey_by_ind.get(ind_key, [])
                growth_pct = (
                    round(percentile_rank_0_100(g_sample, trailing_momentum_map.get(sym, 0.0)), 4)
                    if g_sample
                    else None
                )
                ey = ey_by_sym.get(sym)
                val_pct = round(percentile_rank_0_100(v_sample, ey), 4) if (ey is not None and v_sample) else None
                third_score, _ = combine_third_lens_subscores(
                    growth_pct, val_pct, sub_weights.weight_growth, sub_weights.weight_valuation
                )
                raw_score, _ = final_triple_linear(
                    b_score,
                    g_score,
                    third_score,
                    tri_params.weight_buffett,
                    tri_params.weight_graham,
                    tri_params.weight_third,
                )
                decision = "triple_pass" if raw_score >= 55.0 else "triple_watch"
            elif strategy == "investment_quality":
                raw_score = iq_total * 5.0 + 0.25 * b_score + 0.25 * g_score
                decision = iq_decision
            else:
                raise ValueError(f"Unsupported strategy: {strategy}")

            msg_adj = 0.0
            msg_count = 0
            if messages_on:
                sym_anns = anns_by_sym.get(sym, [])
                if negative_control == "post-cutoff-message":
                    window_anns = sym_anns
                    leaked_for_sym = [a for a in sym_anns if str(a["visible_date"]) > d]
                    if leaked_for_sym and d in eval_dates:
                        leaked_artifacts.append(
                            {
                                "eval_date": d,
                                "symbol": sym,
                                "leaked_count": len(leaked_for_sym),
                                "sample_leaked_announcement": {
                                    "announcement_id": leaked_for_sym[0]["announcement_id"],
                                    "visible_date": leaked_for_sym[0]["visible_date"],
                                    "title": leaked_for_sym[0]["title"],
                                },
                            }
                        )
                else:
                    window_anns = [a for a in sym_anns if str(a["visible_date"]) <= d]
                msg_count = len(window_anns)
                for a in window_anns:
                    msg_adj += _classify_announcement_score(str(a.get("title") or ""))
                msg_adj = max(-8.0, min(8.0, msg_adj))

            future_leak_delta = 0.0
            if negative_control == "future-return":
                future_bars = [b for b in bars_by_symbol[sym] if str(b["date"]) > d]
                if future_bars:
                    target_bar = future_bars[min(19, len(future_bars) - 1)]
                    today_close = float(bar_map[sym][d]["close"])
                    fwd_ret = (float(target_bar["close"]) / today_close) - 1.0
                    future_leak_delta = fwd_ret * 40.0
                    if d in eval_dates:
                        leaked_artifacts.append(
                            {
                                "eval_date": d,
                                "symbol": sym,
                                "future_bar_date": str(target_bar["date"]),
                                "fwd_ret": round(fwd_ret, 6),
                                "injected_score_delta": round(future_leak_delta, 4),
                            }
                        )

            final_score = round(raw_score + msg_adj + future_leak_delta, 6)
            day_items.append(
                {
                    "symbol": sym,
                    "name": name_map[sym],
                    "industry": ind_map[sym],
                    "raw_score": round(raw_score, 6),
                    "message_adjustment": round(msg_adj, 6),
                    "final_score": final_score,
                    "decision": decision,
                    "message_count": msg_count,
                }
            )
        raw_by_date[d] = day_items

    global_mu = 0.0
    global_sd = 1.0
    if negative_control == "full-sample-zscore":
        all_scores = [item["final_score"] for items in raw_by_date.values() for item in items]
        global_mu, global_sd = _mean_std(all_scores)

    results_by_date: dict[str, list[CrossSectionRow]] = {}
    for d in eval_dates:
        items = raw_by_date.get(d, [])
        scores = [it["final_score"] for it in items]
        if negative_control == "full-sample-zscore":
            mu, sd = global_mu, global_sd
        else:
            mu, sd = _mean_std(scores)

        ordered = sorted(items, key=lambda x: (-x["final_score"], x["symbol"]))
        rows: list[CrossSectionRow] = []
        for idx, it in enumerate(ordered, start=1):
            z = (it["final_score"] - mu) / sd if sd > 1e-12 else 0.0
            pct = percentile_rank_0_100(scores, it["final_score"])
            rows.append(
                CrossSectionRow(
                    symbol=it["symbol"],
                    name=it["name"],
                    industry=it["industry"],
                    raw_score=it["raw_score"],
                    message_adjustment=it["message_adjustment"],
                    final_score=it["final_score"],
                    z_score=round(z, 6),
                    pct_rank=round(pct, 6),
                    rank=idx,
                    selected=(idx <= top_n),
                    decision=it["decision"],
                    message_count=it["message_count"],
                )
            )
        results_by_date[d] = rows

    meta = {
        "panel_dates_used": len(panel_dates),
        "eval_dates_count": len(eval_dates),
        "financial_periods_used": sorted(pit_periods_used),
        "leaked_artifacts_sample": leaked_artifacts[:10],
        "leaked_artifacts_total": len(leaked_artifacts),
    }
    return results_by_date, meta


def compare_full_vs_slice(
    full_results: dict[str, list[CrossSectionRow]],
    slice_results: dict[str, list[CrossSectionRow]],
    *,
    tol: float = 1e-6,
) -> dict[str, Any]:
    """Compare full-sample vs truncated-slice cross-sections on every evaluation date d <= cutoff_date."""
    date_reports: list[dict[str, Any]] = []
    total_drifted_symbols = 0
    max_score_diff_overall = 0.0
    max_zscore_diff_overall = 0.0
    max_pct_rank_diff_overall = 0.0
    total_rank_changes = 0
    total_selection_diffs = 0
    drift_examples: list[dict[str, Any]] = []

    for d in sorted(full_results.keys()):
        f_rows = full_results[d]
        s_rows = slice_results.get(d, [])
        f_map = {r.symbol: r for r in f_rows}
        s_map = {r.symbol: r for r in s_rows}

        f_syms = set(f_map.keys())
        s_syms = set(s_map.keys())
        universe_only_full = sorted(f_syms - s_syms)
        universe_only_slice = sorted(s_syms - f_syms)

        f_top = [r.symbol for r in f_rows if r.selected]
        s_top = [r.symbol for r in s_rows if r.selected]
        selection_diff = sorted(set(f_top) ^ set(s_top))

        day_max_score_diff = 0.0
        day_max_z_diff = 0.0
        day_max_pct_diff = 0.0
        day_rank_changes = 0
        day_drifted_syms = 0

        for sym in sorted(f_syms & s_syms):
            fr = f_map[sym]
            sr = s_map[sym]
            sd = abs(fr.final_score - sr.final_score)
            zd = abs(fr.z_score - sr.z_score)
            pd = abs(fr.pct_rank - sr.pct_rank)
            rd = abs(fr.rank - sr.rank)
            dec_diff = fr.decision != sr.decision
            if sd > tol or zd > tol or pd > tol or rd > 0 or dec_diff:
                day_drifted_syms += 1
                if len(drift_examples) < 15:
                    drift_examples.append(
                        {
                            "eval_date": d,
                            "symbol": sym,
                            "name": fr.name,
                            "full_score": fr.final_score,
                            "slice_score": sr.final_score,
                            "score_diff": round(fr.final_score - sr.final_score, 6),
                            "full_zscore": fr.z_score,
                            "slice_zscore": sr.z_score,
                            "zscore_diff": round(fr.z_score - sr.z_score, 6),
                            "full_rank": fr.rank,
                            "slice_rank": sr.rank,
                            "rank_delta": fr.rank - sr.rank,
                            "full_selected": fr.selected,
                            "slice_selected": sr.selected,
                            "full_msg_count": fr.message_count,
                            "slice_msg_count": sr.message_count,
                        }
                    )
            day_max_score_diff = max(day_max_score_diff, sd)
            day_max_z_diff = max(day_max_z_diff, zd)
            day_max_pct_diff = max(day_max_pct_diff, pd)
            if rd > 0:
                day_rank_changes += 1

        total_drifted_symbols += day_drifted_syms
        max_score_diff_overall = max(max_score_diff_overall, day_max_score_diff)
        max_zscore_diff_overall = max(max_zscore_diff_overall, day_max_z_diff)
        max_pct_rank_diff_overall = max(max_pct_rank_diff_overall, day_max_pct_diff)
        total_rank_changes += day_rank_changes
        total_selection_diffs += len(selection_diff)

        date_reports.append(
            {
                "eval_date": d,
                "cross_section_size_full": len(f_rows),
                "cross_section_size_slice": len(s_rows),
                "universe_only_full": universe_only_full,
                "universe_only_slice": universe_only_slice,
                "top_n_full": f_top,
                "top_n_slice": s_top,
                "selection_diff_symbols": selection_diff,
                "drifted_symbols_count": day_drifted_syms,
                "rank_changes_count": day_rank_changes,
                "max_score_diff": round(day_max_score_diff, 6),
                "max_zscore_diff": round(day_max_z_diff, 6),
                "max_pct_rank_diff": round(day_max_pct_diff, 6),
                "date_pass": (
                    not universe_only_full
                    and not universe_only_slice
                    and not selection_diff
                    and day_drifted_syms == 0
                ),
            }
        )

    lookahead_detected = any(not dr["date_pass"] for dr in date_reports)
    return {
        "verdict": "LOOKAHEAD_DETECTED" if lookahead_detected else "PASS",
        "lookahead_detected": lookahead_detected,
        "dates_checked": len(date_reports),
        "total_drifted_symbol_dates": total_drifted_symbols,
        "total_rank_changes": total_rank_changes,
        "total_selection_diffs": total_selection_diffs,
        "max_score_diff": round(max_score_diff_overall, 6),
        "max_zscore_diff": round(max_zscore_diff_overall, 6),
        "max_pct_rank_diff": round(max_pct_rank_diff_overall, 6),
        "drift_examples": drift_examples,
        "per_date": date_reports,
    }


def _select_eval_dates(dataset: dict[str, Any], cutoff_date: str, explicit_dates: str | None) -> list[str]:
    if explicit_dates:
        ds = sorted({x.strip() for x in explicit_dates.split(",") if x.strip()})
        bad = [d for d in ds if d > cutoff_date]
        if bad:
            raise ValueError(f"eval_dates must be <= cutoff_date ({cutoff_date}), got {bad}")
        return ds

    date_counts: dict[str, int] = {}
    total_syms = len(dataset["bars_by_symbol"])
    for bars in dataset["bars_by_symbol"].values():
        for b in bars:
            dt = str(b["date"])
            if dt <= cutoff_date:
                date_counts[dt] = date_counts.get(dt, 0) + 1
    eligible = sorted(d for d, cnt in date_counts.items() if cnt >= max(5, int(total_syms * 0.75)))
    warmed = eligible[25:] if len(eligible) > 30 else eligible
    if len(warmed) <= 6:
        return warmed
    step = max(1, (len(warmed) - 1) // 5)
    picked = [warmed[i] for i in range(0, len(warmed), step)][:5]
    if warmed[-1] not in picked:
        picked.append(warmed[-1])
    return sorted(picked)


def run_a_share_slice_check(
    full_data: dict[str, Any],
    *,
    strategy: str = "triple_lens_cross_section",
    messages_on: bool = False,
    cutoff_date: str = "2026-07-31",
    explicit_eval_dates: str | None = None,
    top_n: int = 10,
    negative_control: str = "none",
) -> dict[str, Any]:
    """Execute full upfront PIT Evidence Audit + full-vs-slice cross-section comparison."""
    t0 = time.perf_counter()
    working_full = _apply_pit_negative_control(full_data, negative_control, cutoff_date)
    slice_data = _truncate_dataset(working_full, cutoff_date)
    eval_dates = _select_eval_dates(slice_data, cutoff_date, explicit_eval_dates)
    if not eval_dates:
        raise ValueError(f"No eligible evaluation dates <= {cutoff_date}")

    pit_audit = audit_pit_evidence(
        working_full,
        slice_data,
        eval_dates=eval_dates,
        cutoff_date=cutoff_date,
    )

    all_full_dates = sorted({str(b["date"]) for bars in working_full["bars_by_symbol"].values() for b in bars})
    post_cutoff_dates_count = sum(1 for d in all_full_dates if d > cutoff_date)
    post_cutoff_anns_count = sum(1 for a in working_full["announcements"] if str(a["visible_date"]) > cutoff_date)
    fin_by_sym = working_full.get("financials_by_symbol")
    post_cutoff_fs_rows = 0
    if isinstance(fin_by_sym, dict):
        for bundle in fin_by_sym.values():
            for stmt_key in ("income", "balancesheet", "cashflow"):
                post_cutoff_fs_rows += sum(
                    1
                    for r in bundle.get(stmt_key, [])
                    if (_row_visible_date(r) is not None and _row_visible_date(r) > cutoff_date)
                )

    full_meta: dict[str, Any] | None = None
    slice_meta: dict[str, Any] | None = None
    comparison: dict[str, Any] | None = None

    if pit_audit["audit_status"] != "UNEVALUABLE":
        full_res, full_meta = _evaluate_panel(
            working_full,
            eval_dates=eval_dates,
            strategy=strategy,
            messages_on=messages_on,
            top_n=top_n,
            negative_control=negative_control,
        )
        slice_res, slice_meta = _evaluate_panel(
            slice_data,
            eval_dates=eval_dates,
            strategy=strategy,
            messages_on=messages_on,
            top_n=top_n,
            negative_control=negative_control,
        )
        comparison = compare_full_vs_slice(full_res, slice_res)

    if pit_audit["audit_status"] == "UNEVALUABLE":
        status = "UNEVALUABLE"
        verdict = pit_audit["audit_verdict"]
        lookahead_detected = False
        unevaluable = True
    elif pit_audit["audit_status"] == "FAIL_LOOKAHEAD":
        status = "FAIL_LOOKAHEAD"
        verdict = pit_audit["audit_verdict"]
        lookahead_detected = True
        unevaluable = False
    elif comparison is not None and comparison["lookahead_detected"]:
        status = "FAIL_LOOKAHEAD"
        verdict = "LOOKAHEAD_DETECTED"
        lookahead_detected = True
        unevaluable = False
    else:
        status = "PASS"
        verdict = "PASS"
        lookahead_detected = False
        unevaluable = False

    elapsed = round(time.perf_counter() - t0, 4)
    return {
        "tool": "a_share_slice_lookahead",
        "executed_at_utc": datetime.now(timezone.utc).isoformat(),
        "snapshot_dir": working_full["snapshot_dir"],
        "schema_version": working_full.get("schema_version"),
        "verified_hashes": working_full["verified_hashes"],
        "status": status,
        "verdict": verdict,
        "lookahead_detected": lookahead_detected,
        "unevaluable": unevaluable,
        "config": {
            "strategy": strategy,
            "messages": "on" if messages_on else "off",
            "cutoff_date": cutoff_date,
            "eval_dates": eval_dates,
            "top_n": top_n,
            "negative_control": negative_control,
            "cross_section_preserved": True,
        },
        "data_horizon": {
            "universe_stocks": len(working_full["stocks"]),
            "full_date_min": all_full_dates[0] if all_full_dates else None,
            "full_date_max": all_full_dates[-1] if all_full_dates else None,
            "post_cutoff_trading_days": post_cutoff_dates_count,
            "post_cutoff_financial_rows": post_cutoff_fs_rows,
            "total_announcements": len(working_full["announcements"]),
            "post_cutoff_announcements": post_cutoff_anns_count,
        },
        "pit_audit": pit_audit,
        "full_run_meta": full_meta,
        "slice_run_meta": slice_meta,
        "comparison": comparison,
        "elapsed_seconds": elapsed,
    }


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="A-Share Strategy Full-Sample vs Cutoff-Date Slice Lookahead Detector (Cross-Section Preserved + PIT Gate)."
    )
    p.add_argument(
        "--snapshot-dir",
        type=Path,
        default=Path(os.environ.get("ASHARE_PIT_SNAPSHOT_DIR", "./snapshots/a_share_cross_section_pit")),
        help="Read-only A-share cross-section snapshot directory",
    )
    p.add_argument("--strategy", choices=STRATEGIES, default="triple_lens_cross_section")
    p.add_argument("--messages", choices=("on", "off"), default="off")
    p.add_argument("--cutoff-date", type=str, default="2026-07-31", help="Cutoff date YYYY-MM-DD")
    p.add_argument("--eval-dates", type=str, default=None, help="Optional comma-separated YYYY-MM-DD <= cutoff-date")
    p.add_argument("--top-n", type=int, default=10, help="Top-N candidate selection size")
    p.add_argument("--negative-control", choices=NEGATIVE_CONTROLS, default="none")
    p.add_argument("--report-json", type=Path, default=None)
    p.add_argument(
        "--expect-lookahead",
        action="store_true",
        help="Exit 0 when lookahead is detected (LOOKAHEAD_DETECTED / SHARED_FUTURE_FINANCIALS_DETECTED / POST_HOC_UNIVERSE_DETECTED)",
    )
    p.add_argument(
        "--expect-unevaluable",
        action="store_true",
        help="Exit 0 when status is UNEVALUABLE (missing financial or universe PIT evidence)",
    )
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    full_data = load_readonly_snapshot(args.snapshot_dir)
    report = run_a_share_slice_check(
        full_data,
        strategy=args.strategy,
        messages_on=(args.messages == "on"),
        cutoff_date=args.cutoff_date,
        explicit_eval_dates=args.eval_dates,
        top_n=args.top_n,
        negative_control=args.negative_control,
    )

    if args.report_json is not None:
        args.report_json.parent.mkdir(parents=True, exist_ok=True)
        args.report_json.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    comp = report["comparison"]
    summary = {
        "status": report["status"],
        "verdict": report["verdict"],
        "lookahead_detected": report["lookahead_detected"],
        "unevaluable": report["unevaluable"],
        "strategy": args.strategy,
        "messages": args.messages,
        "negative_control": args.negative_control,
        "cutoff_date": args.cutoff_date,
        "eval_dates": report["config"]["eval_dates"],
        "universe_stocks": report["data_horizon"]["universe_stocks"],
        "post_cutoff_trading_days": report["data_horizon"]["post_cutoff_trading_days"],
        "post_cutoff_financial_rows": report["data_horizon"]["post_cutoff_financial_rows"],
        "post_cutoff_announcements": report["data_horizon"]["post_cutoff_announcements"],
        "pit_audit_verdict": report["pit_audit"]["audit_verdict"],
        "pit_audit_reason_codes": report["pit_audit"]["reason_codes"],
        "pit_audit_violation_counts": report["pit_audit"]["violation_counts"],
        "financial_periods_used": (
            report["full_run_meta"]["financial_periods_used"] if report["full_run_meta"] else []
        ),
        "total_drifted_symbol_dates": comp["total_drifted_symbol_dates"] if comp else None,
        "total_rank_changes": comp["total_rank_changes"] if comp else None,
        "total_selection_diffs": comp["total_selection_diffs"] if comp else None,
        "max_score_diff": comp["max_score_diff"] if comp else None,
        "max_zscore_diff": comp["max_zscore_diff"] if comp else None,
        "max_pct_rank_diff": comp["max_pct_rank_diff"] if comp else None,
        "drift_examples_preview": comp["drift_examples"][:3] if comp else [],
        "report_json": str(args.report_json) if args.report_json else None,
        "elapsed_seconds": report["elapsed_seconds"],
    }
    print(json.dumps(summary, ensure_ascii=False, indent=2))

    if args.expect_unevaluable:
        return 0 if report["unevaluable"] else 2
    if args.expect_lookahead:
        return 0 if report["lookahead_detected"] else 2
    return 0 if report["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
