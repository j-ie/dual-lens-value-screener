"""Pytest suite for A-Share Full-Sample vs Cutoff-Date Slice Lookahead Checker + PIT Evidence Gate."""
from __future__ import annotations

import copy
import hashlib
import json
import os
from pathlib import Path
from typing import Callable

import pytest

from eval_tools.a_share_slice.a_share_slice_lookahead import (
    _apply_pit_negative_control,
    _build_pit_financial_snapshot,
    _evaluate_panel,
    _mean_std,
    _row_disclosure_dates,
    _row_visible_date,
    _select_eval_dates,
    _truncate_dataset,
    _universe_effective_dates,
    audit_pit_evidence,
    load_readonly_snapshot,
    main,
    normalize_iso_date,
    run_a_share_slice_check,
)


def _write_manifest(root: Path, files: list[str]) -> None:
    manifest_files = {}
    for fname in files:
        fpath = root / fname
        manifest_files[fname] = {"sha256": hashlib.sha256(fpath.read_bytes()).hexdigest()}
    (root / "manifest.json").write_text(json.dumps({"files": manifest_files}, indent=2), encoding="utf-8")


def _build_synthetic_pit_snapshot(root: Path) -> Path:
    """Create a minimal self-contained PIT v2 snapshot pack (zero third-party data)."""
    root.mkdir(parents=True, exist_ok=True)
    symbols = [
        ("600001.SH", "Alpha Bank", "银行"),
        ("600002.SH", "Beta Mfg", "家用电器"),
        ("600003.SH", "Gamma Tech", "软件服务"),
        ("000004.SZ", "Delta Consumer", "白酒"),
        ("000005.SZ", "Epsilon Energy", "电力"),
        ("300006.SZ", "Zeta Med", "医疗保健"),
    ]
    stocks = [
        {
            "symbol": sym,
            "name": name,
            "industry": ind,
            "market": "主板",
            "exchange": "SSE" if sym.endswith(".SH") else "SZSE",
            "list_date": "2010-01-04",
            "delist_date": None,
            "list_status": "L",
            "membership_as_of": "2025-12-31",
            "effective_date": "2025-12-31",
            "evidence_type": "historical_index_constituents",
        }
        for sym, name, ind in symbols
    ]
    universe = {
        "schema_version": "a_share_pit_v2",
        "captured_at_utc": "2026-11-29T00:00:00+00:00",
        "universe_evidence": {
            "evidence_type": "historical_index_constituents",
            "membership_as_of": "2025-12-31",
            "effective_date": "2025-12-31",
            "selection_rule": "synthetic_pit_test_fixture",
        },
        "stocks": stocks,
    }
    financials: dict[str, dict[str, list[dict[str, object]]]] = {}
    periods = [
        ("2024-09-30", "20240930", "2024-10-28", 0.72),
        ("2024-12-31", "20241231", "2025-03-28", 1.0),
        ("2025-03-31", "20250331", "2025-04-25", 0.25),
        ("2025-06-30", "20250630", "2025-08-22", 0.52),
        ("2025-09-30", "20250930", "2025-10-28", 0.78),
        ("2025-12-31", "20251231", "2026-03-26", 1.08),
        ("2026-03-31", "20260331", "2026-04-24", 0.28),
        ("2026-06-30", "20260630", "2026-08-21", 0.56),
        ("2026-09-30", "20260930", "2026-10-29", 0.84),
    ]
    for idx, (sym, _, _) in enumerate(symbols, start=1):
        scale = float(idx) * 1e9
        inc_rows, bal_rows, cf_rows = [], [], []
        for rp, ed, ann, mult in periods:
            common = {
                "symbol": sym,
                "report_period": rp,
                "end_date": ed,
                "ann_date": ann,
                "f_ann_date": ann,
                "published_at": ann,
                "report_type": "1",
                "source_evidence": "synthetic:pit_fixture",
            }
            inc_rows.append(
                {**common, "n_income_attr_p": round(scale * 0.15 * mult, 2), "total_revenue": round(scale * mult, 2)}
            )
            bal_rows.append(
                {
                    **common,
                    "total_cur_assets": round(scale * 0.9, 2),
                    "total_cur_liab": round(scale * 0.4, 2),
                    "total_liab": round(scale * 0.7, 2),
                    "total_hldr_eqy_exc_min_int": round(scale * 1.2, 2),
                    "interest_bearing_debt": round(scale * 0.2, 2),
                }
            )
            cf_rows.append({**common, "n_cashflow_act": round(scale * 0.18 * mult, 2)})
        financials[sym] = {"income": inc_rows, "balancesheet": bal_rows, "cashflow": cf_rows}

    trading_dates = (
        [f"2026-01-{d:02d}" for d in range(5, 29)]
        + [f"2026-02-{d:02d}" for d in range(2, 27)]
        + [f"2026-03-{d:02d}" for d in range(2, 27)]
        + [f"2026-04-{d:02d}" for d in range(2, 28)]
        + [f"2026-05-{d:02d}" for d in range(6, 29)]
        + [f"2026-06-{d:02d}" for d in range(2, 29)]
        + [f"2026-07-{d:02d}" for d in range(2, 32)]
        + [f"2026-08-{d:02d}" for d in range(3, 28)]
        + [f"2026-09-{d:02d}" for d in range(2, 28)]
        + [f"2026-10-{d:02d}" for d in range(9, 28)]
    )
    bars_by_symbol = {}
    for idx, (sym, _, _) in enumerate(symbols, start=1):
        rows = []
        for t, dt in enumerate(trading_dates):
            px = round(10.0 + idx * 2.5 + 0.04 * t + (0.4 if (t + idx) % 5 == 0 else -0.2), 4)
            rows.append(
                {
                    "date": dt,
                    "trade_cal_date": dt.replace("-", ""),
                    "close": px,
                    "market_cap": round(px * 1e8 * idx, 2),
                    "dv_ratio": 2.5,
                    "dv_ttm": 2.6,
                }
            )
        bars_by_symbol[sym] = rows

    anns = []
    for idx, (sym, name, _) in enumerate(symbols, start=1):
        anns.append(
            {
                "announcement_id": f"pre-{idx}",
                "symbol": sym,
                "sec_name": name,
                "title": "关于回购与分红派息的公告",
                "visible_date": "2026-05-15",
            }
        )
        anns.append(
            {
                "announcement_id": f"post-{idx}",
                "symbol": sym,
                "sec_name": name,
                "title": "关于业绩预增与回购增持的重大公告" if idx % 2 == 1 else "关于立案警示函与亏损下修的风险提示公告",
                "visible_date": "2026-09-10",
            }
        )

    (root / "universe_pit.json").write_text(json.dumps(universe), encoding="utf-8")
    (root / "financial_statements_pit.json").write_text(
        json.dumps({"financials_by_symbol": financials}), encoding="utf-8"
    )
    (root / "daily_bars.json").write_text(json.dumps({"bars_by_symbol": bars_by_symbol}), encoding="utf-8")
    (root / "cninfo_announcements.json").write_text(json.dumps({"announcements": anns}), encoding="utf-8")
    _write_manifest(
        root,
        ["universe_pit.json", "financial_statements_pit.json", "daily_bars.json", "cninfo_announcements.json"],
    )
    return root


def _build_synthetic_legacy_snapshot(root: Path) -> Path:
    """Create a minimal synthetic legacy v1 static October snapshot (simulating the round-1 bug)."""
    pit_dir = _build_synthetic_pit_snapshot(root / "_pit_base")
    pit = load_readonly_snapshot(pit_dir)
    legacy_dir = root / "legacy_oct"
    legacy_dir.mkdir(parents=True, exist_ok=True)
    legacy_stocks = []
    for st in pit["stocks"]:
        sym = st["symbol"]
        snap_obj = _build_pit_financial_snapshot(
            sym, "2026-10-23", pit["bars_by_symbol"][sym][-1], pit["financials_by_symbol"][sym]
        )
        assert snap_obj is not None
        snap_dict = snap_obj.model_dump()
        snap_dict["trade_cal_date"] = "20261023"
        snap_dict["financials_end_date"] = "20260630"
        legacy_stocks.append(
            {
                "symbol": sym,
                "name": st["name"],
                "industry": st["industry"],
                "list_date": st["list_date"],
                "fetched_at": "2026-10-24T08:00:00",
                "snapshot": snap_dict,
            }
        )
    # Strip market_cap from bars to also cover legacy earliest-bar market_cap scaling branch
    legacy_bars = {
        sym: [{"date": b["date"], "close": b["close"]} for b in rows] for sym, rows in pit["bars_by_symbol"].items()
    }
    (legacy_dir / "universe_snapshots.json").write_text(
        json.dumps({"captured_at_utc": "2026-11-29T04:47:50+00:00", "stocks": legacy_stocks}),
        encoding="utf-8",
    )
    (legacy_dir / "daily_bars.json").write_text(json.dumps({"bars_by_symbol": legacy_bars}), encoding="utf-8")
    (legacy_dir / "cninfo_announcements.json").write_text(
        json.dumps({"announcements": pit["announcements"]}), encoding="utf-8"
    )
    _write_manifest(legacy_dir, ["universe_snapshots.json", "daily_bars.json", "cninfo_announcements.json"])
    return legacy_dir


def _resolve_snapshot_dir(env_var: str, fallback_builder: Callable[[Path], Path], tmp_path: Path) -> Path:
    raw = os.environ.get(env_var, "").strip()
    if raw and Path(raw).exists():
        return Path(raw)
    return fallback_builder(tmp_path / env_var.lower())


@pytest.mark.parametrize(
    ("strategy", "messages_on"),
    [
        ("dual_lens_combined", False),
        ("dual_lens_combined", True),
        ("triple_lens_cross_section", False),
        ("triple_lens_cross_section", True),
        ("investment_quality", False),
        ("investment_quality", True),
    ],
)
def test_clean_a_share_strategies_pass_pit_audit_and_have_zero_slice_drift(
    strategy: str, messages_on: bool, tmp_path: Path
) -> None:
    snap_dir = _resolve_snapshot_dir("ASHARE_PIT_SNAPSHOT_DIR", _build_synthetic_pit_snapshot, tmp_path)
    full_data = load_readonly_snapshot(snap_dir)
    report = run_a_share_slice_check(
        full_data,
        strategy=strategy,
        messages_on=messages_on,
        cutoff_date="2026-07-31",
        top_n=10,
        negative_control="none",
    )
    assert report["status"] == "PASS"
    assert report["verdict"] == "PASS"
    assert report["lookahead_detected"] is False
    assert report["unevaluable"] is False
    assert report["pit_audit"]["passed"] is True
    assert report["pit_audit"]["audit_verdict"] == "PIT_EVIDENCE_VALID"
    assert report["data_horizon"]["post_cutoff_financial_rows"] > 0
    assert report["data_horizon"]["post_cutoff_trading_days"] > 0
    assert report["data_horizon"]["post_cutoff_announcements"] > 0
    assert "20260930" not in report["full_run_meta"]["financial_periods_used"]
    assert report["full_run_meta"]["financial_periods_used"] == report["slice_run_meta"]["financial_periods_used"]
    comp = report["comparison"]
    assert comp["verdict"] == "PASS"
    assert comp["total_drifted_symbol_dates"] == 0
    assert comp["total_rank_changes"] == 0
    assert comp["total_selection_diffs"] == 0


def test_self_contained_synthetic_fixtures_without_env_vars(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Verify tests run completely self-contained without external snapshot env vars."""
    monkeypatch.delenv("ASHARE_PIT_SNAPSHOT_DIR", raising=False)
    monkeypatch.delenv("ASHARE_LEGACY_SNAPSHOT_DIR", raising=False)
    pit_dir = _resolve_snapshot_dir("ASHARE_PIT_SNAPSHOT_DIR", _build_synthetic_pit_snapshot, tmp_path)
    leg_dir = _resolve_snapshot_dir("ASHARE_LEGACY_SNAPSHOT_DIR", _build_synthetic_legacy_snapshot, tmp_path)
    rep_clean = run_a_share_slice_check(load_readonly_snapshot(pit_dir), cutoff_date="2026-07-31")
    assert rep_clean["status"] == "PASS"
    rep_leg = run_a_share_slice_check(load_readonly_snapshot(leg_dir), cutoff_date="2026-07-31")
    assert rep_leg["status"] == "FAIL_LOOKAHEAD"
    assert rep_leg["verdict"] == "SHARED_FUTURE_FINANCIALS_DETECTED"


@pytest.mark.parametrize(
    ("neg_ctrl", "messages_on"),
    [
        ("future-return", False),
        ("post-cutoff-message", True),
        ("full-sample-zscore", False),
    ],
)
def test_existing_negative_controls_trigger_lookahead_detected(
    neg_ctrl: str, messages_on: bool, tmp_path: Path
) -> None:
    snap_dir = _resolve_snapshot_dir("ASHARE_PIT_SNAPSHOT_DIR", _build_synthetic_pit_snapshot, tmp_path)
    full_data = load_readonly_snapshot(snap_dir)
    report = run_a_share_slice_check(
        full_data,
        strategy="triple_lens_cross_section",
        messages_on=messages_on,
        cutoff_date="2026-07-31",
        top_n=10,
        negative_control=neg_ctrl,
    )
    assert report["status"] == "FAIL_LOOKAHEAD"
    assert report["verdict"] == "LOOKAHEAD_DETECTED"
    assert report["lookahead_detected"] is True
    assert report["comparison"]["total_drifted_symbol_dates"] > 0


def test_negative_control_shared_future_financials_caught_even_with_zero_drift(tmp_path: Path) -> None:
    snap_dir = _resolve_snapshot_dir("ASHARE_PIT_SNAPSHOT_DIR", _build_synthetic_pit_snapshot, tmp_path)
    full_data = load_readonly_snapshot(snap_dir)
    report = run_a_share_slice_check(
        full_data,
        strategy="triple_lens_cross_section",
        messages_on=False,
        cutoff_date="2026-07-31",
        top_n=10,
        negative_control="shared-future-financials",
    )
    assert report["status"] == "FAIL_LOOKAHEAD"
    assert report["verdict"] == "SHARED_FUTURE_FINANCIALS_DETECTED"
    assert report["lookahead_detected"] is True
    assert report["unevaluable"] is False
    assert "shared_future_financial_snapshot" in report["pit_audit"]["reason_codes"]
    assert report["comparison"]["max_score_diff"] == 0.0
    assert report["comparison"]["total_drifted_symbol_dates"] == 0


def test_negative_control_post_hoc_universe_caught_even_with_zero_drift(tmp_path: Path) -> None:
    snap_dir = _resolve_snapshot_dir("ASHARE_PIT_SNAPSHOT_DIR", _build_synthetic_pit_snapshot, tmp_path)
    full_data = load_readonly_snapshot(snap_dir)
    report = run_a_share_slice_check(
        full_data,
        strategy="triple_lens_cross_section",
        messages_on=False,
        cutoff_date="2026-07-31",
        top_n=10,
        negative_control="post-hoc-universe",
    )
    assert report["status"] == "FAIL_LOOKAHEAD"
    assert report["verdict"] == "POST_HOC_UNIVERSE_DETECTED"
    assert report["lookahead_detected"] is True
    assert report["unevaluable"] is False
    assert "post_hoc_universe_detected" in report["pit_audit"]["reason_codes"]
    assert report["comparison"]["max_score_diff"] == 0.0
    assert report["comparison"]["total_drifted_symbol_dates"] == 0


def test_negative_control_conflicting_disclosure_date_excluded_and_caught(tmp_path: Path) -> None:
    """Verify published_at=July + f_ann_date=Oct is excluded from July TTM AND caught by PIT audit."""
    assert _row_disclosure_dates({"published_at": "2026-07-15", "f_ann_date": "2026-10-28"}) == {
        "published_at": "2026-07-15",
        "f_ann_date": "2026-10-28",
    }
    assert _row_visible_date({"published_at": "2026-07-15", "f_ann_date": "2026-10-28"}) == "2026-10-28"

    snap_dir = _resolve_snapshot_dir("ASHARE_PIT_SNAPSHOT_DIR", _build_synthetic_pit_snapshot, tmp_path)
    full_data = load_readonly_snapshot(snap_dir)
    sym0 = full_data["stocks"][0]["symbol"]
    bar_july = [b for b in full_data["bars_by_symbol"][sym0] if b["date"] <= "2026-07-31"][-1]
    base_snap = _build_pit_financial_snapshot(sym0, "2026-07-31", bar_july, full_data["financials_by_symbol"][sym0])
    mutated = _apply_pit_negative_control(full_data, "conflicting-disclosure-date", "2026-07-31")
    conflict_snap = _build_pit_financial_snapshot(sym0, "2026-07-31", bar_july, mutated["financials_by_symbol"][sym0])
    # Conservative max(published_at, ann_date, f_ann_date) ensures the conflicting Oct row NEVER leaks into July TTM!
    assert conflict_snap == base_snap

    report = run_a_share_slice_check(
        full_data,
        strategy="triple_lens_cross_section",
        messages_on=False,
        cutoff_date="2026-07-31",
        top_n=10,
        negative_control="conflicting-disclosure-date",
    )
    assert report["status"] == "FAIL_LOOKAHEAD"
    assert report["verdict"] == "SHARED_FUTURE_FINANCIALS_DETECTED"
    assert report["lookahead_detected"] is True
    assert "conflicting_financial_disclosure_dates" in report["pit_audit"]["reason_codes"]
    assert "shared_future_financial_snapshot" in report["pit_audit"]["reason_codes"]
    assert "20260930" not in report["full_run_meta"]["financial_periods_used"]
    assert report["comparison"]["max_score_diff"] == 0.0


def test_negative_control_conflicting_universe_effective_date_caught(tmp_path: Path) -> None:
    """Verify membership_as_of=prior-year + effective_date=Oct is caught as POST_HOC_UNIVERSE_DETECTED."""
    assert _universe_effective_dates({"membership_as_of": "2025-12-31", "effective_date": "2026-10-23"}) == {
        "membership_as_of": "2025-12-31",
        "effective_date": "2026-10-23",
    }
    snap_dir = _resolve_snapshot_dir("ASHARE_PIT_SNAPSHOT_DIR", _build_synthetic_pit_snapshot, tmp_path)
    full_data = load_readonly_snapshot(snap_dir)
    report = run_a_share_slice_check(
        full_data,
        strategy="triple_lens_cross_section",
        messages_on=False,
        cutoff_date="2026-07-31",
        top_n=10,
        negative_control="conflicting-universe-effective-date",
    )
    assert report["status"] == "FAIL_LOOKAHEAD"
    assert report["verdict"] == "POST_HOC_UNIVERSE_DETECTED"
    assert report["lookahead_detected"] is True
    assert "conflicting_universe_effective_dates" in report["pit_audit"]["reason_codes"]
    assert "post_hoc_universe_detected" in report["pit_audit"]["reason_codes"]
    assert report["comparison"]["max_score_diff"] == 0.0


def test_negative_control_missing_pit_evidence_returns_unevaluable(tmp_path: Path) -> None:
    snap_dir = _resolve_snapshot_dir("ASHARE_PIT_SNAPSHOT_DIR", _build_synthetic_pit_snapshot, tmp_path)
    full_data = load_readonly_snapshot(snap_dir)
    report = run_a_share_slice_check(
        full_data,
        strategy="triple_lens_cross_section",
        messages_on=False,
        cutoff_date="2026-07-31",
        top_n=10,
        negative_control="missing-pit-evidence",
    )
    assert report["status"] == "UNEVALUABLE"
    assert report["verdict"] == "UNEVALUABLE_MISSING_PIT_EVIDENCE"
    assert report["unevaluable"] is True
    assert report["lookahead_detected"] is False
    assert "missing_financial_pit_evidence" in report["pit_audit"]["reason_codes"]
    assert "missing_universe_pit_evidence" in report["pit_audit"]["reason_codes"]
    assert len(report["pit_audit"]["missing_pit_items"]) > 0
    assert report["comparison"] is None


def test_regression_legacy_october_static_snapshot_is_rejected_at_july_cutoff(tmp_path: Path) -> None:
    """Direct regression test: round-1 Oct 2026 static snapshot MUST NOT pass at cutoff=2026-07-31."""
    legacy_dir = _resolve_snapshot_dir("ASHARE_LEGACY_SNAPSHOT_DIR", _build_synthetic_legacy_snapshot, tmp_path)
    legacy_data = load_readonly_snapshot(legacy_dir)
    assert legacy_data["schema_version"] == "legacy_static_v1"
    report = run_a_share_slice_check(
        legacy_data,
        strategy="triple_lens_cross_section",
        messages_on=False,
        cutoff_date="2026-07-31",
        top_n=10,
        negative_control="none",
    )
    assert report["status"] == "FAIL_LOOKAHEAD"
    assert report["verdict"] == "SHARED_FUTURE_FINANCIALS_DETECTED"
    assert report["lookahead_detected"] is True
    codes = set(report["pit_audit"]["reason_codes"])
    assert "shared_future_financial_snapshot" in codes
    assert "post_hoc_universe_detected" in codes
    assert "missing_financial_pit_evidence" in codes
    assert "missing_universe_pit_evidence" in codes
    assert report["comparison"]["max_score_diff"] == 0.0
    assert report["comparison"]["total_drifted_symbol_dates"] == 0


def test_pit_audit_edge_cases_and_helpers(tmp_path: Path) -> None:
    assert normalize_iso_date("") is None
    assert normalize_iso_date("20260230") is None
    assert normalize_iso_date("not-a-date") is None
    assert normalize_iso_date("2026-07-31T10:00:00Z") == "2026-07-31"
    assert normalize_iso_date("20260731") == "2026-07-31"
    assert _row_visible_date({"ann_date": "2026-04-20", "f_ann_date": "2026-04-25"}) == "2026-04-25"
    assert _row_visible_date({}) is None
    assert _mean_std([]) == (0.0, 0.0)
    assert _mean_std([5.0]) == (5.0, 0.0)

    with pytest.raises(FileNotFoundError):
        load_readonly_snapshot(tmp_path / "missing_dir")
    bad_dir = tmp_path / "bad_hash"
    bad_dir.mkdir()
    (bad_dir / "daily_bars.json").write_text("{}", encoding="utf-8")
    (bad_dir / "manifest.json").write_text(
        json.dumps({"files": {"daily_bars.json": {"sha256": "0" * 64}}}),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        load_readonly_snapshot(bad_dir)

    snap_dir = _resolve_snapshot_dir("ASHARE_PIT_SNAPSHOT_DIR", _build_synthetic_pit_snapshot, tmp_path)
    full_data = load_readonly_snapshot(snap_dir)
    assert _truncate_dataset(full_data, None) is full_data

    sym0 = full_data["stocks"][0]["symbol"]
    bar0 = full_data["bars_by_symbol"][sym0][0]
    assert _build_pit_financial_snapshot(sym0, "2020-01-01", bar0, full_data["financials_by_symbol"][sym0]) is None
    q1_only = {
        "income": [
            r for r in full_data["financials_by_symbol"][sym0]["income"] if r["report_period"] == "2026-03-31"
        ],
        "balancesheet": full_data["financials_by_symbol"][sym0]["balancesheet"],
        "cashflow": full_data["financials_by_symbol"][sym0]["cashflow"],
    }
    assert _build_pit_financial_snapshot(sym0, "2026-07-31", bar0, q1_only) is None
    assert (
        _build_pit_financial_snapshot(
            sym0, "2026-07-31", {**bar0, "market_cap": 0.0}, full_data["financials_by_symbol"][sym0]
        )
        is None
    )

    # Audit edge branches
    d_mod = copy.deepcopy(full_data)
    d_mod["stocks"] = d_mod["stocks"][:5]
    d_mod["universe_evidence"]["membership_as_of"] = "2026-05-01"
    d_mod["universe_evidence"]["effective_date"] = "2026-05-01"
    d_mod["stocks"][0]["list_date"] = None
    d_mod["stocks"][1]["delist_date"] = "2026-03-01"
    s2 = d_mod["stocks"][2]["symbol"]
    del d_mod["financials_by_symbol"][s2]
    s3 = d_mod["stocks"][3]["symbol"]
    d_mod["financials_by_symbol"][s3]["income"][0]["report_period"] = ""
    d_mod["financials_by_symbol"][s3]["income"][0]["end_date"] = ""
    d_mod["financials_by_symbol"][s3]["income"][0]["source_evidence"] = ""
    s4 = d_mod["stocks"][4]["symbol"]
    for b in d_mod["bars_by_symbol"][s4]:
        if b["date"] == "2026-04-15":
            b["trade_cal_date"] = "20260901"
    s0_mod = d_mod["stocks"][0]["symbol"]
    d_mod["bars_by_symbol"][s0_mod] = [b for b in d_mod["bars_by_symbol"][s0_mod] if b["date"] != "2026-04-15"]
    slice_bad = copy.deepcopy(d_mod)
    audit = audit_pit_evidence(d_mod, slice_bad, eval_dates=["2026-04-15", "2026-07-31"], cutoff_date="2026-07-31")
    reasons = {v["reason"] for v in audit["violations_sample"]} | {
        v["reason"] for v in audit["missing_pit_items"]
    }
    assert "universe_membership_after_eval_date" in reasons
    assert "missing_stock_list_date" in reasons
    assert "stock_delisted_before_eval_date" in reasons
    assert "missing_symbol_financial_history" in reasons
    assert "missing_financial_disclosure_evidence" in reasons
    assert "post_cutoff_financial_present_in_slice" in reasons
    assert "bar_trade_cal_date_after_eval_date" in reasons

    # Test no_disclosed_financials_as_of_eval_date
    d_nodisc = copy.deepcopy(full_data)
    d_nodisc["stocks"] = d_nodisc["stocks"][:2]
    s0 = d_nodisc["stocks"][0]["symbol"]
    d_nodisc["financials_by_symbol"][s0] = {"income": [], "balancesheet": [], "cashflow": []}
    s_nodisc = _truncate_dataset(d_nodisc, "2026-07-31")
    audit_nd = audit_pit_evidence(d_nodisc, s_nodisc, eval_dates=["2026-07-31"], cutoff_date="2026-07-31")
    assert audit_nd["audit_status"] == "UNEVALUABLE"
    assert any(v["reason"] == "no_disclosed_financials_as_of_eval_date" for v in audit_nd["missing_pit_items"])

    # Test legacy snapshot with stock-level ann_date fallback + shared-future-financials on legacy snapshot
    legacy_dir = _resolve_snapshot_dir("ASHARE_LEGACY_SNAPSHOT_DIR", _build_synthetic_legacy_snapshot, tmp_path)
    legacy_data = load_readonly_snapshot(legacy_dir)
    legacy_with_stock_ann = copy.deepcopy(legacy_data)
    legacy_with_stock_ann["stocks"][0]["ann_date"] = "2026-10-30"
    audit_l = audit_pit_evidence(
        legacy_with_stock_ann, legacy_with_stock_ann, eval_dates=["2026-07-31"], cutoff_date="2026-07-31"
    )
    assert "shared_future_financial_snapshot" in audit_l["reason_codes"]
    mutated_legacy = _apply_pit_negative_control(legacy_data, "shared-future-financials", "2026-07-31")
    assert mutated_legacy["stocks"][0]["snapshot"]["trade_cal_date"] == "20261023"

    # Test _select_eval_dates explicit, invalid, empty, and small warmed list branches
    assert _select_eval_dates(full_data, "2026-07-31", "2026-04-15,2026-07-31") == ["2026-04-15", "2026-07-31"]
    with pytest.raises(ValueError, match="eval_dates must be <= cutoff_date"):
        _select_eval_dates(full_data, "2026-07-31", "2026-08-15")
    d_empty = copy.deepcopy(full_data)
    d_empty["bars_by_symbol"] = {}
    with pytest.raises(ValueError, match="No eligible evaluation dates"):
        run_a_share_slice_check(d_empty, cutoff_date="2026-07-31")
    d_small = copy.deepcopy(full_data)
    d_small["bars_by_symbol"] = {k: v[:3] for k, v in list(full_data["bars_by_symbol"].items())[:6]}
    assert len(_select_eval_dates(d_small, "2026-07-31", None)) <= 3

    # Test _evaluate_panel edge branches: zero close, empty snaps, short bars, unsupported strategy
    d_edge = copy.deepcopy(full_data)
    d_edge["stocks"] = d_edge["stocks"][:2]
    e0, e1 = d_edge["stocks"][0]["symbol"], d_edge["stocks"][1]["symbol"]
    d_edge["bars_by_symbol"][e0] = [{"date": "2026-07-31", "close": 0.0, "market_cap": 1e9}]
    d_edge["bars_by_symbol"][e1] = [{"date": "2026-07-31", "close": 10.0, "market_cap": 1e9}]
    d_edge["financials_by_symbol"][e1] = {"income": [], "balancesheet": [], "cashflow": []}
    res_empty, _ = _evaluate_panel(
        d_edge,
        eval_dates=["2026-07-31"],
        strategy="dual_lens_combined",
        messages_on=False,
        top_n=5,
        negative_control="none",
    )
    assert res_empty["2026-07-31"] == []

    d_short = copy.deepcopy(full_data)
    d_short["stocks"] = d_short["stocks"][:1]
    sh0 = d_short["stocks"][0]["symbol"]
    d_short["bars_by_symbol"][sh0] = d_short["bars_by_symbol"][sh0][:5]
    d_first = d_short["bars_by_symbol"][sh0][-1]["date"]
    with pytest.raises(ValueError, match="Unsupported strategy"):
        _evaluate_panel(
            d_short,
            eval_dates=[d_first],
            strategy="invalid_strategy",
            messages_on=False,
            top_n=1,
            negative_control="none",
        )


def test_cli_main_exit_codes_and_report_json(tmp_path: Path) -> None:
    snap_dir = _resolve_snapshot_dir("ASHARE_PIT_SNAPSHOT_DIR", _build_synthetic_pit_snapshot, tmp_path)
    rep_pass = tmp_path / "pass.json"
    rc_pass = main(
        [
            "--snapshot-dir",
            str(snap_dir),
            "--strategy",
            "dual_lens_combined",
            "--messages",
            "off",
            "--cutoff-date",
            "2026-07-31",
            "--eval-dates",
            "2026-04-15,2026-07-31",
            "--report-json",
            str(rep_pass),
        ]
    )
    assert rc_pass == 0
    assert json.loads(rep_pass.read_text(encoding="utf-8"))["status"] == "PASS"

    for ctrl in ("shared-future-financials", "conflicting-disclosure-date", "conflicting-universe-effective-date"):
        assert (
            main(
                [
                    "--snapshot-dir",
                    str(snap_dir),
                    "--negative-control",
                    ctrl,
                    "--eval-dates",
                    "2026-04-15,2026-07-31",
                    "--expect-lookahead",
                ]
            )
            == 0
        )
        assert (
            main(
                [
                    "--snapshot-dir",
                    str(snap_dir),
                    "--negative-control",
                    ctrl,
                    "--eval-dates",
                    "2026-04-15,2026-07-31",
                ]
            )
            == 1
        )

    assert (
        main(
            [
                "--snapshot-dir",
                str(snap_dir),
                "--eval-dates",
                "2026-07-31",
                "--expect-lookahead",
            ]
        )
        == 2
    )
    assert (
        main(
            [
                "--snapshot-dir",
                str(snap_dir),
                "--negative-control",
                "missing-pit-evidence",
                "--eval-dates",
                "2026-07-31",
                "--expect-unevaluable",
            ]
        )
        == 0
    )
    assert (
        main(
            [
                "--snapshot-dir",
                str(snap_dir),
                "--negative-control",
                "missing-pit-evidence",
                "--eval-dates",
                "2026-07-31",
            ]
        )
        == 1
    )
