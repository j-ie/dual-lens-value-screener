"""Pytest suite for Freqtrade offline OHLCV generator, strategies, and lookahead-analysis runner."""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from eval_tools.freqtrade.generate_offline_ohlcv import build_ohlcv, main as gen_main
from eval_tools.freqtrade.run_freqtrade_lookahead import main as ft_runner_main
from eval_tools.freqtrade.strategies.CleanPitStrategy import CleanPitStrategy
from eval_tools.freqtrade.strategies.FutureLeakNegativeControlStrategy import FutureLeakNegativeControlStrategy


def test_generate_offline_ohlcv_and_strategies(tmp_path: Path) -> None:
    rc = gen_main(["--data-dir", str(tmp_path), "--periods", "120"])
    assert rc == 0
    manifest = json.loads((tmp_path / "manifest.json").read_text(encoding="utf-8"))
    assert set(manifest["files"].keys()) == {"BTC_USDT-1h.feather", "ETH_USDT-1h.feather"}

    df_base = build_ohlcv(seed=20260101, base_price=65000.0, periods=240)
    assert len(df_base) == 240

    clean = CleanPitStrategy(config={"stake_currency": "USDT", "dry_run": True})
    df_c = clean.populate_indicators(df_base.copy(), {"pair": "BTC/USDT"})
    df_c = clean.populate_entry_trend(df_c, {"pair": "BTC/USDT"})
    df_c = clean.populate_exit_trend(df_c, {"pair": "BTC/USDT"})
    assert {"sma_fast", "sma_slow", "ret_1h", "enter_long", "exit_long"}.issubset(df_c.columns)

    leaky = FutureLeakNegativeControlStrategy(config={"stake_currency": "USDT", "dry_run": True})
    df_l = leaky.populate_indicators(df_base.copy(), {"pair": "BTC/USDT"})
    df_l = leaky.populate_entry_trend(df_l, {"pair": "BTC/USDT"})
    df_l = leaky.populate_exit_trend(df_l, {"pair": "BTC/USDT"})
    assert {"future_ret_3h", "full_series_max_ratio", "enter_long", "exit_long"}.issubset(df_l.columns)


def test_run_freqtrade_lookahead_runner_branches(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    export_csv = tmp_path / "out.csv"
    report_json = tmp_path / "rep.json"

    # Pre-create stale CSV to exercise unlink branch
    export_csv.write_text("stale\n", encoding="utf-8")

    def fake_run_true(cmd, capture_output=True, text=True, check=False):
        if "--version" in cmd:
            return subprocess.CompletedProcess(cmd, 0, stdout="freqtrade 2026.10\n", stderr="")
        export_csv.write_text(
            "filename,strategy,has_bias,total_signals,biased_entry_signals,biased_exit_signals,biased_indicators\n"
            "FutureLeakNegativeControlStrategy.py,FutureLeakNegativeControlStrategy,True,10,10,5,future_ret_3h\n",
            encoding="utf-8",
        )
        return subprocess.CompletedProcess(cmd, 0, stdout="ok", stderr="")

    monkeypatch.setattr(subprocess, "run", fake_run_true)
    assert (
        ft_runner_main(
            [
                "--strategy",
                "FutureLeakNegativeControlStrategy",
                "--export-csv",
                str(export_csv),
                "--report-json",
                str(report_json),
                "--expect-bias",
                "true",
            ]
        )
        == 0
    )
    assert json.loads(report_json.read_text(encoding="utf-8"))["has_bias"] is True

    # Expect mismatch -> exit 2
    assert (
        ft_runner_main(
            [
                "--strategy",
                "FutureLeakNegativeControlStrategy",
                "--export-csv",
                str(export_csv),
                "--report-json",
                str(report_json),
                "--expect-bias",
                "false",
            ]
        )
        == 2
    )

    # Clean false bias -> exit 0
    def fake_run_false(cmd, capture_output=True, text=True, check=False):
        if "--version" in cmd:
            return subprocess.CompletedProcess(cmd, 0, stdout="freqtrade 2026.10\n", stderr="")
        export_csv.write_text(
            "filename,strategy,has_bias,total_signals,biased_entry_signals,biased_exit_signals,biased_indicators\n"
            "CleanPitStrategy.py,CleanPitStrategy,False,10,0,0,\n",
            encoding="utf-8",
        )
        return subprocess.CompletedProcess(cmd, 0, stdout="ok", stderr="")

    monkeypatch.setattr(subprocess, "run", fake_run_false)
    assert (
        ft_runner_main(
            [
                "--strategy",
                "CleanPitStrategy",
                "--export-csv",
                str(export_csv),
                "--report-json",
                str(report_json),
                "--expect-bias",
                "false",
            ]
        )
        == 0
    )

    # Subprocess non-zero exit -> propagates returncode
    def fake_run_fail(cmd, capture_output=True, text=True, check=False):
        if "--version" in cmd:
            return subprocess.CompletedProcess(cmd, 0, stdout="freqtrade 2026.10\n", stderr="")
        return subprocess.CompletedProcess(cmd, 3, stdout="", stderr="boom")

    monkeypatch.setattr(subprocess, "run", fake_run_fail)
    assert (
        ft_runner_main(
            [
                "--strategy",
                "CleanPitStrategy",
                "--export-csv",
                str(export_csv),
                "--report-json",
                str(report_json),
            ]
        )
        == 3
    )


def _resolve_freqtrade_env(tmp_path: Path) -> tuple[str, str, str]:
    ft_bin = os.environ.get("FREQTRADE_BIN", "").strip()
    userdir = os.environ.get("FREQTRADE_USERDIR", "").strip()
    cfg = os.environ.get("FREQTRADE_CONFIG", "").strip()
    if ft_bin and userdir and cfg and Path(ft_bin).exists() and Path(cfg).exists():
        return ft_bin, userdir, cfg
    detected = shutil.which("freqtrade") or str(Path(sys.executable).parent / "freqtrade")
    ws = tmp_path / "self_contained_ft"
    strat_dst = ws / "user_data" / "strategies"
    strat_dst.mkdir(parents=True, exist_ok=True)
    pkg_dir = Path(__file__).resolve().parent
    for name in ("CleanPitStrategy.py", "FutureLeakNegativeControlStrategy.py"):
        shutil.copy2(pkg_dir / "strategies" / name, strat_dst / name)
    gen_main(["--data-dir", str(ws / "user_data" / "data" / "binance"), "--periods", "2400"])
    cfg_dst = ws / "config_offline.json"
    shutil.copy2(pkg_dir / "config_offline.json", cfg_dst)
    return detected, str(ws / "user_data"), str(cfg_dst)


def test_run_freqtrade_official_cli_when_configured(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Run real official `freqtrade lookahead-analysis` via configured env vars and self-contained fallback."""
    ft_bin, userdir, cfg = _resolve_freqtrade_env(tmp_path)
    with monkeypatch.context() as mp:
        mp.delenv("FREQTRADE_BIN", raising=False)
        fb_bin, fb_userdir, fb_cfg = _resolve_freqtrade_env(tmp_path / "fb")
        assert Path(fb_bin).exists() and Path(fb_userdir).exists() and Path(fb_cfg).exists()

    rc_clean = ft_runner_main(
        [
            "--freqtrade-bin",
            ft_bin,
            "--userdir",
            userdir,
            "--config",
            cfg,
            "--strategy",
            "CleanPitStrategy",
            "--timerange",
            "20260103-20260405",
            "--minimum-trade-amount",
            "3",
            "--export-csv",
            str(tmp_path / "clean.csv"),
            "--report-json",
            str(tmp_path / "clean.json"),
            "--expect-bias",
            "false",
        ]
    )
    assert rc_clean == 0
    rc_leak = ft_runner_main(
        [
            "--freqtrade-bin",
            ft_bin,
            "--userdir",
            userdir,
            "--config",
            cfg,
            "--strategy",
            "FutureLeakNegativeControlStrategy",
            "--timerange",
            "20260103-20260405",
            "--minimum-trade-amount",
            "3",
            "--export-csv",
            str(tmp_path / "leak.csv"),
            "--report-json",
            str(tmp_path / "leak.json"),
            "--expect-bias",
            "true",
        ]
    )
    assert rc_leak == 0
