#!/usr/bin/env python3
"""Wrapper to invoke official `freqtrade lookahead-analysis` offline and archive structured JSON evidence."""
from __future__ import annotations

import argparse
import csv
import json
import os
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Run official Freqtrade lookahead-analysis offline and emit JSON report.")
    p.add_argument(
        "--freqtrade-bin",
        type=Path,
        default=Path(os.environ.get("FREQTRADE_BIN", "freqtrade")),
    )
    p.add_argument(
        "--userdir",
        type=Path,
        default=Path(os.environ.get("FREQTRADE_USERDIR", "./freqtrade_offline/user_data")),
    )
    p.add_argument(
        "--config",
        type=Path,
        default=Path(os.environ.get("FREQTRADE_CONFIG", "./freqtrade_offline/config_offline.json")),
    )
    p.add_argument("--strategy", type=str, required=True, help="Strategy class name (e.g. CleanPitStrategy)")
    p.add_argument("--timerange", type=str, default="20260103-20260405")
    p.add_argument("--minimum-trade-amount", type=int, default=3)
    p.add_argument("--export-csv", type=Path, required=True)
    p.add_argument("--report-json", type=Path, required=True)
    p.add_argument("--expect-bias", choices=("true", "false"), default=None)
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    args.export_csv.parent.mkdir(parents=True, exist_ok=True)
    args.report_json.parent.mkdir(parents=True, exist_ok=True)
    if args.export_csv.exists():
        args.export_csv.unlink()

    ver_proc = subprocess.run([str(args.freqtrade_bin), "--version"], capture_output=True, text=True, check=True)
    ft_version = ver_proc.stdout.strip() or ver_proc.stderr.strip()

    cmd = [
        str(args.freqtrade_bin),
        "lookahead-analysis",
        "--userdir",
        str(args.userdir),
        "--config",
        str(args.config),
        "--strategy",
        args.strategy,
        "--timerange",
        args.timerange,
        "--minimum-trade-amount",
        str(args.minimum_trade_amount),
        "--lookahead-analysis-exportfilename",
        str(args.export_csv),
    ]
    t0 = time.perf_counter()
    proc = subprocess.run(cmd, capture_output=True, text=True)
    elapsed = round(time.perf_counter() - t0, 4)

    csv_rows: list[dict[str, str]] = []
    if args.export_csv.exists():
        with args.export_csv.open("r", encoding="utf-8", newline="") as f:
            csv_rows = list(csv.DictReader(f))

    has_bias_val: bool | None = None
    biased_indicators: str = ""
    if csv_rows:
        raw_bias = str(csv_rows[0].get("has_bias", "")).strip().lower()
        if raw_bias in ("true", "1", "yes"):
            has_bias_val = True
        elif raw_bias in ("false", "0", "no"):
            has_bias_val = False
        biased_indicators = str(csv_rows[0].get("biased_indicators", ""))

    report = {
        "tool": "freqtrade_official_lookahead_analysis",
        "freqtrade_version": ft_version,
        "executed_at_utc": datetime.now(timezone.utc).isoformat(),
        "command": cmd,
        "returncode": proc.returncode,
        "elapsed_seconds": elapsed,
        "strategy": args.strategy,
        "timerange": args.timerange,
        "has_bias": has_bias_val,
        "biased_indicators": biased_indicators,
        "csv_rows": csv_rows,
        "stdout_tail": proc.stdout[-4000:],
        "stderr_tail": proc.stderr[-2000:],
    }
    args.report_json.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    print(
        json.dumps(
            {
                "strategy": args.strategy,
                "freqtrade_version": ft_version,
                "returncode": proc.returncode,
                "has_bias": has_bias_val,
                "biased_indicators": biased_indicators,
                "csv_rows": csv_rows,
                "elapsed_seconds": elapsed,
                "report_json": str(args.report_json),
            },
            ensure_ascii=False,
            indent=2,
        )
    )
    if proc.returncode != 0:
        return proc.returncode
    if args.expect_bias is not None:
        expected = args.expect_bias == "true"
        if has_bias_val is not expected:
            return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
