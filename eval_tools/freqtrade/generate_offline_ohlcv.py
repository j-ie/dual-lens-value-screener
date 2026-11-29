#!/usr/bin/env python3
"""Generate deterministic offline OHLCV feather datasets for Freqtrade lookahead-analysis (no exchange keys/calls)."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd


def build_ohlcv(seed: int, base_price: float, periods: int = 2400) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    dates = pd.date_range("2026-01-01 00:00:00+00:00", periods=periods, freq="1h", tz="UTC")
    # Oscillating regime + noise so causal crossover and future-leak strategies both produce clean trade samples
    t = np.arange(periods, dtype=float)
    trend = 0.035 * np.sin(2.0 * np.pi * t / 96.0) + 0.02 * np.sin(2.0 * np.pi * t / 31.0)
    shocks = rng.normal(0.0, 0.0045, size=periods)
    log_price = np.log(base_price) + trend + np.cumsum(shocks)
    close = np.exp(log_price)
    open_p = np.roll(close, 1)
    open_p[0] = close[0]
    spread = np.abs(rng.normal(0.0025, 0.0012, size=periods))
    high = np.maximum(open_p, close) * (1.0 + spread)
    low = np.minimum(open_p, close) * (1.0 - spread)
    volume = rng.uniform(50.0, 500.0, size=periods)
    return pd.DataFrame(
        {
            "date": dates,
            "open": open_p,
            "high": high,
            "low": low,
            "close": close,
            "volume": volume,
        }
    )


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Generate deterministic offline OHLCV feather data for Freqtrade.")
    p.add_argument(
        "--data-dir",
        type=Path,
        default=Path(os.environ.get("FREQTRADE_DATA_DIR", "./freqtrade_offline/user_data/data/binance")),
    )
    p.add_argument("--periods", type=int, default=2400)
    args = p.parse_args(argv)
    args.data_dir.mkdir(parents=True, exist_ok=True)

    specs = [
        ("BTC_USDT-1h.feather", 20260101, 65000.0),
        ("ETH_USDT-1h.feather", 20260102, 3200.0),
    ]
    manifest = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "purpose": "Deterministic offline-only OHLCV fixture for Freqtrade official lookahead-analysis (zero live exchange/account access)",
        "files": {},
    }
    for fname, seed, base_price in specs:
        df = build_ohlcv(seed=seed, base_price=base_price, periods=args.periods)
        out = args.data_dir / fname
        df.to_feather(out)
        h = hashlib.sha256(out.read_bytes()).hexdigest()
        manifest["files"][fname] = {
            "rows": len(df),
            "start_utc": df["date"].iloc[0].isoformat(),
            "end_utc": df["date"].iloc[-1].isoformat(),
            "sha256": h,
        }
    (args.data_dir / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    print(json.dumps(manifest, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
