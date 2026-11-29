#!/usr/bin/env python3
"""Re-runnable CLI for Hypothesis RuleBasedStateMachine PIT check on real SEC + 泰瑞机器 samples."""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
import traceback
from datetime import datetime, timezone
from pathlib import Path

import hypothesis
from hypothesis import HealthCheck, Phase, Verbosity, seed as hypothesis_seed, settings
from hypothesis.stateful import run_state_machine_as_test

# Allow direct script execution
_REPO_ROOT = Path(__file__).resolve().parents[2]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from eval_tools.pit_hypothesis.models import PitDisclosureStore, load_official_samples
from eval_tools.pit_hypothesis.pit_state_machine import build_pit_state_machine_class


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Run Hypothesis RuleBasedStateMachine Point-in-Time check on real SEC & 泰瑞 samples."
    )
    p.add_argument(
        "--sample-dir",
        type=Path,
        default=Path(os.environ.get("PIT_SAMPLE_DIR", "./snapshots/pit_official_samples")),
        help="Directory containing manifest.json and official disclosure JSON records",
    )
    p.add_argument(
        "--mode",
        choices=PitDisclosureStore.VALID_MODES,
        default="clean",
        help="clean (positive control) | leak_future_visible (future leak negative control) | leak_watermark_breach (watermark negative control)",
    )
    p.add_argument("--seed", type=int, default=20261129, help="Deterministic Hypothesis seed")
    p.add_argument("--max-examples", type=int, default=60, help="Hypothesis max_examples")
    p.add_argument("--stateful-step-count", type=int, default=25, help="Max stateful steps per example")
    p.add_argument("--report-json", type=Path, default=None, help="Optional output path for JSON report")
    p.add_argument(
        "--expect-fail",
        action="store_true",
        help="Exit 0 when a leak is caught (useful when asserting negative control catches bugs)",
    )
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    t0 = time.perf_counter()
    events, sample_meta = load_official_samples(args.sample_dir)
    metrics_sink: dict[str, int] = {}
    sm_cls = build_pit_state_machine_class(events, mode=args.mode, metrics_sink=metrics_sink)

    cfg = settings(
        max_examples=args.max_examples,
        stateful_step_count=args.stateful_step_count,
        deadline=None,
        database=None,
        derandomize=False,
        verbosity=Verbosity.normal,
        suppress_health_check=[HealthCheck.too_slow],
        report_multiple_bugs=False,
        phases=(Phase.explicit, Phase.reuse, Phase.generate, Phase.shrink),
    )

    @hypothesis_seed(args.seed)
    def _exec() -> None:
        run_state_machine_as_test(sm_cls, settings=cfg)

    passed = True
    error_type: str | None = None
    error_message: str | None = None
    falsifying_trace: str | None = None

    try:
        _exec()
    except BaseException as exc:
        passed = False
        error_type = type(exc).__name__
        error_message = str(exc)
        falsifying_trace = traceback.format_exc()

    elapsed = round(time.perf_counter() - t0, 4)
    verdict = "PASS" if passed else "FAIL_LEAK_CAUGHT"
    report = {
        "tool": "hypothesis_pit_state_machine",
        "hypothesis_version": hypothesis.__version__,
        "executed_at_utc": datetime.now(timezone.utc).isoformat(),
        "mode": args.mode,
        "seed": args.seed,
        "max_examples": args.max_examples,
        "stateful_step_count": args.stateful_step_count,
        "elapsed_seconds": elapsed,
        "sample_meta": sample_meta,
        "metrics": metrics_sink,
        "passed": passed,
        "verdict": verdict,
        "error_type": error_type,
        "error_message": error_message,
        "falsifying_trace": falsifying_trace,
    }

    text = json.dumps(report, ensure_ascii=False, indent=2)
    if args.report_json is not None:
        args.report_json.parent.mkdir(parents=True, exist_ok=True)
        args.report_json.write_text(text + "\n", encoding="utf-8")

    print(
        json.dumps(
            {
                "verdict": verdict,
                "mode": args.mode,
                "seed": args.seed,
                "hypothesis_version": hypothesis.__version__,
                "sec_events": sample_meta["sec_events"],
                "tairui_events": sample_meta["tairui_events"],
                "metrics": metrics_sink,
                "elapsed_seconds": elapsed,
                "error_message": error_message,
                "report_json": str(args.report_json) if args.report_json else None,
            },
            ensure_ascii=False,
            indent=2,
        )
    )

    if args.expect_fail:
        return 0 if not passed else 2
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
