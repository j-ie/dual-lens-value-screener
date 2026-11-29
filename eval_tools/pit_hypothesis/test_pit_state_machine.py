"""Pytest entrypoints for Hypothesis PIT state machine positive, negative, and edge-case controls."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path

import pytest
from hypothesis import HealthCheck, Phase, seed as hypothesis_seed, settings
from hypothesis.stateful import run_state_machine_as_test

from eval_tools.pit_hypothesis.models import (
    OfficialDisclosureEvent,
    PitDisclosureStore,
    load_official_samples,
)
from eval_tools.pit_hypothesis.pit_state_machine import (
    _midpoint_between_report_and_visible,
    _shift_iso_utc,
    build_pit_state_machine_class,
)
from eval_tools.pit_hypothesis.run_pit_check import main as run_pit_main


def _build_synthetic_pit_samples(root: Path) -> Path:
    """Create a minimal self-contained SEC + CNINFO-shaped disclosure sample pack (zero third-party data)."""
    root.mkdir(parents=True, exist_ok=True)
    sec_records = [
        {
            "event_id": "sec-10k-2025",
            "source": "sec_edgar",
            "issuer": "Synthetic Corp A",
            "symbol": "SYNA",
            "form": "10-K",
            "report_date": "2025-12-31",
            "filing_date": "2026-02-20",
            "visible_ts": "2026-02-20T21:15:00.000Z",
            "title": "Form 10-K Annual Report",
            "url": "https://example.invalid/sec/10k",
            "is_amendment": False,
        },
        {
            "event_id": "sec-10ka-2025",
            "source": "sec_edgar",
            "issuer": "Synthetic Corp A",
            "symbol": "SYNA",
            "form": "10-K/A",
            "report_date": "2025-12-31",
            "filing_date": "2026-03-10",
            "visible_ts": "2026-03-10T18:00:00Z",
            "title": "Form 10-K/A Amendment",
            "url": "https://example.invalid/sec/10ka",
            "is_amendment": True,
        },
    ]
    cninfo_records = [
        {
            "event_id": "cn-ar-2025",
            "source": "cninfo_sse",
            "issuer": "Synthetic Issuer B",
            "symbol": "609999.SH",
            "form": "ANNUAL_REPORT",
            "report_date": "2025-12-31",
            "filing_date": "2026-04-18",
            "visible_ts": "2026-04-18T11:30:00Z",
            "title": "2025年年度报告",
            "url": "https://example.invalid/cninfo/ar",
            "is_amendment": False,
        },
        {
            "event_id": "cn-corr-2025",
            "source": "cninfo_sse",
            "issuer": "Synthetic Issuer B",
            "symbol": "609999.SH",
            "form": "CORRECTION",
            "report_date": "2025-12-31",
            "filing_date": "2026-05-06",
            "visible_ts": "2026-05-06T09:00:00Z",
            "title": "2025年年度报告更正公告",
            "url": "https://example.invalid/cninfo/corr",
            "is_amendment": True,
        },
    ]
    f1 = root / "sec_synthetic.json"
    f2 = root / "cninfo_synthetic.json"
    f1.write_text(json.dumps({"records": sec_records}), encoding="utf-8")
    f2.write_text(json.dumps({"records": cninfo_records}), encoding="utf-8")
    manifest = {
        "files": {
            f1.name: {"sha256": hashlib.sha256(f1.read_bytes()).hexdigest()},
            f2.name: {"sha256": hashlib.sha256(f2.read_bytes()).hexdigest()},
        }
    }
    (root / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    return root


def _resolve_sample_dir(tmp_path: Path) -> Path:
    raw = os.environ.get("PIT_SAMPLE_DIR", "").strip()
    if raw and Path(raw).exists():
        return Path(raw)
    return _build_synthetic_pit_samples(tmp_path / "pit_samples")


def _settings(max_examples: int = 35, steps: int = 20) -> settings:
    return settings(
        max_examples=max_examples,
        stateful_step_count=steps,
        deadline=None,
        database=None,
        suppress_health_check=[HealthCheck.too_slow],
        report_multiple_bugs=False,
        phases=(Phase.explicit, Phase.reuse, Phase.generate, Phase.shrink),
    )


def test_pit_state_machine_clean_passes_on_samples(tmp_path: Path) -> None:
    events, meta = load_official_samples(_resolve_sample_dir(tmp_path))
    assert meta["sec_events"] > 0
    assert meta["tairui_events"] > 0
    sm_cls = build_pit_state_machine_class(events, mode="clean")

    @hypothesis_seed(20261129)
    def _run() -> None:
        run_state_machine_as_test(sm_cls, settings=_settings(max_examples=40, steps=20))

    _run()


def test_pit_state_machine_negative_control_catches_future_visible_leak(tmp_path: Path) -> None:
    events, _ = load_official_samples(_resolve_sample_dir(tmp_path))
    sm_cls = build_pit_state_machine_class(events, mode="leak_future_visible")

    @hypothesis_seed(20261129)
    def _run() -> None:
        run_state_machine_as_test(sm_cls, settings=_settings(max_examples=40, steps=20))

    with pytest.raises(AssertionError, match="LOOKAHEAD LEAK"):
        _run()


def test_pit_state_machine_negative_control_catches_watermark_breach(tmp_path: Path) -> None:
    events, _ = load_official_samples(_resolve_sample_dir(tmp_path))
    sm_cls = build_pit_state_machine_class(events, mode="leak_watermark_breach")

    @hypothesis_seed(20261129)
    def _run() -> None:
        run_state_machine_as_test(sm_cls, settings=_settings(max_examples=40, steps=20))

    with pytest.raises(AssertionError, match="WATERMARK BREACH"):
        _run()


def test_pit_models_and_state_machine_edge_cases(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    # Self-contained synthetic fallback without env var
    monkeypatch.delenv("PIT_SAMPLE_DIR", raising=False)
    synth_dir = _resolve_sample_dir(tmp_path)
    synth_events, synth_meta = load_official_samples(synth_dir)
    assert synth_meta["total_events"] == 4

    # Manifest / file / hash / empty errors
    with pytest.raises(FileNotFoundError, match="Missing sample manifest"):
        load_official_samples(tmp_path / "no_such_dir")

    missing_f = tmp_path / "missing_file_pack"
    missing_f.mkdir()
    (missing_f / "manifest.json").write_text(json.dumps({"files": {"gone.json": {"sha256": ""}}}), encoding="utf-8")
    with pytest.raises(FileNotFoundError, match="Missing sample file"):
        load_official_samples(missing_f)

    bad_hash = tmp_path / "bad_hash_pack"
    bad_hash.mkdir()
    (bad_hash / "a.json").write_text(json.dumps({"records": []}), encoding="utf-8")
    (bad_hash / "manifest.json").write_text(
        json.dumps({"files": {"a.json": {"sha256": "f" * 64}}}), encoding="utf-8"
    )
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        load_official_samples(bad_hash)

    empty_pack = tmp_path / "empty_pack"
    empty_pack.mkdir()
    (empty_pack / "a.json").write_text(json.dumps({"records": []}), encoding="utf-8")
    (empty_pack / "manifest.json").write_text(json.dumps({"files": {"a.json": {"sha256": ""}}}), encoding="utf-8")
    with pytest.raises(ValueError, match="No official disclosure events"):
        load_official_samples(empty_pack)

    # PitDisclosureStore invalid mode, current_watermark, and leak_future_visible watermark filter
    with pytest.raises(ValueError, match="Unsupported mode"):
        PitDisclosureStore(mode="invalid")

    store = PitDisclosureStore(mode="leak_future_visible")
    assert store.current_watermark is None
    ev = synth_events[0]
    store.ingest(ev)
    store.seal_watermark("2026-01-01T00:00:00Z")
    assert store.current_watermark == "2026-01-01T00:00:00Z"
    assert store.query_as_of("2026-01-15T00:00:00Z", watermark_ts="2026-01-01T00:00:00Z") == []

    # _shift_iso_utc non-Z offset & _midpoint_between_report_and_visible edge branches
    assert _shift_iso_utc("2026-02-20T08:00:00+08:00", delta_hours=1) == "2026-02-20T01:00:00Z"
    bad_rep_ev = OfficialDisclosureEvent(
        event_id="e1",
        source="sec_edgar",
        issuer="X",
        symbol="X",
        form="8-K",
        report_date="invalid",
        filing_date="2026-02-20",
        visible_ts="2026-02-20T01:00:00Z",
        title="t",
        url="",
        is_amendment=False,
        ingested_ts="2026-02-20T01:00:00Z",
    )
    assert _midpoint_between_report_and_visible(bad_rep_ev) == "2026-02-20T00:00:00Z"
    same_instant_ev = OfficialDisclosureEvent(
        event_id="e2",
        source="sec_edgar",
        issuer="X",
        symbol="X",
        form="8-K",
        report_date="2026-02-20",
        filing_date="2026-02-20",
        visible_ts="2026-02-20T00:00:01Z",
        title="t",
        url="",
        is_amendment=False,
        ingested_ts="2026-02-20T00:00:01Z",
    )
    assert _midpoint_between_report_and_visible(same_instant_ev) == "2026-02-20T00:00:00Z"

    # build_pit_state_machine_class empty pool & no-delayed / no-amendment fallback branches
    with pytest.raises(ValueError, match="events pool must be non-empty"):
        build_pit_state_machine_class([])
    sm_single = build_pit_state_machine_class([same_instant_ev], mode="clean")
    assert sm_single.__name__ == "PitDisclosureStateMachine_clean"

    # Deterministic replay_sealed_history metrics_sink path
    sink: dict[str, int] = {}
    sm_metrics_cls = build_pit_state_machine_class(synth_events, mode="clean", metrics_sink=sink)
    sm_inst = sm_metrics_cls()
    sm_inst.seal_watermark(0)
    sm_inst.query_arbitrary_as_of(0, True, None)
    sm_inst.replay_sealed_history()
    assert sink["replays"] == 1

    # CLI run_pit_check.main with --report-json (clean + expect-fail leak mode)
    rep_path = tmp_path / "reports" / "pit_cli.json"
    rc = run_pit_main(
        [
            "--sample-dir",
            str(synth_dir),
            "--mode",
            "clean",
            "--max-examples",
            "10",
            "--stateful-step-count",
            "8",
            "--report-json",
            str(rep_path),
        ]
    )
    assert rc == 0
    assert json.loads(rep_path.read_text(encoding="utf-8"))["verdict"] == "PASS"

    rc_leak = run_pit_main(
        [
            "--sample-dir",
            str(synth_dir),
            "--mode",
            "leak_future_visible",
            "--max-examples",
            "20",
            "--stateful-step-count",
            "15",
            "--expect-fail",
        ]
    )
    assert rc_leak == 0
