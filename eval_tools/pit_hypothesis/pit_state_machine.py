"""Hypothesis RuleBasedStateMachine for Point-in-Time (PIT) official SEC & 泰瑞机器 disclosure checks."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

from hypothesis import strategies as st
from hypothesis.stateful import Bundle, RuleBasedStateMachine, initialize, invariant, rule

from eval_tools.pit_hypothesis.models import (
    OfficialDisclosureEvent,
    PitDisclosureStore,
    reference_query_as_of,
)


def _shift_iso_utc(iso_ts: str, delta_days: int = 0, delta_hours: int = 0, delta_seconds: int = 0) -> str:
    clean = iso_ts.replace(".000Z", "Z")
    if clean.endswith("Z"):
        dt = datetime.strptime(clean, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    else:
        dt = datetime.fromisoformat(clean).astimezone(timezone.utc)
    shifted = dt + timedelta(days=delta_days, hours=delta_hours, seconds=delta_seconds)
    return shifted.strftime("%Y-%m-%dT%H:%M:%SZ")


def _midpoint_between_report_and_visible(ev: OfficialDisclosureEvent) -> str:
    """Return an ISO timestamp strictly after report_date and strictly before visible_ts when possible."""
    vis_dt = datetime.strptime(ev.visible_ts.replace(".000Z", "Z"), "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    try:
        rep_dt = datetime.strptime(ev.report_date, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    except ValueError:
        return (vis_dt - timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    if rep_dt < vis_dt - timedelta(seconds=2):
        mid = rep_dt + (vis_dt - rep_dt) // 2
        return mid.strftime("%Y-%m-%dT%H:%M:%SZ")
    return (vis_dt - timedelta(seconds=1)).strftime("%Y-%m-%dT%H:%M:%SZ")


def build_pit_state_machine_class(
    events: list[OfficialDisclosureEvent],
    *,
    mode: str = "clean",
    metrics_sink: dict[str, Any] | None = None,
) -> type[RuleBasedStateMachine]:
    """
    Construct a Hypothesis RuleBasedStateMachine bound to a real SEC + 泰瑞 sample pool.

    Uses Hypothesis `Bundle("ingested")` so queries directly probe boundary timestamps
    around actually-ingested real SEC (AAPL/MSFT/NVDA) and 泰瑞机器 (603289.SH) disclosures:
      1. Out-of-order ingestion across SEC EDGAR and CNINFO
      2. Delayed filing arrivals where report_date << visible_ts (10-K / 10-Q / 季报 / 更正公告)
      3. Cross-source mirrors and revision/amendment ingestion (10-K/A, 更正公告, mirror feeds)
      4. Monotonic snapshot watermark sealing
      5. Multi-as_of queries & historical replay stability (no lookahead leak, no post-seal drift)
    """
    if not events:
        raise ValueError("events pool must be non-empty")

    n_events = len(events)
    delayed_indices = [i for i, e in enumerate(events) if e.report_date and e.report_date < e.filing_date]
    amendment_indices = [i for i, e in enumerate(events) if e.is_amendment]
    if not delayed_indices:
        delayed_indices = list(range(n_events))
    if not amendment_indices:
        amendment_indices = list(range(n_events))

    candidate_cutoffs = sorted(
        {e.visible_ts for e in events}
        | {_shift_iso_utc(e.visible_ts, delta_hours=-12) for e in events}
        | {_shift_iso_utc(e.visible_ts, delta_days=1) for e in events}
    )
    symbols = sorted({e.symbol for e in events})

    class PitDisclosureStateMachine(RuleBasedStateMachine):
        ingested = Bundle("ingested")

        def __init__(self) -> None:
            super().__init__()
            self.store = PitDisclosureStore(mode=mode)
            self.oracle_events: list[OfficialDisclosureEvent] = []
            self.sealed_watermarks: list[str] = []
            self.replay_history: list[tuple[str, str | None, str | None, list[dict[str, Any]]]] = []
            self.step_trace: list[str] = []
            if metrics_sink is not None:
                metrics_sink["runs"] = metrics_sink.get("runs", 0) + 1

        @initialize()
        def init_state(self) -> None:
            self.step_trace.append(f"initialize(mode={mode}, pool={n_events})")

        @rule(
            target=ingested,
            idx=st.integers(min_value=0, max_value=n_events - 1),
            ingest_lag_hours=st.integers(min_value=0, max_value=72),
        )
        def ingest_out_of_order(self, idx: int, ingest_lag_hours: int) -> OfficialDisclosureEvent:
            base = events[idx]
            ingested_ts = _shift_iso_utc(base.visible_ts, delta_hours=ingest_lag_hours)
            ev = OfficialDisclosureEvent(
                event_id=base.event_id,
                source=base.source,
                issuer=base.issuer,
                symbol=base.symbol,
                form=base.form,
                report_date=base.report_date,
                filing_date=base.filing_date,
                visible_ts=base.visible_ts,
                title=base.title,
                url=base.url,
                is_amendment=base.is_amendment,
                ingested_ts=ingested_ts,
                revision_seq=1,
            )
            stored = self.store.ingest(ev)
            self.oracle_events.append(stored)
            self.step_trace.append(
                f"ingest_out_of_order({stored.event_id}, visible={stored.visible_ts}, ingested={stored.ingested_ts})"
            )
            if metrics_sink is not None:
                metrics_sink["ingests"] = metrics_sink.get("ingests", 0) + 1
            return stored

        @rule(
            target=ingested,
            idx=st.sampled_from(delayed_indices),
            late_ingest_days=st.integers(min_value=1, max_value=30),
        )
        def ingest_delayed_filing(self, idx: int, late_ingest_days: int) -> OfficialDisclosureEvent:
            """Ingest a real periodic report or restatement whose report_date precedes visible_ts."""
            base = events[idx]
            ingested_ts = _shift_iso_utc(base.visible_ts, delta_days=late_ingest_days)
            ev = OfficialDisclosureEvent(
                event_id=base.event_id,
                source=base.source,
                issuer=base.issuer,
                symbol=base.symbol,
                form=base.form,
                report_date=base.report_date,
                filing_date=base.filing_date,
                visible_ts=base.visible_ts,
                title=base.title,
                url=base.url,
                is_amendment=base.is_amendment,
                ingested_ts=ingested_ts,
                revision_seq=1,
            )
            stored = self.store.ingest(ev)
            self.oracle_events.append(stored)
            self.step_trace.append(
                f"ingest_delayed_filing({stored.event_id}, report={stored.report_date}, visible={stored.visible_ts}, ingested={stored.ingested_ts})"
            )
            if metrics_sink is not None:
                metrics_sink["delayed_ingests"] = metrics_sink.get("delayed_ingests", 0) + 1
            return stored

        @rule(
            target=ingested,
            idx=st.sampled_from(amendment_indices),
            is_mirror=st.booleans(),
            extra_hours=st.integers(min_value=1, max_value=96),
        )
        def ingest_mirror_or_revision(
            self, idx: int, is_mirror: bool, extra_hours: int
        ) -> OfficialDisclosureEvent:
            """Ingest a cross-source mirror or revision/amendment record."""
            base = events[idx]
            if is_mirror:
                mirror_source = "sec_edgar_mirror" if base.source == "sec_edgar" else "sse_cninfo_mirror"
                rev_seq = 1
                visible_ts = base.visible_ts
                ingested_ts = _shift_iso_utc(base.visible_ts, delta_hours=extra_hours)
            else:
                mirror_source = base.source
                rev_seq = 2
                visible_ts = _shift_iso_utc(base.visible_ts, delta_hours=extra_hours)
                ingested_ts = _shift_iso_utc(visible_ts, delta_hours=2)

            ev = OfficialDisclosureEvent(
                event_id=base.event_id,
                source=mirror_source,
                issuer=base.issuer,
                symbol=base.symbol,
                form=base.form if is_mirror else f"{base.form}/REV",
                report_date=base.report_date,
                filing_date=visible_ts[:10],
                visible_ts=visible_ts,
                title=f"{base.title} [{'mirror' if is_mirror else 'revision'}]",
                url=base.url,
                is_amendment=(not is_mirror) or base.is_amendment,
                ingested_ts=ingested_ts,
                revision_seq=rev_seq,
                supersedes_event_id=None if is_mirror else base.event_id,
            )
            stored = self.store.ingest(ev)
            self.oracle_events.append(stored)
            self.step_trace.append(
                f"ingest_mirror_or_revision({stored.event_id}, rev={rev_seq}, src={mirror_source}, visible={stored.visible_ts}, ingested={stored.ingested_ts})"
            )
            if metrics_sink is not None:
                metrics_sink["revisions_or_mirrors"] = metrics_sink.get("revisions_or_mirrors", 0) + 1
            return stored

        @rule(cutoff_idx=st.integers(min_value=0, max_value=len(candidate_cutoffs) - 1))
        def seal_watermark(self, cutoff_idx: int) -> None:
            wm = candidate_cutoffs[cutoff_idx]
            accepted = self.store.seal_watermark(wm)
            if self.sealed_watermarks and wm < self.sealed_watermarks[-1]:
                assert not accepted, (
                    f"Watermark regression accepted! current={self.sealed_watermarks[-1]}, attempted={wm}"
                )
            else:
                assert accepted, f"Monotonic watermark rejected: {wm}"
                if not self.sealed_watermarks or wm > self.sealed_watermarks[-1]:
                    self.sealed_watermarks.append(wm)
            self.step_trace.append(f"seal_watermark({wm}, accepted={accepted})")
            if metrics_sink is not None:
                metrics_sink["watermarks_sealed"] = metrics_sink.get("watermarks_sealed", 0) + 1

        def _check_query(self, as_of_ts: str, wm: str | None, symbol: str | None) -> None:
            actual = self.store.query_as_of(as_of_ts, watermark_ts=wm, symbol=symbol)
            expected = reference_query_as_of(self.oracle_events, as_of_ts, watermark_ts=wm, symbol=symbol)

            leaked_future = [r for r in actual if r["visible_ts"] > as_of_ts]
            assert not leaked_future, (
                f"LOOKAHEAD LEAK at as_of={as_of_ts} (symbol={symbol}, wm={wm}): "
                f"returned {len(leaked_future)} future record(s), first={leaked_future[0]}"
            )
            if wm is not None:
                leaked_wm = [r for r in actual if r["ingested_ts"] > wm]
                assert not leaked_wm, (
                    f"WATERMARK BREACH at as_of={as_of_ts}, watermark={wm}: "
                    f"returned {len(leaked_wm)} post-watermark record(s), first={leaked_wm[0]}"
                )
            assert actual == expected, (
                f"PIT mismatch at as_of={as_of_ts} (wm={wm}, symbol={symbol}): "
                f"actual_len={len(actual)} expected_len={len(expected)}"
            )
            if wm is not None:
                self.replay_history.append((as_of_ts, wm, symbol, actual))
            if metrics_sink is not None:
                metrics_sink["queries"] = metrics_sink.get("queries", 0) + 1

        @rule(
            ev=ingested,
            probe=st.sampled_from(["between_report_and_visible", "one_sec_before_visible", "exact_visible", "after_visible"]),
            wm_mode=st.sampled_from(["unsealed", "earliest_sealed", "latest_sealed"]),
            filter_symbol=st.booleans(),
        )
        def query_around_ingested_event(
            self, ev: OfficialDisclosureEvent, probe: str, wm_mode: str, filter_symbol: bool
        ) -> None:
            """Probe exact visibility boundaries around an ingested SEC / 泰瑞 disclosure."""
            if probe == "between_report_and_visible":
                as_of_ts = _midpoint_between_report_and_visible(ev)
            elif probe == "one_sec_before_visible":
                as_of_ts = _shift_iso_utc(ev.visible_ts, delta_seconds=-1)
            elif probe == "exact_visible":
                as_of_ts = ev.visible_ts
            else:
                as_of_ts = _shift_iso_utc(ev.visible_ts, delta_days=1)

            wm: str | None = None
            if wm_mode == "earliest_sealed" and self.sealed_watermarks:
                wm = self.sealed_watermarks[0]
            elif wm_mode == "latest_sealed" and self.sealed_watermarks:
                wm = self.sealed_watermarks[-1]

            symbol = ev.symbol if filter_symbol else None
            self._check_query(as_of_ts, wm, symbol)

        @rule(
            cutoff_idx=st.integers(min_value=0, max_value=len(candidate_cutoffs) - 1),
            use_sealed_wm=st.booleans(),
            symbol=st.one_of(st.none(), st.sampled_from(symbols)),
        )
        def query_arbitrary_as_of(self, cutoff_idx: int, use_sealed_wm: bool, symbol: str | None) -> None:
            as_of_ts = candidate_cutoffs[cutoff_idx]
            wm = self.sealed_watermarks[-1] if (use_sealed_wm and self.sealed_watermarks) else None
            self._check_query(as_of_ts, wm, symbol)

        @rule()
        def replay_sealed_history(self) -> None:
            """Re-query earlier sealed checkpoints after later ingestions to verify replay stability."""
            for as_of_ts, wm, symbol, original_rows in self.replay_history:
                replayed = self.store.query_as_of(as_of_ts, watermark_ts=wm, symbol=symbol)
                assert replayed == original_rows, (
                    f"HISTORICAL REPLAY DRIFT at as_of={as_of_ts}, sealed_wm={wm}, symbol={symbol}: "
                    f"original_len={len(original_rows)} vs replayed_len={len(replayed)}"
                )
            if metrics_sink is not None and self.replay_history:
                metrics_sink["replays"] = metrics_sink.get("replays", 0) + 1

        @invariant()
        def invariant_watermark_monotonic(self) -> None:
            wms = self.store.sealed_watermarks
            for i in range(1, len(wms)):
                assert wms[i] > wms[i - 1], f"Non-monotonic watermarks: {wms}"

        @invariant()
        def invariant_no_future_leak_at_sealed_checkpoints(self) -> None:
            for as_of_ts, wm, symbol, original_rows in self.replay_history[-5:]:
                replayed = self.store.query_as_of(as_of_ts, watermark_ts=wm, symbol=symbol)
                for row in replayed:
                    assert row["visible_ts"] <= as_of_ts, (
                        f"INVARIANT FUTURE LEAK: {row['event_id']} visible_ts={row['visible_ts']} > as_of={as_of_ts}"
                    )
                    if wm is not None:
                        assert row["ingested_ts"] <= wm, (
                            f"INVARIANT WATERMARK BREACH: {row['event_id']} ingested_ts={row['ingested_ts']} > wm={wm}"
                        )
                assert replayed == original_rows, (
                    f"INVARIANT REPLAY DRIFT at as_of={as_of_ts}, wm={wm}"
                )

    PitDisclosureStateMachine.__name__ = f"PitDisclosureStateMachine_{mode}"
    return PitDisclosureStateMachine
