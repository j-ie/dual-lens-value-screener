"""Point-in-Time (PIT) disclosure event model and reference/buggy stores for Hypothesis stateful testing."""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any


def _plus_one_second(iso_ts: str) -> str:
    clean = iso_ts.replace(".000Z", "Z")
    dt = datetime.strptime(clean, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    return (dt + timedelta(seconds=1)).strftime("%Y-%m-%dT%H:%M:%SZ")


@dataclass(frozen=True, slots=True)
class OfficialDisclosureEvent:
    """Normalized official disclosure record from SEC EDGAR or CNINFO (泰瑞机器)."""

    event_id: str
    source: str  # "sec_edgar" | "cninfo_sse" | mirror label
    issuer: str
    symbol: str
    form: str
    report_date: str  # YYYY-MM-DD (accounting period end or report date)
    filing_date: str  # YYYY-MM-DD (disclosure filing date)
    visible_ts: str  # ISO-8601 UTC timestamp when publicly visible
    title: str
    url: str
    is_amendment: bool
    ingested_ts: str  # ISO-8601 UTC timestamp when ingested into local PIT store
    revision_seq: int = 1
    supersedes_event_id: str | None = None

    def to_summary_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "source": self.source,
            "symbol": self.symbol,
            "form": self.form,
            "report_date": self.report_date,
            "filing_date": self.filing_date,
            "visible_ts": self.visible_ts,
            "ingested_ts": self.ingested_ts,
            "revision_seq": self.revision_seq,
            "is_amendment": self.is_amendment,
        }


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def load_official_samples(sample_dir: Path) -> tuple[list[OfficialDisclosureEvent], dict[str, Any]]:
    """Load real SEC EDGAR + 泰瑞机器 CNINFO read-only sample pack and verify SHA-256 manifest."""
    manifest_path = sample_dir / "manifest.json"
    if not manifest_path.exists():
        raise FileNotFoundError(f"Missing sample manifest: {manifest_path}")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))

    events: list[OfficialDisclosureEvent] = []
    verified_hashes: dict[str, str] = {}

    for fname, meta in manifest.get("files", {}).items():
        fpath = sample_dir / fname
        if not fpath.exists():
            raise FileNotFoundError(f"Missing sample file declared in manifest: {fpath}")
        actual_hash = sha256_file(fpath)
        expected_hash = str(meta.get("sha256") or "")
        if expected_hash and actual_hash != expected_hash:
            raise ValueError(
                f"SHA-256 mismatch for {fname}: expected {expected_hash}, got {actual_hash}"
            )
        verified_hashes[fname] = actual_hash
        payload = json.loads(fpath.read_text(encoding="utf-8"))
        for r in payload.get("records", []):
            visible_ts = str(r["visible_ts"])
            # Normalize SEC timestamps like 2025-11-01T10:01:02.000Z -> 2025-11-01T10:01:02Z
            if visible_ts.endswith(".000Z"):
                visible_ts = visible_ts[:-5] + "Z"
            events.append(
                OfficialDisclosureEvent(
                    event_id=str(r["event_id"]),
                    source=str(r["source"]),
                    issuer=str(r["issuer"]),
                    symbol=str(r["symbol"]),
                    form=str(r["form"]),
                    report_date=str(r["report_date"]),
                    filing_date=str(r["filing_date"]),
                    visible_ts=visible_ts,
                    title=str(r["title"]),
                    url=str(r.get("url") or ""),
                    is_amendment=bool(r.get("is_amendment", False)),
                    ingested_ts=visible_ts,
                )
            )

    if not events:
        raise ValueError(f"No official disclosure events loaded from {sample_dir}")

    # Deterministic order by (visible_ts, event_id)
    events.sort(key=lambda e: (e.visible_ts, e.event_id))
    return events, {
        "sample_dir": str(sample_dir),
        "verified_hashes": verified_hashes,
        "total_events": len(events),
        "sec_events": sum(1 for e in events if e.source == "sec_edgar"),
        "tairui_events": sum(1 for e in events if e.source == "cninfo_sse"),
    }


def reference_query_as_of(
    events: list[OfficialDisclosureEvent],
    as_of_ts: str,
    watermark_ts: str | None = None,
    symbol: str | None = None,
) -> list[dict[str, Any]]:
    """
    Pure stateless bi-temporal Point-in-Time (PIT) reference oracle.

    A disclosure event is visible at (as_of_ts, watermark_ts) iff:
      1. event.visible_ts <= as_of_ts (publicly disclosed at or before as_of)
      2. watermark_ts is None OR event.ingested_ts <= watermark_ts (sealed snapshot boundary)
    For identical (symbol, report_date, form_family), keep all visible revisions deterministically
    deduplicated by (event_id, revision_seq) and sorted by (visible_ts, ingested_ts, event_id, revision_seq).
    """
    dedup: dict[tuple[str, int], OfficialDisclosureEvent] = {}
    for ev in events:
        if symbol and ev.symbol != symbol:
            continue
        if ev.visible_ts > as_of_ts:
            continue
        if watermark_ts is not None and ev.ingested_ts > watermark_ts:
            continue
        key = (ev.event_id, ev.revision_seq)
        prev = dedup.get(key)
        if prev is None or ev.ingested_ts < prev.ingested_ts:
            dedup[key] = ev
    ordered = sorted(
        dedup.values(),
        key=lambda e: (e.visible_ts, e.ingested_ts, e.event_id, e.revision_seq),
    )
    return [e.to_summary_dict() for e in ordered]


class PitDisclosureStore:
    """
    Bi-temporal Point-in-Time disclosure store under test.

    Modes:
      - "clean": Strict PIT semantics (visible_ts <= as_of_ts AND ingested_ts <= watermark_ts).
      - "leak_future_visible": Known negative control — filters by report_date <= as_of_date
        instead of visible_ts <= as_of_ts, leaking delayed future filings/amendments backward in time.
      - "leak_watermark_breach": Known negative control — ignores sealed snapshot watermark,
        allowing late-ingested events to mutate historical sealed snapshot replays.
    """

    VALID_MODES = ("clean", "leak_future_visible", "leak_watermark_breach")

    def __init__(self, mode: str = "clean") -> None:
        if mode not in self.VALID_MODES:
            raise ValueError(f"Unsupported mode={mode!r}; expected one of {self.VALID_MODES}")
        self.mode = mode
        self._records: dict[tuple[str, int], OfficialDisclosureEvent] = {}
        self._sealed_watermarks: list[str] = []

    @property
    def current_watermark(self) -> str | None:
        return self._sealed_watermarks[-1] if self._sealed_watermarks else None

    @property
    def sealed_watermarks(self) -> tuple[str, ...]:
        return tuple(self._sealed_watermarks)

    def ingest(self, event: OfficialDisclosureEvent) -> OfficialDisclosureEvent:
        """
        Ingest an official disclosure event into the bi-temporal PIT store.

        System transaction time (`ingested_ts`) cannot be backdated into an already-sealed
        snapshot watermark: once watermark W is sealed, any newly arriving event gets
        `ingested_ts = max(event.ingested_ts, W + 1s)`.
        """
        effective_ingested_ts = event.ingested_ts
        if self._sealed_watermarks and effective_ingested_ts <= self._sealed_watermarks[-1]:
            effective_ingested_ts = _plus_one_second(self._sealed_watermarks[-1])
        stored = (
            replace(event, ingested_ts=effective_ingested_ts)
            if effective_ingested_ts != event.ingested_ts
            else event
        )
        key = (stored.event_id, stored.revision_seq)
        existing = self._records.get(key)
        if existing is None or stored.ingested_ts < existing.ingested_ts:
            self._records[key] = stored
        return self._records[key]

    def seal_watermark(self, watermark_ts: str) -> bool:
        """Advance monotonic snapshot watermark; rejects regressions."""
        if self._sealed_watermarks and watermark_ts < self._sealed_watermarks[-1]:
            return False
        if not self._sealed_watermarks or watermark_ts > self._sealed_watermarks[-1]:
            self._sealed_watermarks.append(watermark_ts)
        return True

    def query_as_of(
        self,
        as_of_ts: str,
        watermark_ts: str | None = None,
        symbol: str | None = None,
    ) -> list[dict[str, Any]]:
        as_of_date = as_of_ts[:10]
        out: list[OfficialDisclosureEvent] = []
        for ev in self._records.values():
            if symbol and ev.symbol != symbol:
                continue
            if self.mode == "leak_future_visible":
                # INTENTIONAL NEGATIVE CONTROL BUG:
                # Uses report_date instead of visible_ts, leaking future-filed periodic reports & corrections!
                if ev.report_date > as_of_date:
                    continue
                if watermark_ts is not None and ev.ingested_ts > watermark_ts:
                    continue
            elif self.mode == "leak_watermark_breach":
                # INTENTIONAL NEGATIVE CONTROL BUG:
                # Ignores sealed watermark_ts so late ingestions pollute historical sealed replays!
                if ev.visible_ts > as_of_ts:
                    continue
            else:
                if ev.visible_ts > as_of_ts:
                    continue
                if watermark_ts is not None and ev.ingested_ts > watermark_ts:
                    continue
            out.append(ev)
        out.sort(key=lambda e: (e.visible_ts, e.ingested_ts, e.event_id, e.revision_seq))
        return [e.to_summary_dict() for e in out]
