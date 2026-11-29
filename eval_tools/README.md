# Investment Research PIT & Lookahead Evaluation Suite

This directory provides three isolated, reproducible Point-in-Time (PIT) and lookahead-bias evaluation suites designed to run in dedicated Python virtual environments without touching live databases, trading accounts, or production ledgers:

1. **Hypothesis PIT State Machine (`eval_tools/pit_hypothesis/`)**: Stateful property testing (`RuleBasedStateMachine`) for out-of-order ingestion, delayed filing visibility, cross-source mirrors/amendments, and monotonic watermark sealing.
2. **Freqtrade Official `lookahead-analysis` (`eval_tools/freqtrade/`)**: Offline zero-key wrapper and positive/negative control strategies (`CleanPitStrategy` vs `FutureLeakNegativeControlStrategy`) for single-pair OHLCV technical indicator lookahead testing.
3. **A-Share Cross-Section Full-Sample vs Cutoff-Date Slice Checker (`eval_tools/a_share_slice/`)**: Evaluates existing `dual-lens-value-screener` strategies (`dual_lens_combined`, `triple_lens_cross_section`, `investment_quality`) with full cross-section preservation, `--messages on|off`, upfront **PIT Evidence Audit**, **`UNEVALUABLE` gate**, and 8 positive/negative control modes.

## 1. Pinned Dependencies & Lockfiles

| Component | Version | Official Source | Lockfile |
| --- | --- | --- | --- |
| `hypothesis` | `6.150.0` | https://pypi.org/project/hypothesis/6.150.0/ | `eval_tools/locks/hypothesis-requirements.lock` |
| `pytest` / `coverage` | `9.2.0` / `7.13.4` | https://pypi.org/ | `eval_tools/locks/hypothesis-requirements.lock` |
| `pydantic` / `SQLAlchemy` | `2.12.5` / `2.0.44` | https://pypi.org/ | `eval_tools/locks/hypothesis-requirements.lock` |
| `freqtrade` | `2026.10` | https://pypi.org/project/freqtrade/2026.10/ | `eval_tools/locks/freqtrade-requirements.lock` |
| `ccxt` / `TA-Lib` / `pandas` / `numpy` | `4.5.94` / `0.8.3.post1` / `3.1.1` / `2.5.5` | https://pypi.org/ | `eval_tools/locks/freqtrade-requirements.lock` |

## 2. Data Redistribution & Privacy Policy

- **No third-party bulk market/financial/announcement datasets are committed to this public repository.** Real read-only snapshot packs (e.g. historical index constituents, multi-period consolidated financial statements with disclosure dates, daily market cap bars, and official announcements) are stored exclusively in private local/offline snapshot directories configured via environment variables (`${ASHARE_PIT_SNAPSHOT_DIR}`, `${PIT_SAMPLE_DIR}`, `${EVAL_TOOLS_ROOT}`).
- All pytest suites (`eval_tools/a_share_slice/test_a_share_slice_lookahead.py`, `eval_tools/pit_hypothesis/test_pit_state_machine.py`, `eval_tools/freqtrade/test_freqtrade_lookahead.py`) run **100% self-contained** with minimal synthetic fixtures when snapshot environment variables are unset, and automatically validate against real read-only snapshots when those environment variables are provided.
- `eval_tools/freqtrade/config_offline.json` uses `"dry_run": true` with empty `"key": ""` and `"secret": ""` (zero live account or API credentials).

## 3. PIT Financial & Universe Evidence Rules + `UNEVALUABLE` Gate

Before comparing full-sample vs cutoff-date slice drift, `a_share_slice_lookahead.py` executes an upfront **PIT Evidence Audit** across **both** full-sample and truncated-slice datasets so shared future data can never slip through with `drift == 0`:

1. **Provably Visible Multi-Period Financials & Disclosure-Date Conflict Guard**:
   - Every consolidated financial row (`income`, `balancesheet`, `cashflow`) must carry verifiable disclosure timestamps (`published_at` / `ann_date` / `f_ann_date`), `report_period`, and `source_evidence`.
   - When multiple disclosure date fields exist on a row, visibility is governed conservatively by `max(published_at, ann_date, f_ann_date)`.
   - Any cross-cutoff conflict (e.g. `published_at` in July while `f_ann_date` is in October) is **excluded** from July TTM reconstruction AND intercepted by the upfront audit with `conflicting_financial_disclosure_dates` + `shared_future_financial_snapshot` -> `status="FAIL_LOOKAHEAD"`, `verdict="SHARED_FUTURE_FINANCIALS_DETECTED"`.
   - Static post-hoc snapshots shared across both sides (`trade_cal_date > cutoff_date` or `ann_date > cutoff_date`) are intercepted as `SHARED_FUTURE_FINANCIALS_DETECTED` even when `max_score_diff == 0`.
2. **Provably Point-in-Time Universe & Effective-Date Conflict Guard**:
   - Universe metadata must carry a valid `evidence_type` (`historical_index_constituents` / `historical_exchange_listed_universe` / `pit_universe_snapshot`) and historical effective/membership dates (`membership_as_of`, `effective_date`, `as_of_date`, `valid_from`) with `max(dates) <= min(eval_dates)`, and per-stock `list_date <= min(eval_dates)` without pre-eval delisting.
   - Any cross-eval effective-date conflict (e.g. `membership_as_of` in the prior year while `effective_date` is in October) or post-hoc static export is intercepted with `conflicting_universe_effective_dates` / `post_hoc_universe_detected` -> `status="FAIL_LOOKAHEAD"`, `verdict="POST_HOC_UNIVERSE_DETECTED"` even when `max_score_diff == 0`.
3. **`UNEVALUABLE` Gate for Missing PIT Evidence**:
   - Whenever required financial disclosure evidence, historical universe evidence, or disclosed statements `<= eval_date` are missing, the detector **never returns `PASS`**. It returns `status="UNEVALUABLE"`, `verdict="UNEVALUABLE_MISSING_PIT_EVIDENCE"`, lists exact missing symbols/fields under `pit_audit.missing_pit_items`, and exits non-zero unless `--expect-unevaluable` is passed.

## 4. Freqtrade Native Market Boundaries

Freqtrade's official `lookahead-analysis` is built for cryptocurrency exchange (CCXT) OHLCV time series:
1. It does **not** natively connect to A-share exchanges (SSE/SZSE/BSE) or handle A-share adjustment factors / suspensions.
2. It does **not** natively model A-share `T+1` settlement, 10%/20%/30% price limits, or ST/delisting rules.
3. It checks indicators per individual pair rather than multi-stock cross-sectional fundamentals, industry percentile ranks, or announcement overlays.

Therefore, use **Freqtrade** for single-pair OHLCV indicator checks, **Hypothesis** for bi-temporal disclosure ingestion semantics, and **`a_share_slice_lookahead.py`** for A-share cross-sectional strategies.

## 5. Reproducible Commands (Set Environment Variables for Your Offline Workspace)

```bash
export EVAL_TOOLS_ROOT="${EVAL_TOOLS_ROOT:-./eval_workspace}"
export EVAL_VENV_HYPOTHESIS="${EVAL_VENV_HYPOTHESIS:-./.venv-hypothesis}"
export EVAL_VENV_FREQTRADE="${EVAL_VENV_FREQTRADE:-./.venv-freqtrade}"
export ASHARE_PIT_SNAPSHOT_DIR="${ASHARE_PIT_SNAPSHOT_DIR:-${EVAL_TOOLS_ROOT}/snapshots/a_share_cross_section_pit}"
export PIT_SAMPLE_DIR="${PIT_SAMPLE_DIR:-${EVAL_TOOLS_ROOT}/snapshots/pit_official_samples}"
export REPORT_DIR="${REPORT_DIR:-${EVAL_TOOLS_ROOT}/reports}"

# 1. Hypothesis PIT state machine (clean + 2 negative controls)
"${EVAL_VENV_HYPOTHESIS}/bin/python" eval_tools/pit_hypothesis/run_pit_check.py \
  --sample-dir "${PIT_SAMPLE_DIR}" --mode clean --seed 20261129 \
  --report-json "${REPORT_DIR}/hypothesis_pit_clean.json"

"${EVAL_VENV_HYPOTHESIS}/bin/python" eval_tools/pit_hypothesis/run_pit_check.py \
  --sample-dir "${PIT_SAMPLE_DIR}" --mode leak_future_visible --seed 20261129 --expect-fail \
  --report-json "${REPORT_DIR}/hypothesis_pit_neg_future_visible.json"

"${EVAL_VENV_HYPOTHESIS}/bin/python" eval_tools/pit_hypothesis/run_pit_check.py \
  --sample-dir "${PIT_SAMPLE_DIR}" --mode leak_watermark_breach --seed 20261129 --expect-fail \
  --report-json "${REPORT_DIR}/hypothesis_pit_neg_watermark.json"

# 2. A-share cross-section slice checker (clean + all negative/gate controls)
"${EVAL_VENV_HYPOTHESIS}/bin/python" eval_tools/a_share_slice/a_share_slice_lookahead.py \
  --snapshot-dir "${ASHARE_PIT_SNAPSHOT_DIR}" --strategy triple_lens_cross_section --messages on \
  --cutoff-date 2026-07-31 --top-n 10 --negative-control none \
  --report-json "${REPORT_DIR}/ashare_slice_clean.json"

for ctrl in shared-future-financials post-hoc-universe conflicting-disclosure-date conflicting-universe-effective-date future-return full-sample-zscore; do
  "${EVAL_VENV_HYPOTHESIS}/bin/python" eval_tools/a_share_slice/a_share_slice_lookahead.py \
    --snapshot-dir "${ASHARE_PIT_SNAPSHOT_DIR}" --strategy triple_lens_cross_section --messages off \
    --cutoff-date 2026-07-31 --top-n 10 --negative-control "${ctrl}" --expect-lookahead \
    --report-json "${REPORT_DIR}/ashare_slice_neg_${ctrl}.json"
done

"${EVAL_VENV_HYPOTHESIS}/bin/python" eval_tools/a_share_slice/a_share_slice_lookahead.py \
  --snapshot-dir "${ASHARE_PIT_SNAPSHOT_DIR}" --strategy triple_lens_cross_section --messages on \
  --cutoff-date 2026-07-31 --top-n 10 --negative-control post-cutoff-message --expect-lookahead \
  --report-json "${REPORT_DIR}/ashare_slice_neg_post_cutoff_message.json"

"${EVAL_VENV_HYPOTHESIS}/bin/python" eval_tools/a_share_slice/a_share_slice_lookahead.py \
  --snapshot-dir "${ASHARE_PIT_SNAPSHOT_DIR}" --strategy triple_lens_cross_section --messages off \
  --cutoff-date 2026-07-31 --top-n 10 --negative-control missing-pit-evidence --expect-unevaluable \
  --report-json "${REPORT_DIR}/ashare_slice_neg_missing_pit_evidence.json"

# 3. Freqtrade official lookahead-analysis (offline zero-key)
"${EVAL_VENV_FREQTRADE}/bin/python" eval_tools/freqtrade/run_freqtrade_lookahead.py \
  --freqtrade-bin "${EVAL_VENV_FREQTRADE}/bin/freqtrade" \
  --userdir "${EVAL_TOOLS_ROOT}/freqtrade_offline/user_data" \
  --config "${EVAL_TOOLS_ROOT}/freqtrade_offline/config_offline.json" \
  --strategy CleanPitStrategy --expect-bias false \
  --export-csv "${REPORT_DIR}/freqtrade_clean_lookahead.csv" \
  --report-json "${REPORT_DIR}/freqtrade_clean_lookahead.json"

"${EVAL_VENV_FREQTRADE}/bin/python" eval_tools/freqtrade/run_freqtrade_lookahead.py \
  --freqtrade-bin "${EVAL_VENV_FREQTRADE}/bin/freqtrade" \
  --userdir "${EVAL_TOOLS_ROOT}/freqtrade_offline/user_data" \
  --config "${EVAL_TOOLS_ROOT}/freqtrade_offline/config_offline.json" \
  --strategy FutureLeakNegativeControlStrategy --expect-bias true \
  --export-csv "${REPORT_DIR}/freqtrade_neg_future_leak_lookahead.csv" \
  --report-json "${REPORT_DIR}/freqtrade_neg_future_leak_lookahead.json"
```
