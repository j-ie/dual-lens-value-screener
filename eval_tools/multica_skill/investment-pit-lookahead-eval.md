---
name: investment-pit-lookahead-eval
description: Sanitized skill template for running Hypothesis PIT state machine, Freqtrade official lookahead-analysis, and A-share cross-section cutoff-slice verification (with upfront PIT evidence audit, conflict guards, and UNEVALUABLE gate) in an isolated offline environment.
---

# Investment Research PIT & Lookahead Evaluation Skill (Sanitized Template)

Use this evaluation toolchain whenever validating **Point-in-Time (PIT) disclosure ingestion**, **OHLCV technical indicator lookahead**, or **A-share cross-sectional cutoff-slice invariance** (including upfront financial/universe PIT evidence checks, date-conflict guards, and the `UNEVALUABLE` gate).

Configure environment variables (`${EVAL_TOOLS_ROOT}`, `${EVAL_VENV_HYPOTHESIS}`, `${EVAL_VENV_FREQTRADE}`, `${ASHARE_PIT_SNAPSHOT_DIR}`, `${PIT_SAMPLE_DIR}`, `${REPORT_DIR}`) for your isolated execution host before running.

## 1. Pinned Versions

- **Hypothesis + A-share slice venv (`${EVAL_VENV_HYPOTHESIS}`)**: `hypothesis==6.150.0`, `pytest==9.2.0`, `coverage==7.13.4`, `pydantic==2.12.5`, `SQLAlchemy==2.0.44` (`eval_tools/locks/hypothesis-requirements.lock`).
- **Freqtrade venv (`${EVAL_VENV_FREQTRADE}`)**: `freqtrade==2026.10`, `ccxt==4.5.94`, `TA-Lib==0.8.3.post1`, `pandas==3.1.1`, `numpy==2.5.5`, `pytest==9.2.0`, `coverage==7.13.4` (`eval_tools/locks/freqtrade-requirements.lock`).

## 2. PIT Evidence Audit, Conflict Guards & `UNEVALUABLE` Gate

1. **Financial Disclosure Evidence & Conflict Guard**:
   - Multi-period consolidated rows must include `published_at` / `ann_date` / `f_ann_date`, `report_period`, and `source_evidence`.
   - Visibility uses the conservative upper bound `max(published_at, ann_date, f_ann_date)`. Cross-cutoff date conflicts (e.g. `published_at` in July vs `f_ann_date` in October) are excluded from July TTM calculations AND blocked as `SHARED_FUTURE_FINANCIALS_DETECTED` (`conflicting_financial_disclosure_dates`).
   - Shared post-cutoff static financial snapshots are blocked as `SHARED_FUTURE_FINANCIALS_DETECTED` even when `max_score_diff == 0`.
2. **Universe Point-in-Time Evidence & Effective-Date Conflict Guard**:
   - Universe metadata must provide valid `evidence_type` and historical dates (`membership_as_of`, `effective_date`, `as_of_date`, `valid_from`) with `max(dates) <= min(eval_dates)` and `list_date <= min(eval_dates)`.
   - Cross-eval effective-date conflicts (e.g. `membership_as_of` in prior year vs `effective_date` in October) or post-hoc static lists are blocked as `POST_HOC_UNIVERSE_DETECTED` (`conflicting_universe_effective_dates` / `post_hoc_universe_detected`) even when `max_score_diff == 0`.
3. **`UNEVALUABLE` Gate**:
   - Missing financial/universe PIT evidence or missing disclosed statements `<= eval_date` never returns `PASS`; it emits `status="UNEVALUABLE"`, `verdict="UNEVALUABLE_MISSING_PIT_EVIDENCE"` and exits non-zero unless `--expect-unevaluable` is passed.

## 3. Standard Commands

```bash
# Hypothesis PIT (clean + 2 negative controls)
"${EVAL_VENV_HYPOTHESIS}/bin/python" eval_tools/pit_hypothesis/run_pit_check.py \
  --sample-dir "${PIT_SAMPLE_DIR}" --mode clean --seed 20261129 \
  --report-json "${REPORT_DIR}/hypothesis_pit_clean.json"

# Freqtrade official lookahead-analysis (clean + negative control)
"${EVAL_VENV_FREQTRADE}/bin/python" eval_tools/freqtrade/run_freqtrade_lookahead.py \
  --freqtrade-bin "${EVAL_VENV_FREQTRADE}/bin/freqtrade" \
  --userdir "${EVAL_TOOLS_ROOT}/freqtrade_offline/user_data" \
  --config "${EVAL_TOOLS_ROOT}/freqtrade_offline/config_offline.json" \
  --strategy CleanPitStrategy --expect-bias false \
  --export-csv "${REPORT_DIR}/freqtrade_clean_lookahead.csv" \
  --report-json "${REPORT_DIR}/freqtrade_clean_lookahead.json"

# A-share slice check: clean + conflict/shared-future/post-hoc/unevaluable controls
"${EVAL_VENV_HYPOTHESIS}/bin/python" eval_tools/a_share_slice/a_share_slice_lookahead.py \
  --snapshot-dir "${ASHARE_PIT_SNAPSHOT_DIR}" --strategy triple_lens_cross_section --messages on \
  --cutoff-date 2026-07-31 --negative-control none \
  --report-json "${REPORT_DIR}/ashare_slice_clean.json"

"${EVAL_VENV_HYPOTHESIS}/bin/python" eval_tools/a_share_slice/a_share_slice_lookahead.py \
  --snapshot-dir "${ASHARE_PIT_SNAPSHOT_DIR}" --strategy triple_lens_cross_section --messages off \
  --cutoff-date 2026-07-31 --negative-control conflicting-disclosure-date --expect-lookahead \
  --report-json "${REPORT_DIR}/ashare_slice_neg_conflicting_disclosure_date.json"

"${EVAL_VENV_HYPOTHESIS}/bin/python" eval_tools/a_share_slice/a_share_slice_lookahead.py \
  --snapshot-dir "${ASHARE_PIT_SNAPSHOT_DIR}" --strategy triple_lens_cross_section --messages off \
  --cutoff-date 2026-07-31 --negative-control conflicting-universe-effective-date --expect-lookahead \
  --report-json "${REPORT_DIR}/ashare_slice_neg_conflicting_universe_effective_date.json"
```

## 4. Safety Guardrails

- Never configure live exchange API keys, touch trading accounts, or write to live production databases or forward ledgers.
- Always work against frozen read-only SHA-256 verified snapshots in isolated directories.
- Require paired positive + negative control evidence (including `UNEVALUABLE` gate verification) in every evaluation report.
