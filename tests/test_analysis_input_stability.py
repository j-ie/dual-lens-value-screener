from copy import deepcopy
from unittest.mock import MagicMock, patch

import pytest

from value_screener.application import company_ai_analysis as ai
from value_screener.application import investment_quality_run_context as iq
from value_screener.infrastructure.settings import CompanyAiAnalysisSettings


def test_ai_output_and_fetch_clock_do_not_change_model_input():
    detail = {"run_snapshot": {"symbol": "600036.SH", "graham_score": 50},
              "live_quote": {"ok": True, "fetched_at": "first", "data": {"close": 40, "trade_date": "20261016"}}}
    before = ai.build_analysis_context(detail)
    before_hash = ai.context_hash_for(before)
    detail["run_snapshot"].update(ai_score=90, opportunity_score=80, ai_persist_id=3,
        ai_analysis_date="2026-10-18", ai_run_id=2, ai_summary_preview="previous judgment")
    detail["live_quote"]["fetched_at"] = "second"
    original = deepcopy(detail)
    after = ai.build_analysis_context(detail)
    assert before_hash == ai.context_hash_for(after)
    assert "previous judgment" not in ai._canonical_context_json(after)
    assert detail == original
    stable_hash = ai.context_hash_for(after)
    detail["live_quote"]["data"]["close"] = 41
    assert stable_hash != ai.context_hash_for(ai.build_analysis_context(detail))
    detail["live_quote"]["data"]["close"] = 40
    detail["financials"] = {"income": [{"n_income_attr_p": 100}]}
    assert stable_hash != ai.context_hash_for(ai.build_analysis_context(detail))


def test_repeat_analysis_reuses_cache_after_report_is_saved():
    service = ai.CompanyAiAnalysisApplicationService(MagicMock())
    service._detail = MagicMock()
    service._detail.load.side_effect = [
        {"run_snapshot": {"symbol": "600036.SH"}, "reference": {"industry": "银行"}},
        {"run_snapshot": {"symbol": "600036.SH", "ai_score": 70, "ai_summary_preview": "new"}, "reference": {"industry": "银行"}},
    ]
    service._ai_repo = MagicMock()
    result = ai.LlmCompanyAnalysisSchema(summary="摘要", key_metrics_commentary="指标",
        risks="风险", alignment_with_scores="对照", narrative_markdown="正文", ai_score=70, opportunity_score=None)
    cache = {}
    settings = CompanyAiAnalysisSettings(True, None, None, "test", 60, 30, "codex")
    with patch.object(CompanyAiAnalysisSettings, "from_env", return_value=settings), patch.object(ai, "compute_investment_quality_for_run_symbol", return_value={}), patch.object(ai, "_invoke_structured_llm", return_value=result) as invoke, patch.object(ai, "ai_cache_get", side_effect=lambda key: deepcopy(cache.get(key))), patch.object(ai, "ai_cache_set", side_effect=lambda key, body, ttl: cache.update({key: deepcopy(body)})):
        first = service.analyze(2, "600036.SH")
        second = service.analyze(2, "600036.SH")
    assert first["meta"]["cached"] is False
    assert second["meta"]["cached"] is True
    invoke.assert_called_once()
    service._ai_repo.upsert.assert_called_once()


@pytest.mark.parametrize("state", ["missing", "null", "zero", "loss"])
def test_hydration_fills_only_missing_values_without_mutating_snapshot(state):
    expected = {"market_cap": 900, "total_current_assets": 100, "total_current_liabilities": 20,
        "total_liabilities": 40, "total_equity": 60, "interest_bearing_debt": 5,
        "net_income_ttm": 10, "revenue_ttm": 80, "operating_cash_flow_ttm": 15, "dv_ratio": 2, "dv_ttm": 3}
    frozen = {} if state == "missing" else dict.fromkeys(expected, {"null": None, "zero": 0, "loss": -5}[state])
    row = {"run_fact_json": frozen, "market_cap": 900, "provenance_json": {"dv_ratio": 2, "dv_ttm": 3}}
    original = deepcopy(row)
    with patch.object(iq, "FinancialStatementRepository") as fs, patch.object(iq, "ReferenceMasterRepository") as ref:
        ref.return_value.fetch_one_by_ts_code.return_value = {"industry": "银行"}
        fs.return_value.list_recent_balance.return_value = [{"total_cur_assets": 100, "total_cur_liab": 20, "total_liab": 40, "total_hldr_eqy_exc_min_int": 60, "st_borr": 5}]
        fs.return_value.list_recent_income.return_value = [{"end_date": "20251231", "n_income_attr_p": 10, "total_revenue": 80}]
        fs.return_value.list_recent_cashflow.return_value = [{"end_date": "20251231", "n_cashflow_act": 15}]
        actual, industry = iq.hydrate_run_fact_from_db(conn=MagicMock(), ts_code="600036.SH", row=row)
    assert actual == (expected if state in ("missing", "null") else frozen)
    assert industry == "银行"
    assert row == original
