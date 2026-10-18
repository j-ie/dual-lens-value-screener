"""Financial-sector exclusions apply consistently to calculation, API and ranking."""
from dataclasses import replace
from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine

from value_screener.application import investment_quality_run_context as run_context
from value_screener.application.dcf_company_valuation import build_company_dcf_payload
from value_screener.application.investment_quality_view import build_investment_quality_from_snapshot
from value_screener.application.persist_screening_run import _rows_from_screening_results
from value_screener.application.screening_service import ScreeningApplicationService
from value_screener.domain.assessment_coverage import dual_lens_coverage_ok
from value_screener.domain.combined_ranking_params import CombinedRankingParams
from value_screener.domain.dcf_sector_policy import FINANCIAL_INDUSTRIES
from value_screener.domain.investment_quality import InvestmentQualityAnalyzer
from value_screener.domain.snapshot import StockFinancialSnapshot
from value_screener.infrastructure.screening_repository import ScreeningRepository
from value_screener.infrastructure.screening_schema import metadata, screening_result, screening_run, security_reference
from value_screener.infrastructure.settings import DcfValuationSettings
from value_screener.interfaces import investment_quality as api


def snapshot():
    return StockFinancialSnapshot(symbol="600036.SH", market_cap=1000, total_current_assets=900,
        total_current_liabilities=100, total_liabilities=900, total_equity=500,
        net_income_ttm=100, operating_cash_flow_ttm=150, revenue_ttm=500, interest_bearing_debt=10)


@pytest.mark.parametrize("industry", sorted(FINANCIAL_INDUSTRIES))
def test_financial_scoring_and_persistence_are_ineligible(industry):
    snap = snapshot()
    result = ScreeningApplicationService().screen([snap], industry_by_symbol={snap.symbol: industry}, parallel=False)[0]
    iq = result["investment_quality"]
    assert iq["decision"] == "not_applicable"
    assert iq["total_score"] is None and iq["is_undervalued"] is None and iq["is_worth_buy"] is None
    assert set(iq["module_scores"].values()) == {None}
    assert iq["risk_flags"] == []
    assert not any("覆盖短期债务" in reason or "匹配良好" in reason for reason in iq["reasons"])
    assert not dual_lens_coverage_ok(result["graham"], result["buffett"])
    assert result["research_guardrails"]["sector"] == "financial"
    row = _rows_from_screening_results([result], CombinedRankingParams.from_env())[0]
    assert row["coverage_ok"] is False


def test_snapshot_does_not_invent_cash_short_debt_or_deducted_profit():
    iq = build_investment_quality_from_snapshot(InvestmentQualityAnalyzer(), snapshot(), industry="白酒")
    assert iq["decision"] == "insufficient_data"
    assert iq["is_worth_buy"] is None and iq["is_undervalued"] is None
    assert iq["module_scores"]["growth"] is None and iq["module_scores"]["profitability"] is None
    assert iq["total_score"] == sum(value for value in iq["module_scores"].values() if value is not None)
    assert set(iq["metadata"]["missing_fields"]) == {"cash", "short_debt", "non_recurring_net_profit", "comparable_history"}
    assert not any("现金可覆盖" in reason for reason in iq["reasons"])


@pytest.mark.parametrize("income", [None, [], [{"end_date": "20250331", "n_income_attr_p": 100}], [{"end_date": "20241231", "n_income_attr_p": None}]])
def test_financial_dcf_never_falls_back_to_operating_cashflow(income):
    shares = MagicMock(return_value=100)
    settings = replace(DcfValuationSettings.from_env(), enabled=True, infer_stage1_enabled=False)
    result = build_company_dcf_payload(cashflow_rows=[{"end_date": "20241231", "n_cashflow_act": 10000}],
        balance_rows=[{"end_date": "20241231", "total_liab": 1000, "money_cap": 100}],
        income_rows=income, industry="银行", settings=settings, wacc_override=None,
        stage1_override=None, terminal_override=None, fetch_total_shares=shares)
    assert result["ok"] is False and result["values"] is None
    assert result["skip_reason"] == "insufficient_financial_income"
    assert "不以经营现金流替代" in result["message"]
    shares.assert_not_called()


def test_single_api_resolves_missing_industry_from_reference():
    app = FastAPI()
    app.include_router(api.router)
    reference = MagicMock()
    reference.fetch_one_by_ts_code.return_value = {"industry": "银行"}
    with patch.object(api, "get_engine", return_value=MagicMock()), patch.object(api, "ReferenceMasterRepository", return_value=reference):
        response = TestClient(app).post("/api/v1/investment-quality/single", json={"item": snapshot().model_dump()})
    assert response.status_code == 200
    assert response.json()["industry"] == "银行"
    assert response.json()["investment_quality"]["decision"] == "not_applicable"
    assert reference.fetch_one_by_ts_code.call_args.args[1] == "600036.SH"


def test_industry_explicit_and_missing_reference_paths():
    with patch.object(api, "get_engine") as engine:
        assert api._resolve_single_industry("600036.SH", " 银行 ") == "银行"
        engine.assert_not_called()
    with patch.object(api, "get_engine", side_effect=RuntimeError("unavailable")):
        assert api._resolve_single_industry("600036.SH", None) is None
    with patch.object(api, "get_engine", return_value=MagicMock()), patch.object(api, "ReferenceMasterRepository") as reference:
        reference.return_value.fetch_one_by_ts_code.return_value = None
        assert api._resolve_single_industry("600036.SH", " ") is None


def test_financial_run_quality_needs_no_nonfinancial_proxies():
    row = {"symbol": "600036.SH", "market_cap": 1000}
    with patch.object(run_context, "ScreeningRepository") as repo, patch.object(run_context, "hydrate_run_fact_from_db", return_value=({"market_cap": 1000}, "银行")), patch.object(run_context, "enrich_run_fact_from_provider_snapshot") as enrich:
        repo.return_value.get_result_row_for_run_symbol.return_value = row
        result = run_context.compute_investment_quality_for_run_symbol(MagicMock(), 1, "600036.SH")
    assert result["decision"] == "not_applicable"
    assert result["total_score"] is None
    enrich.assert_not_called()


def test_db_hydration_requests_matching_prior_year_periods():
    fs = MagicMock()
    fs.list_recent_balance.return_value = []
    fs.list_recent_income.return_value = [{"end_date": "20241231", "n_income_attr_p": 100, "total_revenue": 500}]
    fs.list_recent_cashflow.return_value = [{"end_date": "20241231", "n_cashflow_act": 120}]
    with patch.object(run_context, "FinancialStatementRepository", return_value=fs), patch.object(run_context, "ReferenceMasterRepository") as reference:
        reference.return_value.fetch_one_by_ts_code.return_value = {"industry": "白酒"}
        fact, industry = run_context.hydrate_run_fact_from_db(conn=MagicMock(), ts_code="600036.SH", row={"market_cap": 1000})
    assert (fact["net_income_ttm"], fact["revenue_ttm"], fact["operating_cash_flow_ttm"], industry) == (100, 500, 120, "白酒")
    assert fs.list_recent_income.call_args.kwargs["limit"] >= 5
    assert fs.list_recent_cashflow.call_args.kwargs["limit"] >= 5


@pytest.mark.parametrize("sort_key", ["combined", "buffett", "graham", "third_lens", "triple"])
def test_old_financial_rows_are_excluded_at_all_rule_ranking_entrypoints(sort_key):
    engine = create_engine("sqlite://")
    raw = engine.raw_connection()
    raw.create_collation("utf8mb4_unicode_ci", lambda a, b: (a > b) - (a < b))
    raw.close()
    metadata.create_all(engine)
    ranking = CombinedRankingParams(.5, .5, None, None, None, "sum_bg")
    repo = ScreeningRepository(engine)
    now = datetime.now(timezone.utc)
    with engine.begin() as conn:
        conn.execute(screening_run.insert().values(id=1, external_uuid="correctness", status="success", created_at=now))
        for index, industry in enumerate([*sorted(FINANCIAL_INDUSTRIES), "白酒"], 1):
            symbol = f"{index:06d}.SH"
            conn.execute(security_reference.insert().values(ts_code=symbol, industry=" " + industry + " ", synced_at=now))
            conn.execute(screening_result.insert().values(id=index, run_id=1, symbol=symbol, graham_score=100,
                buffett_score=100, graham_json={}, buffett_json={}, coverage_ok=True))
        expected = ["000006.SH"]
        assert repo.list_top_symbols_by_combined(conn, 1, ranking=ranking, limit=20) == expected
        assert repo.list_top_symbols_weighted_desc_coverage_only(conn, 1, ranking=ranking, limit=20) == expected
        page = repo.page_results(conn, 1, sort_key=sort_key, order="desc", page=1, page_size=20, ranking=ranking)
        assert page.total == 1 and [item["symbol"] for item in page.items] == expected
        browse = repo.page_results(conn, 1, sort_key="industry", order="asc", page=1, page_size=20, ranking=ranking)
        assert browse.total == 6
        financial = repo.get_result_row_for_run_symbol(conn, 1, "000001.SH", ranking=ranking)
        assert financial["coverage_ok"] is False
        assert financial["research_guardrails"]["sector"] == "financial"
    engine.dispose()
