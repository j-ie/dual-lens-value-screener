from datetime import datetime
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import httpx
import pytest
from fastapi.testclient import TestClient

from value_screener.application import company_detail_query as detail_module
from value_screener.application.company_ai_analysis import build_analysis_context, context_hash_for
from value_screener.application.screening_service import ScreeningApplicationService
from value_screener.domain.research_guardrails import build_research_guardrails
from value_screener.domain.snapshot import StockFinancialSnapshot
from value_screener.infrastructure import tencent_live_quote_fetcher as tencent
from value_screener.interfaces.main import app


def quote_text(**overrides):
    fields = [""] * 53
    for i, value in {1: "中国平安", 2: "601318", 3: "51.88", 4: "51.78",
                     30: "20261016161452", 37: "342365", 39: "5.9", 46: "0.93"}.items():
        fields[i] = value
    for i, value in overrides.items():
        fields[int(i)] = value
    return 'v_sh601318="' + "~".join(fields) + '";'


def test_parse_quote_preserves_date_units_and_missing_values():
    result = tencent.parse_tencent_quote(quote_text(), "601318.SH")
    assert result["close"] == 51.88
    assert result["amount"] == 3423650
    assert result["amount_unit"] == "CNY_thousand"
    assert result["quote_at"] == "2026-10-16T16:14:52+08:00"
    assert result["trade_date"] == "20261016"
    assert result["quote_kind"] == "snapshot"
    assert result["open"] is None
    assert "vol" not in result and "pe_static" not in result
    assert tencent.parse_tencent_quote(quote_text(**{"37": ""}), "601318.SH")["amount"] is None


@pytest.mark.parametrize("text,code", [
    (quote_text(), "601318"), (quote_text(), "601318.HK"),
    (quote_text(), "000001.SZ"), ("v_sh601318=\"short\";", "601318.SH"),
    (quote_text(**{"2": "600000"}), "601318.SH"),
    (quote_text(**{"30": "20261016"}), "601318.SH"),
    (quote_text(**{"30": "20261316161452"}), "601318.SH"),
    (quote_text(**{"3": "NaN"}), "601318.SH"),
    (quote_text(**{"46": "inf"}), "601318.SH"),
    (quote_text(**{"3": "-1"}), "601318.SH"),
    (quote_text(**{"3": "0"}), "601318.SH"),
    (quote_text(**{"3": ""}), "601318.SH"),
    (quote_text(**{"3": "bad"}), "601318.SH"),
])
def test_reject_invalid_quote(text, code):
    with pytest.raises(ValueError):
        tencent.parse_tencent_quote(text, code)


@pytest.mark.parametrize("status", [200, 503])
def test_fetcher_http_boundary(monkeypatch, status):
    original = httpx.Client
    requests = []

    def handle(request):
        requests.append(request)
        return httpx.Response(status, content=quote_text().encode("gbk"))

    monkeypatch.setattr(tencent.httpx, "Client", lambda **kw: original(
        transport=httpx.MockTransport(handle), **kw))
    fetcher = tencent.TencentLiveQuoteFetcher(fetch_timeout_seconds=2)
    if status == 200:
        assert fetcher.fetch_daily_last_bar("601318.SH")["name"] == "中国平安"
    else:
        with pytest.raises(httpx.HTTPStatusError):
            fetcher.fetch_daily_last_bar("601318.SH")
    assert str(requests[0].url) == "https://qt.gtimg.cn/q=sh601318"
    with pytest.raises(ValueError):
        fetcher.fetch_daily_last_bar("bad")
    assert len(requests) == 1


@pytest.mark.parametrize("token,primary_fails", [(None, False), ("test", False), ("test", True)])
def test_primary_fallback_and_cache(monkeypatch, token, primary_fails):
    detail_module._quote_cache.clear()
    monkeypatch.setenv("VALUE_SCREENER_DETAIL_QUOTE_TTL_SECONDS", "60")
    primary = MagicMock()
    primary.fetch_daily_last_bar.return_value = {"close": 51.88, "trade_date": "20261016"}
    if primary_fails:
        primary.fetch_daily_last_bar.side_effect = TimeoutError("secret-bearing-url")
    fallback = MagicMock()
    fallback.fetch_daily_last_bar.return_value = tencent.parse_tencent_quote(quote_text(), "601318.SH")
    with patch.object(detail_module, "TushareLiveQuoteFetcher", return_value=primary), \
         patch.object(detail_module, "TencentLiveQuoteFetcher", return_value=fallback):
        result = detail_module._fetch_live_quote_block("601318.SH", token=token, sleep_s=0)
        cached = detail_module._fetch_live_quote_block("601318.SH", token=token, sleep_s=0)
    assert result == cached and result["ok"]
    assert result["data"]["source"] == ("tushare" if token and not primary_fails else "tencent")
    assert result["data"]["freshness"] == "unverified"
    assert fallback.fetch_daily_last_bar.call_count == (0 if token and not primary_fails else 1)
    assert "secret" not in str(result)


def test_both_providers_fail_without_caching_or_secret_leak(monkeypatch):
    detail_module._quote_cache.clear()
    monkeypatch.setenv("VALUE_SCREENER_DETAIL_QUOTE_TTL_SECONDS", "0")
    with patch.object(detail_module, "TushareLiveQuoteFetcher", side_effect=RuntimeError("secret")), \
         patch.object(detail_module, "TencentLiveQuoteFetcher", side_effect=RuntimeError("secret")):
        result = detail_module._fetch_live_quote_block("601318.SH", token="test", sleep_s=0)
    assert not result["ok"] and result["data"] is None
    assert "secret" not in str(result)
    assert not detail_module._quote_cache


@pytest.mark.parametrize("industry,sector", [("保险", "financial"), ("银行", "financial"),
                                            ("白酒", "general"), (None, "unknown")])
def test_guardrails_and_ai_context(industry, sector):
    guard = build_research_guardrails(industry)
    assert guard["sector"] == sector
    assert guard["verification_status"] == "not_cross_checked"
    assert guard["decision_status"] == "requires_research"
    if sector == "financial":
        assert "NCAV" in guard["restricted_metrics"]
        assert guard["dcf_use"] == "scenario_only_not_price_target"
    else:
        assert guard["restricted_metrics"] == []
    if industry == "保险":
        assert "核心及综合偿付能力" in guard["required_evidence"]
    detail = {"reference": {"industry": industry}, "run_snapshot": {}}
    ctx = build_analysis_context(detail)
    assert ctx["research_guardrails"] == guard
    alternative = build_analysis_context({"run_snapshot": {"industry": industry}})
    assert alternative["research_guardrails"] == guard
    assert context_hash_for(ctx) != context_hash_for({**ctx, "research_guardrails": {}})


def test_screening_retains_scores_and_adds_insurer_limits():
    snap = StockFinancialSnapshot(symbol="601318.SH", market_cap=939424e6, total_equity=1028084e6,
                                  net_income_ttm=159316e6, total_liabilities=12846874e6)
    result = ScreeningApplicationService().screen([snap], industry_by_symbol={snap.symbol: "保险"})[0]
    assert result["graham"] and result["buffett"]
    assert result["research_guardrails"]["score_use"] == "legacy_heuristic_only"


def test_detail_service_and_api_deliver_guardrails(monkeypatch):
    engine = MagicMock()
    repo = MagicMock()
    repo.get_run.return_value = SimpleNamespace(id=1, status="success", created_at=datetime(2026, 10, 18), finished_at=None)
    repo.get_result_row_for_run_symbol.return_value = {"symbol": "601318.SH", "industry": "保险"}
    ref = MagicMock()
    ref.fetch_one_by_ts_code.return_value = {"industry": "保险"}
    fs = MagicMock()
    fs.list_recent_income.return_value = []
    fs.list_recent_balance.return_value = []
    fs.list_recent_cashflow.return_value = []
    quote = {"ok": True, "fetched_at": "2026-10-18", "data": tencent.parse_tencent_quote(quote_text(), "601318.SH")}
    with patch.object(detail_module, "ScreeningRepository", return_value=repo), \
         patch.object(detail_module, "ReferenceMasterRepository", return_value=ref), \
         patch.object(detail_module, "FinancialStatementRepository", return_value=fs), \
         patch.object(detail_module, "enrich_screening_result_row", side_effect=lambda x: x), \
         patch.object(detail_module, "_fetch_live_quote_block", return_value=quote):
        payload = detail_module.CompanyDetailQueryService(engine).load(1, "601318.SH")
    assert payload["research_guardrails"]["industry"] == "保险"
    with patch("value_screener.interfaces.runs.get_engine", return_value=engine), \
         patch("value_screener.interfaces.runs.CompanyDetailQueryService.load", return_value=payload):
        response = TestClient(app).get("/api/v1/runs/1/companies/601318.SH/detail?include_persisted_ai=false")
    assert response.status_code == 200
    assert response.json()["research_guardrails"] == payload["research_guardrails"]
    assert build_analysis_context(response.json())["research_guardrails"]["sector"] == "financial"
