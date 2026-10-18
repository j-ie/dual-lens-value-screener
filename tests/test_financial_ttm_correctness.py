"""Cumulative statements must describe one year of flows, not four YTD totals."""
import json
from datetime import datetime, timezone
from unittest.mock import MagicMock

import pandas as pd
import pytest

from value_screener.application.investment_quality_run_context import sum_latest_n, sum_latest_n_first_key
from value_screener.domain.financial_ttm import cumulative_ttm
from value_screener.domain.snapshot import StockFinancialSnapshot
from value_screener.infrastructure.akshare_provider import AkShareAShareProvider, _ttm_sum
from value_screener.infrastructure.asof_fundamental_repository import AsOfFundamentalRepository
from value_screener.infrastructure.financial_snapshot_repository import FinancialSnapshotRepository, SNAPSHOT_CALCULATION_VERSION
from value_screener.infrastructure.tushare_provider import TushareAShareProvider, _DailyBasicMaps, _sum_last_n


@pytest.mark.parametrize("rows, expected", [
    ([], None),
    ([{"end_date": "bad", "v": 4}, {"end_date": "20240231", "v": 5}, {"end_date": "20240531", "v": 6}], None),
    ([{"end_date": "20241231", "v": 100}, {"end_date": "20240930", "v": 75}, {"end_date": "20240630", "v": 50}, {"end_date": "20240331", "v": 25}], 100),
    ([{"end_date": "20250331", "v": 30}, {"end_date": "20241231", "v": 100}, {"end_date": "20240331", "v": 25}], 105),
    ([{"end_date": "20250331", "v": 30}, {"end_date": "20241231", "v": 100}], None),
    ([{"end_date": "2025-03-31", "v": 0}, {"end_date": "20241231", "v": 0}, {"end_date": "20240331", "v": 10}], -10),
    ([{"end_date": "20241231", "v": 0}], 0),
    ([{"end_date": "20241231", "v": "nan"}], None),
    ([{"end_date": "20241231", "v": "inf"}], None),
    ([{"end_date": "20241231", "v": "bad"}], None),
    ([{"end_date": "20241231", "v": 100, "report_type": "1", "ann_date": "20250301"}, {"end_date": "20241231", "v": 105, "report_type": 4.0, "f_ann_date": "20250302"}, {"end_date": "20241231", "v": 999, "report_type": 2}, {"end_date": "20241231", "v": 888, "report_type": 6}], 105),
])
def test_cumulative_ttm_periods_missing_values_and_report_types(rows, expected):
    assert cumulative_ttm(rows, "v") == expected
    assert cumulative_ttm(reversed(rows), "v") == expected


def test_provider_and_db_wrappers_share_period_math():
    rows = [
        {"end_date": "20250331", "total_revenue": 30, "revenue": 999},
        {"end_date": "20241231", "revenue": 100},
        {"end_date": "20240331", "revenue": 25},
    ]
    assert cumulative_ttm(rows, ("total_revenue", "revenue")) == 105
    assert _sum_last_n(pd.DataFrame(rows), ("total_revenue", "revenue"), 4) == 105
    assert sum_latest_n_first_key(rows, ("total_revenue", "revenue")) == 105
    assert sum_latest_n([{"end_date": "20241231", "v": 100}], "v") == 100
    assert _sum_last_n(None, "v", 4) is None
    assert _sum_last_n(pd.DataFrame(), "v", 4) is None
    assert _ttm_sum(pd.DataFrame([{"报告期": "20241231", "归母利润": 0}]), ("归母利润",)) == 0
    assert _ttm_sum(None, ("归母利润",)) is None
    assert _ttm_sum(pd.DataFrame([{"归母利润": 100}]), ("归母利润",)) is None
    assert _ttm_sum(pd.DataFrame([{"报告期": "20241231"}]), ("归母利润",)) is None


def test_tushare_fetch_uses_cumulative_history_and_zero():
    api = MagicMock()
    api.balancesheet.return_value = pd.DataFrame([{"end_date": "20250331", "total_hldr_eqy_exc_min_int": 500}])
    api.income.return_value = pd.DataFrame([
        {"end_date": "20250331", "n_income_attr_p": 30, "total_revenue": 300},
        {"end_date": "20241231", "n_income_attr_p": 100, "total_revenue": 1000},
        {"end_date": "20240331", "n_income_attr_p": 25, "total_revenue": 250},
    ])
    api.cashflow.return_value = pd.DataFrame([{"end_date": "20241231", "n_cashflow_act": 0}])
    provider = TushareAShareProvider.__new__(TushareAShareProvider)
    provider._api = MagicMock(return_value=api)
    snap = provider._fetch_one("600036.SH", "20250601", _DailyBasicMaps({"600036.SH": 100}, {}, {}, {}))
    assert (snap.net_income_ttm, snap.revenue_ttm, snap.operating_cash_flow_ttm) == (105, 1050, 0)
    assert api.income.call_args.kwargs["limit"] >= 5
    assert api.cashflow.call_args.kwargs["limit"] >= 5


def test_akshare_fetch_keeps_attributable_profit_separate():
    provider = AkShareAShareProvider.__new__(AkShareAShareProvider)
    provider._ak = MagicMock()
    provider._ak.stock_balance_sheet_by_report_em.return_value = pd.DataFrame([{"报告期": "20241231", "股东权益合计": 500}])
    provider._ak.stock_profit_sheet_by_report_em.return_value = pd.DataFrame([
        {"报告期": "20250331", "归属于母公司所有者的净利润": 30, "净利润": 999, "营业总收入": 300},
        {"报告期": "20241231", "归属于母公司所有者的净利润": 100, "净利润": 999, "营业总收入": 1000},
        {"报告期": "20240331", "归属于母公司所有者的净利润": 25, "净利润": 999, "营业总收入": 250},
    ])
    provider._ak.stock_cash_flow_sheet_by_report_em.return_value = pd.DataFrame([{"报告期": "20241231", "经营活动产生的现金流量净额": 0}])
    snap = provider._fetch_one("600036.SH", {"600036.SH": 1000}, {}, "20250601")
    assert (snap.net_income_ttm, snap.revenue_ttm, snap.operating_cash_flow_ttm) == (105, 1050, 0)


def test_asof_repository_preserves_true_zero_and_uses_ttm():
    repo = AsOfFundamentalRepository(MagicMock())
    repo.list_universe = MagicMock(return_value=["600036.SH"])
    income = [{"end_date": "20241231", "n_income_attr_p": 0, "revenue": 100}]
    repo._latest_visible_row = MagicMock(side_effect=[income, [{"total_hldr_eqy_exc_min_int": 500}], [{"end_date": "20241231", "n_cashflow_act": 0}]])
    facts, stats = repo.build_asof_fact_map(MagicMock(), "20250601")
    assert facts["600036.SH"]["net_income_ttm"] == 0
    assert facts["600036.SH"]["operating_cash_flow_ttm"] == 0
    assert facts["600036.SH"]["revenue_ttm"] == 100
    assert stats["ok_symbols"] == 1
    assert repo._latest_visible_row.call_args_list[0].kwargs["limit"] >= 5
    assert repo._latest_visible_row.call_args_list[2].kwargs["limit"] >= 5


@pytest.mark.parametrize("raw, valid", [
    ({"net_income_ttm": 250}, False),
    ({"_calculation_version": SNAPSHOT_CALCULATION_VERSION, "net_income_ttm": 100}, True),
    (json.dumps({"_calculation_version": SNAPSHOT_CALCULATION_VERSION}), True),
    (123, False),
])
def test_snapshot_cache_rejects_old_calculation_without_deleting(raw, valid):
    repo = FinancialSnapshotRepository(MagicMock())
    conn = MagicMock()
    conn.execute.return_value.first.return_value = (raw, datetime.now(timezone.utc))
    assert (repo.get_latest_valid_json(conn, "600036.SH", ttl_seconds=300) is not None) is valid
    conn.execute.assert_called_once()


def test_new_snapshot_cache_writes_calculation_version():
    conn = MagicMock()
    FinancialSnapshotRepository(MagicMock()).upsert_snapshot(conn, StockFinancialSnapshot(symbol="600036.SH", market_cap=100))
    statement = conn.execute.call_args.args[0]
    assert statement.compile().params["snapshot_json"]["_calculation_version"] == SNAPSHOT_CALCULATION_VERSION
