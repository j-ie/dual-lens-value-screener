import pytest

from value_screener.domain.investment_quality import CompanyFinancials, InvestmentQualityAnalyzer


@pytest.mark.parametrize("fields", [{}, {"cash": (20,)}, {"short_debt": (10,)}])
def test_missing_cash_or_debt_does_not_imply_coverage_or_shortfall(fields):
    result = InvestmentQualityAnalyzer().analyze(CompanyFinancials(name="missing", **fields))
    assert result.module_scores["balance_sheet"] == 0
    assert "现金/短期债务数据不足，未评价覆盖能力" in result.reasons
    assert not any(flag.code == "cash_short_debt_mismatch" for flag in result.risk_flags)


@pytest.mark.parametrize("fields", [{"net_profit": (10,)}, {"operating_cashflow": (10,)}, {}])
def test_missing_cashflow_or_profit_does_not_imply_weak_cash_conversion(fields):
    result = InvestmentQualityAnalyzer().analyze(CompanyFinancials(name="missing", **fields))
    assert result.module_scores["cashflow"] == 0
    assert "经营现金流/净利润数据不足，未评价匹配程度" in result.reasons
    assert not any(flag.code == "weak_non_recurring_profit" for flag in result.risk_flags)


@pytest.mark.parametrize("cash,debt,expected", [(0, 0, 2), (0, 10, -2), (20, 10, 2)])
def test_reported_zero_is_data_not_missing(cash, debt, expected):
    result = InvestmentQualityAnalyzer().analyze(CompanyFinancials(
        name="zero", cash=(cash,), short_debt=(debt,), net_profit=(10,), operating_cashflow=(0,)))
    assert result.module_scores["balance_sheet"] == expected
    assert result.module_scores["cashflow"] == -2
    assert "经营现金流明显弱于净利润" in result.reasons


@pytest.mark.parametrize("fields,expected", [
    ({"net_assets": (100,)}, 0),
    ({"net_assets": (100,), "goodwill": (0,)}, 1),
    ({"asset_liability_ratio": (0,)}, 1),
])
def test_absent_goodwill_and_leverage_do_not_earn_points(fields, expected):
    result = InvestmentQualityAnalyzer().analyze(CompanyFinancials(name="sparse", **fields))
    assert result.module_scores["balance_sheet"] == expected
