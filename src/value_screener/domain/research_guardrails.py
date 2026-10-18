"""Research constraints inspired by AI Berkshire's financial-data checklist.

These describe evidence limits, never a replacement investment score.
"""
from __future__ import annotations

from value_screener.domain.dcf_sector_policy import DcfSectorKind, resolve_dcf_sector_kind


def build_research_guardrails(industry: str | None) -> dict:
    financial = resolve_dcf_sector_kind(industry) == DcfSectorKind.FINANCIAL
    insurance = (industry or "").strip() == "保险"
    return {
        "industry": industry,
        "sector": "unknown" if not industry else resolve_dcf_sector_kind(industry).value,
        "verification_status": "not_cross_checked",
        "verification_note": "主备数据源切换不是双源核验；未完成同期间、同单位、同口径核对。",
        "quote_date_rule": "使用 trade_date/quote_at 判断行情时点，fetched_at 只表示获取时间；未核对交易日历不得声称最新。",
        "score_use": "legacy_heuristic_only" if financial else "screening_only",
        "restricted_metrics": (
            ["NCAV", "current_ratio", "debt_to_equity", "ocf_to_net_income"]
            if financial else []
        ),
        "industry_note": (
            "金融企业保单/存款等负债与经营现金流有特殊含义，通用 Graham/Buffett 分数不能用于直接判断财务差或安全边际。"
            if financial else "通用评分仅作初筛；行业未知时应先补充行业，不推定全部指标适用。"
        ),
        "required_evidence": (
            ["归母营运利润", "新业务价值及价值率", "内含价值及敏感性", "核心及综合偿付能力", "资产负债匹配及投资资产质量"]
            if insurance else ["原始财报", "同口径独立来源", "行业适用性"]
        ),
        "dcf_use": "scenario_only_not_price_target" if financial else "assumption_dependent",
        "decision_status": "requires_research",
    }
