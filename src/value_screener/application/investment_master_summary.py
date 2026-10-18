from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any, Literal

from pydantic import BaseModel, Field, ValidationError, field_validator

from value_screener.infrastructure.settings import CompanyAiAnalysisSettings
from value_screener.domain.research_guardrails import build_research_guardrails
from value_screener.infrastructure.structured_analysis import (
    StructuredAnalysisUnavailableError,
    invoke_structured_analysis,
)

PROMPT_VERSION = "investment-master-v2-correctness"

_SYSTEM_PROMPT_ZH = """你是“投资大师”研究助手，只能基于输入 JSON 输出价值投资风格结论。

硬性规则：
1. 先风险后收益，先讨论安全边际，再讨论潜在回报。
2. 必须区分事实与判断：facts 只写输入中可验证字段，judgments 写推断。
3. 必须输出仓位建议、买入触发区间、退出条件、反方观点。
4. 不得使用“必涨/稳赚/无风险”等确定性措辞，必须使用条件化表达。
5. 禁止编造输入 JSON 中不存在的数据。
6. 输出中文，面向个人投研复盘，不构成投资建议。
7. research_guardrails 优先于仓位和买入区间要求：金融行业通用评分不适用，不得根据其或简化DCF生成目标价、买入结论或仓位建议；相关字段应写无法判断及尚缺证据。not_cross_checked 不代表双源核验。
8. investment_quality 为 not_applicable 或 insufficient_data 时不得把 null 当零分或否定结论；单期指标小计不能代替完整质量判断。
"""


class BuyTriggerZone(BaseModel):
    ideal: str = Field(description="理想买入区间或条件")
    acceptable: str = Field(description="可接受买入区间或条件")


class InvestmentMasterSummary(BaseModel):
    style: Literal["value-investing"] = "value-investing"
    conclusion: str = Field(description="一句话结论")
    valuation_view: str = Field(description="估值与安全边际判断")
    position_advice: str = Field(description="仓位建议，例如观察仓/试探仓/标准仓")
    buy_trigger_zone: BuyTriggerZone
    exit_conditions: list[str] = Field(min_length=1, description="退出条件列表")
    counter_arguments: list[str] = Field(min_length=1, description="反方观点列表")
    watch_items: list[str] = Field(min_length=1, description="后续跟踪清单")
    facts: list[str] = Field(min_length=1, description="事实依据列表")
    judgments: list[str] = Field(min_length=1, description="分析判断列表")
    confidence: Literal["high", "medium", "low"] = "medium"
    disclaimer: str = "仅供个人投研复盘，不构成投资建议。"

    @field_validator("position_advice")
    @classmethod
    def validate_position_advice(cls, v: str) -> str:
        s = v.strip()
        if not s:
            raise ValueError("position_advice 不能为空")
        return s


class InvestmentMasterSummaryError(Exception):
    pass


class InvestmentMasterUnavailableError(InvestmentMasterSummaryError):
    pass


@dataclass(frozen=True, slots=True)
class InvestmentMasterSummaryResult:
    summary: InvestmentMasterSummary
    prompt_version: str
    model: str


def _invoke_structured_summary(*, settings: CompanyAiAnalysisSettings, context_json: str) -> InvestmentMasterSummary:
    try:
        return invoke_structured_analysis(
            settings=settings, system_prompt=_SYSTEM_PROMPT_ZH,
            context_json=context_json, schema=InvestmentMasterSummary,
        )
    except StructuredAnalysisUnavailableError as exc:
        raise InvestmentMasterUnavailableError(str(exc)) from exc
    except Exception as exc:  # noqa: BLE001
        raise InvestmentMasterSummaryError("AI 总结生成失败，请稍后重试") from exc


def summarize_investment_master(
    context: dict[str, Any],
    *,
    invoke_fn: Any = None,
) -> InvestmentMasterSummaryResult:
    settings = CompanyAiAnalysisSettings.from_env()
    if not settings.is_ready():
        raise InvestmentMasterUnavailableError("AI 配置未就绪，请检查 VALUE_SCREENER_AI_* 环境变量")

    guardrails = build_research_guardrails(context.get("industry"))
    context_json = json.dumps({**context, "research_guardrails": guardrails}, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    invoker = invoke_fn or _invoke_structured_summary
    try:
        summary = invoker(settings=settings, context_json=context_json)
    except ValidationError as exc:
        raise InvestmentMasterSummaryError(f"AI 输出结构校验失败: {exc}") from exc
    if guardrails["sector"] == "financial":
        summary = summary.model_copy(update={
            "conclusion": "金融行业通用质量模型不适用，安全边际尚无法判断。",
            "valuation_view": "简化DCF仅为假设情景；需行业估值、信用风险和资本约束证据。",
            "position_advice": "无法生成仓位建议，待行业专项研究。",
            "buy_trigger_zone": BuyTriggerZone(ideal="无法判断，需补齐行业估值证据", acceptable="无法判断，需验证资本与风险约束"),
            "confidence": "low",
        })
    return InvestmentMasterSummaryResult(
        summary=summary,
        prompt_version=PROMPT_VERSION,
        model=settings.model or "",
    )
