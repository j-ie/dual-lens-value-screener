"""Reviewed bank disclosures with explicit entity, period and regulatory basis."""
from __future__ import annotations

import json
from pathlib import Path

from value_screener.domain.insurance_research import InsuranceDisclosure, InsuranceMetric


class BankMetric(InsuranceMetric):
    category: str
    period: str
    annualization: str
    comparison: str


class BankDisclosure(InsuranceDisclosure):
    metrics: list[BankMetric]


def build_bank_research(ts_code: str, industry: str | None) -> dict | None:
    if industry != "银行":
        return None
    try:
        records = json.loads((Path(__file__).with_name("data") / "bank_disclosures.json").read_text(encoding="utf-8"))
        record = next((row for row in records if row["ts_code"] == ts_code), None)
        disclosure = BankDisclosure.model_validate(record) if record else None
    except (OSError, ValueError, KeyError):
        return {"status": "unavailable", "message": "银行公告数据暂不可用，不能推定指标正常。"}
    if disclosure is None:
        return {"status": "missing", "message": "尚未收录该公司银行公告，请补充带报告期和来源的专用指标。"}
    return dict(disclosure.model_dump(mode="json"), status="available",
                verification_status="primary_source_only", update_mode="reviewed_disclosure_snapshot",
                decision_status="requires_research")
