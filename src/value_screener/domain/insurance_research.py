"""Dated, source-backed insurance disclosures; never a synthetic buy score."""
from __future__ import annotations

import json
from datetime import date
from decimal import Decimal
from pathlib import Path

from pydantic import BaseModel, Field


class InsuranceMetric(BaseModel):
    key: str
    label: str
    value: Decimal = Field(allow_inf_nan=False)
    unit: str
    scope: str
    basis: str
    page: int = Field(ge=1)


class InsuranceDisclosure(BaseModel):
    ts_code: str = Field(pattern=r"^\d{6}\.(SH|SZ)$")
    report_date: date
    published_at: date
    reviewed_at: date
    source_url: str = Field(pattern=r"^https://")
    source_title: str
    metrics: list[InsuranceMetric]
    limitations: list[str]


def build_insurance_research(ts_code: str, industry: str | None, quote: dict) -> dict | None:
    if industry != "保险":
        return None
    path = Path(__file__).with_name("data") / "insurance_disclosures.json"
    try:
        records = json.loads(path.read_text(encoding="utf-8"))
        record = next((x for x in records if x["ts_code"] == ts_code), None)
        disclosure = InsuranceDisclosure.model_validate(record) if record else None
    except (OSError, ValueError, KeyError):
        return {"status": "unavailable", "message": "保险公告数据暂不可用，不能推定指标正常。"}
    if disclosure is None:
        return {"status": "missing", "message": "尚未收录该公司保险公告，请补充带报告期和来源的专用指标。"}
    result = disclosure.model_dump(mode="json")
    result.update(status="available", verification_status="primary_source_only",
                  update_mode="reviewed_disclosure_snapshot", decision_status="requires_research")
    data = quote.get("data") or {}
    ev = next((m.value for m in disclosure.metrics if m.key == "group_ev_per_share"), None)
    price = data.get("close")
    result["price_to_ev"] = None
    if quote.get("ok") and price is not None and ev is not None and ev > 0:
        price_decimal = Decimal(str(price))
        if price_decimal.is_finite() and price_decimal > 0:
            result["price_to_ev"] = {
                "value": str((price_decimal / ev).quantize(Decimal("0.0001"))),
                "quote_date": data.get("trade_date"), "ev_date": disclosure.report_date.isoformat(),
                "basis": "未复权A股快照价格 / 报告期集团每股内含价值；时点不同，非安全边际或目标价。",
            }
    return result
