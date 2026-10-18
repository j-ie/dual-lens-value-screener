"""Public quote fallback; endpoint/field reference: a-stock-data v3.10.2 §1.1.

Keep the detail API's daily-bar field names, but identify this as an unadjusted
snapshot: ``close`` is the latest trade, not necessarily a completed daily close.
"""
from __future__ import annotations

import math
import re
from datetime import datetime
from zoneinfo import ZoneInfo

import httpx


def parse_tencent_quote(text: str, ts_code: str) -> dict:
    if not re.fullmatch(r"\d{6}\.(SH|SZ|BJ)", ts_code):
        raise ValueError("需要明确交易所的六位股票代码")
    code, exchange = ts_code.split(".")
    key = exchange.lower() + code
    match = re.search(rf'v_{key}="([^"\r\n]*)"', text)
    if match is None:
        raise ValueError("腾讯行情未返回请求标的")
    fields = match.group(1).split("~")
    if len(fields) < 47 or fields[2] != code:
        raise ValueError("腾讯行情字段或标的异常")
    if not re.fullmatch(r"\d{14}", fields[30]):
        raise ValueError("腾讯行情缺少有效行情时间")
    quoted_at = datetime.strptime(fields[30], "%Y%m%d%H%M%S").replace(
        tzinfo=ZoneInfo("Asia/Shanghai")
    )

    def number(index: int) -> float | None:
        if not fields[index].strip():
            return None
        value = float(fields[index])
        if not math.isfinite(value):
            raise ValueError("腾讯行情包含非有限数值")
        return value

    close = number(3)
    if close is None or close <= 0:
        raise ValueError("腾讯行情没有有效成交价")
    amount_wan = number(37)
    return {
        "ts_code": ts_code,
        "name": fields[1],
        "source": "tencent",
        "quote_kind": "snapshot",
        "price_basis": "unadjusted",
        "quote_at": quoted_at.isoformat(),
        "trade_date": quoted_at.strftime("%Y%m%d"),
        "close": close,
        "pre_close": number(4),
        "open": number(5),
        "high": number(33),
        "low": number(34),
        "change": number(31),
        "pct_chg": number(32),
        # Tencent 万元 -> TuShare daily 千元. Volume is deliberately omitted:
        # lot/share conventions differ across securities and need separate checks.
        "amount": None if amount_wan is None else amount_wan * 10,
        "amount_unit": "CNY_thousand",
        "pe_ttm": number(39),
        "pb": number(46),
    }


class TencentLiveQuoteFetcher:
    def __init__(self, *, fetch_timeout_seconds: float = 10) -> None:
        self._timeout = fetch_timeout_seconds

    def fetch_daily_last_bar(self, ts_code: str) -> dict:
        if not re.fullmatch(r"\d{6}\.(SH|SZ|BJ)", ts_code):
            raise ValueError("需要明确交易所的六位股票代码")
        code, exchange = ts_code.split(".")
        with httpx.Client(timeout=self._timeout) as client:
            response = client.get(
                "https://qt.gtimg.cn/q=" + exchange.lower() + code,
                headers={"User-Agent": "Mozilla/5.0"},
            )
            response.raise_for_status()
        return parse_tencent_quote(response.content.decode("gbk"), ts_code)
