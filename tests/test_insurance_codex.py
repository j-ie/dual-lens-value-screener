import json
from pathlib import Path
import subprocess
from unittest.mock import MagicMock, patch

import pytest

from value_screener.application import company_ai_analysis as ai
from value_screener.domain.insurance_research import build_insurance_research
from value_screener.infrastructure.codex_analysis import invoke_codex
from value_screener.infrastructure.settings import CompanyAiAnalysisSettings


def settings():
    return CompanyAiAnalysisSettings(True, None, None, "gpt-6-astra", 0, 30, "codex")


def output():
    return dict(summary="摘要", key_metrics_commentary="指标", risks="风险",
                alignment_with_scores="通用规则不适用", investment_quality_commentary="仅参考",
                narrative_markdown="保险研究", ai_score=70, ai_score_rationale="一致性",
                opportunity_score=50, opportunity_score_rationale="未知")


def test_insurance_dated_values_and_hash():
    block = build_insurance_research("601318.SH", "保险", {"ok": True, "data": {"close": 51.88, "trade_date": "20261016"}})
    assert block["price_to_ev"]["value"] == "0.5992"
    assert block["verification_status"] == "primary_source_only"
    assert block["report_date"] == "2026-06-30"
    metrics = {m["key"]: m for m in block["metrics"]}
    assert metrics["nbv"]["value"] == "248.47"
    assert metrics["core_solvency"]["scope"] == "集团"
    assert "未年化" in metrics["net_investment_yield"]["basis"]
    assert ai.context_hash_for(ai.build_analysis_context({"insurance_research": block})) != ai.context_hash_for(ai.build_analysis_context({}))
    assert build_insurance_research("x", "白酒", {}) is None
    assert build_insurance_research("601628.SH", "保险", {})["status"] == "missing"


@pytest.mark.parametrize("quote", [{}, {"ok": True, "data": {"close": 0}}, {"ok": True, "data": {"close": "NaN"}}])
def test_insurance_no_invalid_valuation(quote):
    assert build_insurance_research("601318.SH", "保险", quote)["price_to_ev"] is None


def test_insurance_source_failure():
    with patch.object(Path, "read_text", side_effect=OSError("not available")):
        assert build_insurance_research("601318.SH", "保险", {})["status"] == "unavailable"


def test_codex_settings(monkeypatch):
    monkeypatch.setenv("VALUE_SCREENER_AI_PROVIDER", "codex")
    monkeypatch.setenv("VALUE_SCREENER_AI_ENABLED", "1")
    monkeypatch.setenv("VALUE_SCREENER_AI_MODEL", "gpt-6-astra")
    monkeypatch.delenv("VALUE_SCREENER_AI_API_KEY", raising=False)
    s = CompanyAiAnalysisSettings.from_env()
    assert s.is_ready() and s.readiness_gaps_zh() == []
    monkeypatch.setenv("VALUE_SCREENER_AI_ENABLED", "0")
    assert CompanyAiAnalysisSettings.from_env().readiness_gaps_zh()


def test_codex_cli_contract(monkeypatch):
    def run(args, **kwargs):
        assert "API_SECRET" not in kwargs["env"]
        assert "--ignore-user-config" in args and "features.shell_tool=false" in args
        schema = json.loads(Path(args[args.index("--output-schema") + 1]).read_text())
        assert schema["additionalProperties"] is False
        Path(args[args.index("--output-last-message") + 1]).write_text('{"summary":"ok"}')
        process = MagicMock(returncode=0)
        return process
    monkeypatch.setenv("API_SECRET", "private")
    with patch("value_screener.infrastructure.codex_analysis.subprocess.Popen", side_effect=run):
        assert invoke_codex(command="codex", model="m", timeout=30, prompt="untrusted $(text)", schema={"properties": {"summary": {"type": "string"}}}) == {"summary": "ok"}
    with patch("value_screener.infrastructure.codex_analysis.subprocess.Popen", return_value=MagicMock(returncode=1)):
        with pytest.raises(RuntimeError, match="调用失败"):
            invoke_codex(command="codex", model="m", timeout=30, prompt="x", schema={"properties": {}})
    process = MagicMock(pid=123)
    process.communicate.side_effect = [subprocess.TimeoutExpired("codex", 30), ("", "")]
    with patch("value_screener.infrastructure.codex_analysis.subprocess.Popen", return_value=process), patch("value_screener.infrastructure.codex_analysis.os.killpg") as kill:
        with pytest.raises(subprocess.TimeoutExpired):
            invoke_codex(command="codex", model="m", timeout=30, prompt="x", schema={"properties": {}})
        kill.assert_called_once()


@pytest.mark.parametrize("failure", [None, subprocess.TimeoutExpired("codex", 30), ValueError("private")])
def test_codex_structured_output_and_errors(failure):
    with patch("value_screener.infrastructure.codex_analysis.invoke_codex", return_value=output(), side_effect=failure) as call:
        if failure:
            expected = ai.CompanyAiTimeoutError if isinstance(failure, subprocess.TimeoutExpired) else ai.CompanyAiUpstreamError
            with pytest.raises(expected) as error:
                ai._invoke_structured_llm(settings=settings(), context_json="{}")
            assert "private" not in str(error.value)
        else:
            assert ai._invoke_structured_llm(settings=settings(), context_json="{}").summary == "摘要"
            assert "保险专用规则" in call.call_args.kwargs["prompt"]


@pytest.mark.parametrize("persist_fails", [False, True])
def test_insurance_score_block_and_persisted_snapshot(persist_fails):
    engine = MagicMock()
    service = ai.CompanyAiAnalysisApplicationService(engine)
    service._detail = MagicMock()
    service._detail.load.return_value = {"insurance_research": {"status": "available", "report_date": "2026-06-30"}}
    service._ai_repo = MagicMock()
    if persist_fails:
        service._ai_repo.upsert.side_effect = RuntimeError("private")
    with patch.object(CompanyAiAnalysisSettings, "from_env", return_value=settings()), patch.object(ai, "compute_investment_quality_for_run_symbol", return_value={}), patch.object(ai, "_invoke_structured_llm", return_value=ai.LlmCompanyAnalysisSchema(**output())):
        if persist_fails:
            with pytest.raises(ai.CompanyAiUpstreamError, match="保存失败"):
                service.analyze(1, "601318.SH")
        else:
            body = service.analyze(1, "601318.SH")
            assert body["opportunity_score"] is None
            assert "无法判断" in body["opportunity_score_rationale"]
            saved = service._ai_repo.upsert.call_args.kwargs
            assert "2026-06-30" in saved["narrative_markdown"]
            assert saved["narrative_markdown"] == body["narrative_markdown"]
            assert body["meta"]["model"] == "gpt-6-astra"
