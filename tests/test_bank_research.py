import json
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from value_screener.application import company_ai_analysis as ai
from value_screener.domain.bank_research import build_bank_research
from value_screener.infrastructure.settings import CompanyAiAnalysisSettings


def test_bank_evidence_periods_and_context():
    bank = build_bank_research("600036.SH", "银行")
    assert bank["verification_status"] == "primary_source_only"
    assert bank["report_date"] == "2026-06-30"
    metrics = {m["key"]: m for m in bank["metrics"]}
    assert metrics["nim"]["value"] == "1.83"
    assert metrics["nim"]["annualization"] == "年化"
    assert metrics["coverage"]["value"] == "385.10"
    assert metrics["coverage"]["scope"] == "集团"
    assert metrics["overdue"]["scope"] == "本行"
    assert metrics["cet1_standard"]["value"] == "11.84"
    assert metrics["cet1_advanced"]["value"] == "14.07"
    assert "非同比" in metrics["demand_daily"]["comparison"]
    assert ai.context_hash_for(ai.build_analysis_context({"bank_research": bank})) != ai.context_hash_for(ai.build_analysis_context({}))
    assert build_bank_research("601318.SH", "保险") is None
    assert build_bank_research("601398.SH", "银行")["status"] == "missing"


@pytest.mark.parametrize("content", ["bad json", '[{}]', '[{"ts_code":"600036.SH"}]'])
def test_bank_invalid_source(content):
    with patch.object(Path, "read_text", return_value=content):
        assert build_bank_research("600036.SH", "银行")["status"] == "unavailable"


def test_bank_missing_file():
    with patch.object(Path, "read_text", side_effect=OSError()):
        assert build_bank_research("600036.SH", "银行")["status"] == "unavailable"


@pytest.mark.parametrize("status", ["available", "missing", "unavailable"])
def test_bank_score_and_snapshot_persist(status):
    service = ai.CompanyAiAnalysisApplicationService(MagicMock())
    bank = build_bank_research("600036.SH", "银行") if status == "available" else {"status": status}
    service._detail = MagicMock()
    service._detail.load.return_value = {"bank_research": bank}
    service._ai_repo = MagicMock()
    parsed = ai.LlmCompanyAnalysisSchema(summary="摘要", key_metrics_commentary="指标", risks="风险", alignment_with_scores="仅参考", narrative_markdown="银行研究", ai_score=60, opportunity_score=99)
    settings = CompanyAiAnalysisSettings(True, None, None, "gpt-6-astra", 0, 30, "codex")
    with patch.object(CompanyAiAnalysisSettings, "from_env", return_value=settings), patch.object(ai, "compute_investment_quality_for_run_symbol", return_value={}), patch.object(ai, "_invoke_structured_llm", return_value=parsed) as invoke:
        result = service.analyze(2, "600036.SH")
    assert result["opportunity_score"] is None
    assert "无法判断" in result["opportunity_score_rationale"]
    assert "银行专用规则" in ai._SYSTEM_PROMPT_ZH
    assert json.loads(invoke.call_args.kwargs["context_json"])["bank_research"] == bank
    saved = service._ai_repo.upsert.call_args.kwargs
    assert saved["narrative_markdown"] == result["narrative_markdown"]
    assert json.loads(saved["narrative_markdown"].split("```json\n")[-1].split("\n```")[0]) == bank
    assert saved["prompt_version"] == "v9-correctness"
