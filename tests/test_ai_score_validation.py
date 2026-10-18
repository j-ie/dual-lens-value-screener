"""Reject invalid model scores before report persistence or response serialization."""
from unittest.mock import MagicMock, patch

import pytest

from value_screener.application import company_ai_analysis as ai
from value_screener.infrastructure.settings import CompanyAiAnalysisSettings


@pytest.mark.parametrize("field", ["ai_score", "opportunity_score"])
@pytest.mark.parametrize("value", [float("nan"), float("inf"), -float("inf"), -1, 101])
def test_invalid_model_scores_do_not_persist_or_cache(field, value):
    service = ai.CompanyAiAnalysisApplicationService(MagicMock())
    service._detail = MagicMock()
    service._detail.load.return_value = {"reference": {"industry": "白酒"}}
    service._ai_repo = MagicMock()
    parsed = ai.LlmCompanyAnalysisSchema(
        summary="摘要", key_metrics_commentary="指标", risks="风险",
        alignment_with_scores="对照", narrative_markdown="正文",
        ai_score=70, opportunity_score=50,
    ).model_copy(update={field: value})
    settings = CompanyAiAnalysisSettings(True, None, None, "test", 60, 30, "codex")
    with patch.object(CompanyAiAnalysisSettings, "from_env", return_value=settings), patch.object(ai, "compute_investment_quality_for_run_symbol", return_value={}), patch.object(ai, "_invoke_structured_llm", return_value=parsed), patch.object(ai, "ai_cache_get", return_value=None), patch.object(ai, "ai_cache_set") as cache:
        with pytest.raises(ai.CompanyAiUpstreamError, match=field):
            service.analyze(1, "600519.SH")
    service._ai_repo.upsert.assert_not_called()
    cache.assert_not_called()


@pytest.mark.parametrize("value, expected", [(0, 0), (100, 100), (12.345678, 12.3457)])
def test_valid_score_boundaries_and_precision(value, expected):
    assert ai._clamp_unit_score(value, "ai_score") == expected
