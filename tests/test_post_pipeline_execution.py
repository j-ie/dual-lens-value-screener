from __future__ import annotations

import unittest
from unittest.mock import MagicMock, patch

from value_screener.application import post_full_batch_pipeline as pipeline
from value_screener.application.batch_screening_workflow import run_post_full_batch_pipeline_background
from value_screener.infrastructure.settings import PostFullBatchPipelineSettings


class PostPipelineExecutionTests(unittest.TestCase):
    def setUp(self) -> None:
        self.engine = MagicMock()
        self.repo = MagicMock()
        self.repo.merge_post_pipeline_meta_patch.return_value = True
        self.repo.list_top_symbols_by_combined.return_value = ["600036.SH", "600000.SH"]
        self.repo.list_top_symbols_weighted_desc_coverage_only.return_value = []
        self.ai = MagicMock()
        self.ready = MagicMock()
        self.ready.is_ready.return_value = True
        self.ready.readiness_gaps_zh.return_value = ["AI未配置"]
        self.third = self.mock("attach_third_lens_for_run", return_value={"updated": 2})
        self.mock("ScreeningRepository", return_value=self.repo)
        self.mock("CompanyAiAnalysisApplicationService", return_value=self.ai)
        self.mock("CompanyAiAnalysisSettings.from_env", return_value=self.ready)
        self.mock("CombinedRankingParams.from_env")
        self.invalidate = self.mock("invalidate_screening_run_results_cache")
        self.sleep = self.mock("time.sleep")

    def mock(self, name, **kwargs):
        patcher = patch.object(pipeline, name, **kwargs) if "." not in name else patch(
            "value_screener.application.post_full_batch_pipeline." + name, **kwargs
        )
        result = patcher.start()
        self.addCleanup(patcher.stop)
        return result

    def run_pipeline(self, *, attach=True, n=2, sleep=0):
        return pipeline.run_post_full_batch_pipeline(
            self.engine, 18, PostFullBatchPipelineSettings(attach, n, sleep), execution_token="token"
        )

    def patches(self):
        calls = self.repo.merge_post_pipeline_meta_patch.call_args_list
        self.assertTrue(all(call.args[:2] == (18, "token") for call in calls))
        return [call.args[2] for call in calls]

    def test_third_lens_success_and_ai_disabled(self) -> None:
        result = self.run_pipeline(n=0)
        self.assertEqual(result["third_lens"], {"updated": 2})
        self.assertEqual([p["post_pipeline_phase"] for p in self.patches()], ["starting", "third_lens_done", "done"])
        self.assertEqual(self.patches()[-1]["post_pipeline_ai_ok"], 0)
        self.assertIn("ai_top_n=0", result["skipped_ai_reason"])
        self.ai.analyze.assert_not_called()

    def test_third_lens_failure_still_reaches_terminal_phase(self) -> None:
        self.third.side_effect = RuntimeError("third failed")
        result = self.run_pipeline(n=0)
        self.assertEqual(result["third_lens"], {"error": "third failed"})
        self.assertEqual(self.patches()[1]["post_pipeline_phase"], "third_lens_failed")
        self.assertEqual(self.patches()[-1]["post_pipeline_phase"], "done")

    def test_no_symbols_finishes_after_skipped_third_lens(self) -> None:
        self.repo.list_top_symbols_by_combined.return_value = []
        result = self.run_pipeline(attach=False)
        self.third.assert_not_called()
        self.assertIn("no_eligible_symbols", result["skipped_ai_reason"])
        self.assertEqual(self.patches()[1]["post_pipeline_phase"], "third_lens_skipped")
        self.assertEqual(self.patches()[-1]["post_pipeline_phase"], "done")

    def test_fallback_symbols_succeed_and_sleep_between_symbols(self) -> None:
        self.repo.list_top_symbols_by_combined.return_value = []
        self.repo.list_top_symbols_weighted_desc_coverage_only.return_value = ["600036.SH", "600000.SH"]
        result = self.run_pipeline(sleep=0.1)
        self.assertEqual(result["ai_ok"], 2)
        self.assertEqual(result["ai_failed"], 0)
        self.assertEqual(self.patches()[2]["post_pipeline_ai_symbol_pick"], "weighted_coverage_only")
        self.assertEqual(self.patches()[-1]["post_pipeline_phase"], "done")
        self.assertIsNone(self.patches()[-1]["post_pipeline_ai_skip_reason"])
        self.sleep.assert_called_once_with(0.1)

    def test_ai_not_ready_finishes_with_readiness_reason(self) -> None:
        self.ready.is_ready.return_value = False
        for gaps, reason in ((["AI未配置"], "AI未配置"), ([], "AI 未就绪")):
            with self.subTest(gaps=gaps):
                self.ready.readiness_gaps_zh.return_value = gaps
                result = self.run_pipeline()
                self.assertEqual(result["skipped_ai_reason"], reason)
                self.assertEqual(self.patches()[-1]["post_pipeline_ai_skip_reason"], reason)
        self.ai.analyze.assert_not_called()

    def test_ai_single_symbol_errors_continue_and_are_counted(self) -> None:
        self.repo.list_top_symbols_by_combined.return_value = ["A", "B", "C", "D"]
        self.ai.analyze.side_effect = [
            pipeline.CompanyAiDetailError("detail"),
            pipeline.CompanyAiUpstreamError("upstream"),
            RuntimeError("unexpected"),
            None,
        ]
        result = self.run_pipeline(n=4)
        self.assertEqual((result["ai_ok"], result["ai_failed"]), (1, 3))
        self.assertEqual(self.patches()[-1]["post_pipeline_ai_failed"], 3)
        self.sleep.assert_not_called()

    def test_ai_unavailable_stops_and_records_skip_reason(self) -> None:
        self.ai.analyze.side_effect = pipeline.CompanyAiUnavailableError("unavailable")
        result = self.run_pipeline()
        self.assertEqual(result["skipped_ai_reason"], "unavailable")
        self.assertEqual(self.ai.analyze.call_count, 1)
        self.assertEqual(self.patches()[-1]["post_pipeline_ai_skip_reason"], "unavailable")

    def test_direct_entry_claims_and_loads_environment_settings(self) -> None:
        claim = self.mock("claim_post_pipeline", return_value="token")
        self.mock("PostFullBatchPipelineSettings.from_env", return_value=PostFullBatchPipelineSettings(False, 0, 0))
        result = pipeline.run_post_full_batch_pipeline(self.engine, 18)
        claim.assert_called_once_with(self.engine, 18)
        self.assertEqual(result["ai_target"], 0)
        self.assertEqual(self.patches()[-1]["post_pipeline_phase"], "done")

    def test_direct_entry_cannot_skip_busy_claim(self) -> None:
        self.mock("claim_post_pipeline", side_effect=pipeline.PostPipelineClaimError("busy"))
        with self.assertRaisesRegex(pipeline.PostPipelineClaimError, "busy"):
            pipeline.run_post_full_batch_pipeline(self.engine, 18)
        self.third.assert_not_called()
        self.repo.merge_post_pipeline_meta_patch.assert_not_called()

    def test_superseded_queued_worker_does_no_work(self) -> None:
        self.repo.merge_post_pipeline_meta_patch.return_value = False
        result = self.run_pipeline()
        self.assertIn("superseded", result["skipped_ai_reason"])
        self.third.assert_not_called()
        self.ai.analyze.assert_not_called()
        self.assertEqual(len(self.patches()), 1)

    def test_loss_after_third_lens_does_not_record_a_false_third_lens_failure(self) -> None:
        self.repo.merge_post_pipeline_meta_patch.side_effect = [True, False]
        result = self.run_pipeline()
        self.assertIn("superseded", result["skipped_ai_reason"])
        self.assertEqual(len(self.patches()), 2)
        self.ai.analyze.assert_not_called()

    def test_loss_during_ai_stops_before_next_symbol(self) -> None:
        def supersede(*args):
            self.repo.merge_post_pipeline_meta_patch.return_value = False

        self.ai.analyze.side_effect = supersede
        result = self.run_pipeline()
        self.assertIn("superseded", result["skipped_ai_reason"])
        self.assertEqual(self.ai.analyze.call_count, 1)
        self.assertFalse(any(p.get("post_pipeline_phase") == "done" for p in self.patches()))

    def test_unexpected_failure_releases_owned_claim_and_reraises(self) -> None:
        self.repo.list_top_symbols_by_combined.side_effect = RuntimeError("selection failed")
        with self.assertRaisesRegex(RuntimeError, "selection failed"):
            self.run_pipeline()
        self.assertEqual(self.patches()[-1]["post_pipeline_phase"], "failed")
        self.assertEqual(self.patches()[-1]["post_pipeline_error"], "selection failed")
        self.assertIn("post_pipeline_finished_at", self.patches()[-1])


class PostPipelineBackgroundTests(unittest.TestCase):
    @patch("value_screener.application.batch_screening_workflow.get_engine")
    @patch("value_screener.application.batch_screening_workflow.PostFullBatchPipelineSettings.from_env")
    @patch("value_screener.application.batch_screening_workflow.run_post_full_batch_pipeline")
    def test_background_passes_reserved_token_or_uses_direct_entry(self, run, settings, engine) -> None:
        run_post_full_batch_pipeline_background(18, "token")
        run.assert_called_once_with(engine.return_value, 18, settings.return_value, execution_token="token")
        run_post_full_batch_pipeline_background(18)
        run.assert_called_with(engine.return_value, 18, settings.return_value, execution_token=None)

    @patch("value_screener.application.batch_screening_workflow.logger.exception")
    @patch("value_screener.application.batch_screening_workflow.get_engine", side_effect=RuntimeError("no db"))
    def test_background_logs_unexpected_errors(self, engine, log) -> None:
        run_post_full_batch_pipeline_background(18, "token")
        log.assert_called_once()
