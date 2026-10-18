from __future__ import annotations

import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, patch

from fastapi.testclient import TestClient

from value_screener.infrastructure.screening_repository import RunRow
from value_screener.interfaces.main import app


def _row(*, status: str = "success", meta: dict | None = None) -> RunRow:
    return RunRow(18, "u", status, datetime.now(timezone.utc), None, 100, 100, 0, "tushare", meta)


class PostPipelineRouteTests(unittest.TestCase):
    def setUp(self) -> None:
        self.engine = MagicMock()
        self.repo = MagicMock()
        self.repo.get_run.return_value = _row()
        for target, value in (
            ("value_screener.interfaces.runs.get_engine", self.engine),
            ("value_screener.application.post_full_batch_pipeline.ScreeningRepository", self.repo),
        ):
            patcher = patch(target, return_value=value)
            patcher.start()
            self.addCleanup(patcher.stop)
        background = patch("value_screener.interfaces.runs.run_post_full_batch_pipeline_background")
        self.background = background.start()
        self.addCleanup(background.stop)
        self.client = TestClient(app)

    def test_503_when_engine_unavailable(self) -> None:
        with patch("value_screener.interfaces.runs.get_engine", side_effect=RuntimeError("no database")):
            response = self.client.post("/api/v1/runs/18/post-pipeline")
        self.assertEqual(response.status_code, 503)
        self.background.assert_not_called()

    def test_404_when_run_missing(self) -> None:
        self.repo.get_run.return_value = None
        response = self.client.post("/api/v1/runs/999/post-pipeline")
        self.assertEqual(response.status_code, 404)
        self.repo.replace_run_meta.assert_not_called()

    def test_400_when_run_not_success(self) -> None:
        self.repo.get_run.return_value = _row(status="running")
        response = self.client.post("/api/v1/runs/18/post-pipeline")
        self.assertEqual(response.status_code, 400)
        self.background.assert_not_called()

    def test_409_with_recent_activity_in_every_active_phase(self) -> None:
        old = (datetime.now(timezone.utc) - timedelta(hours=2)).isoformat()
        for phase in ("starting", "ai_running", "third_lens_done", "third_lens_failed", "third_lens_skipped"):
            with self.subTest(phase=phase):
                self.repo.get_run.return_value = _row(meta={
                    "post_pipeline_phase": phase,
                    "post_pipeline_started_at": old,
                    "post_pipeline_activity_at": datetime.now(timezone.utc).isoformat(),
                })
                response = self.client.post("/api/v1/runs/18/post-pipeline")
                self.assertEqual(response.status_code, 409)
                self.assertIn("正在执行", response.json()["detail"])
        self.background.assert_not_called()
        self.repo.replace_run_meta.assert_not_called()

    def test_202_for_completed_or_stale_or_legacy_missing_timestamp(self) -> None:
        old = (datetime.now(timezone.utc) - timedelta(hours=2)).isoformat()
        for meta in (
            {"post_pipeline_phase": "done"},
            {"post_pipeline_phase": "ai_running", "post_pipeline_started_at": old},
            {"post_pipeline_phase": "third_lens_done", "post_pipeline_activity_at": old},
            {"post_pipeline_phase": "third_lens_done"},
        ):
            with self.subTest(meta=meta):
                self.repo.get_run.return_value = _row(meta=meta)
                response = self.client.post("/api/v1/runs/18/post-pipeline")
                self.assertEqual(response.status_code, 202)
                self.assertEqual(response.json()["run_id"], 18)
                self.assertEqual(response.json()["status"], "accepted")
                saved = self.repo.replace_run_meta.call_args.args[2]
                self.assertEqual(saved["post_pipeline_phase"], "starting")
                self.background.assert_called_with(18, saved["post_pipeline_token"])
                self.repo.get_run.assert_called_with(
                    self.engine.begin.return_value.__enter__.return_value, 18, for_update=True
                )
