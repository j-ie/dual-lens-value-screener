from __future__ import annotations

import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from threading import Barrier, RLock
from unittest.mock import MagicMock, patch

from fastapi import HTTPException

from value_screener.application.post_full_batch_pipeline import PostPipelineClaimError, claim_post_pipeline
from value_screener.infrastructure.screening_repository import RunRow, ScreeningRepository
from value_screener.interfaces.runs import trigger_post_pipeline


class MemoryRunStore:
    """事务锁替身：让两个入口共享真实的元数据状态，后台任务保持尚未开始。"""

    def __init__(self) -> None:
        self.lock = RLock()
        self.row = RunRow(18, "u", "success", datetime.now(timezone.utc), None, 1, 1, 0, None, {})
        self.engine = MagicMock()
        self.engine.begin.side_effect = self.begin
        self.repo = MagicMock()
        self.repo._engine = self.engine
        self.repo.get_run.side_effect = lambda *args, **kwargs: self.row
        self.repo.replace_run_meta.side_effect = self.replace_meta

    @contextmanager
    def begin(self):
        with self.lock:
            yield MagicMock()

    def replace_meta(self, conn, run_id, meta):
        self.row = replace(self.row, meta_json=dict(meta))


class PostPipelineClaimRegressionTests(unittest.TestCase):
    def test_duplicate_request_is_rejected_before_background_starts(self) -> None:
        store = MemoryRunStore()
        queue = MagicMock()
        with patch("value_screener.interfaces.runs.get_engine", return_value=store.engine), patch(
            "value_screener.interfaces.runs.ScreeningRepository", return_value=store.repo
        ), patch("value_screener.application.post_full_batch_pipeline.ScreeningRepository", return_value=store.repo):
            first = trigger_post_pipeline(18, queue)
            self.assertEqual(first.status, "accepted")
            with self.assertRaises(HTTPException) as second:
                trigger_post_pipeline(18, queue)
        self.assertEqual(second.exception.status_code, 409)
        self.assertEqual(queue.add_task.call_count, 1)

    def test_enqueue_failure_marks_the_reserved_token_failed(self) -> None:
        store = MemoryRunStore()
        queue = MagicMock()
        queue.add_task.side_effect = RuntimeError("queue failed")
        store.repo.merge_post_pipeline_meta_patch.side_effect = lambda *args: ScreeningRepository.merge_post_pipeline_meta_patch(store.repo, *args)
        with patch("value_screener.interfaces.runs.get_engine", return_value=store.engine), patch(
            "value_screener.application.post_full_batch_pipeline.ScreeningRepository", return_value=store.repo
        ):
            with self.assertRaisesRegex(RuntimeError, "queue failed"):
                trigger_post_pipeline(18, queue)
        self.assertEqual(store.row.meta_json["post_pipeline_phase"], "failed")
        self.assertEqual(store.row.meta_json["post_pipeline_error"], "queue failed")

    def test_concurrent_claims_have_exactly_one_owner(self) -> None:
        store = MemoryRunStore()
        barrier = Barrier(4)

        def claim():
            barrier.wait()
            try:
                return claim_post_pipeline(store.engine, 18)
            except PostPipelineClaimError as exc:
                return str(exc)

        with patch("value_screener.application.post_full_batch_pipeline.ScreeningRepository", return_value=store.repo):
            with ThreadPoolExecutor(max_workers=4) as pool:
                results = list(pool.map(lambda _: claim(), range(4)))
        self.assertEqual(results.count("busy"), 3)
        self.assertEqual(results.count(store.row.meta_json["post_pipeline_token"]), 1)
        self.assertEqual(store.repo.replace_run_meta.call_count, 1)

    def test_stale_reclaim_rejects_old_token_and_clears_only_pipeline_fields(self) -> None:
        store = MemoryRunStore()
        store.row = replace(store.row, meta_json={
            "batch_count": 100,
            "post_pipeline_phase": "ai_running",
            "post_pipeline_token": "old",
            "post_pipeline_activity_at": (datetime.now(timezone.utc) - timedelta(hours=2)).isoformat(),
            "post_pipeline_finished_at": "previous",
            "post_pipeline_error": "previous error",
        })
        with patch("value_screener.application.post_full_batch_pipeline.ScreeningRepository", return_value=store.repo):
            token = claim_post_pipeline(store.engine, 18)
        self.assertNotEqual(token, "old")
        self.assertEqual(store.row.meta_json["batch_count"], 100)
        self.assertNotIn("post_pipeline_error", store.row.meta_json)
        self.assertNotIn("post_pipeline_finished_at", store.row.meta_json)
        self.assertFalse(ScreeningRepository.merge_post_pipeline_meta_patch(
            store.repo, 18, "old", {"post_pipeline_phase": "done"}
        ))
        self.assertEqual(store.row.meta_json["post_pipeline_phase"], "starting")
        self.assertTrue(ScreeningRepository.merge_post_pipeline_meta_patch(
            store.repo, 18, token, {"post_pipeline_phase": "ai_running"}
        ))
        self.assertEqual(store.row.meta_json["post_pipeline_phase"], "ai_running")

    def test_deleted_run_rejects_fenced_update(self) -> None:
        store = MemoryRunStore()
        store.row = None
        self.assertFalse(ScreeningRepository.merge_post_pipeline_meta_patch(
            store.repo, 18, "old", {"post_pipeline_phase": "done"}
        ))
        store.repo.replace_run_meta.assert_not_called()


class PostPipelineRepositoryLockTests(unittest.TestCase):
    def test_locking_read_and_meta_write_execute_on_the_given_transaction(self) -> None:
        from sqlalchemy.dialects import mysql

        engine = MagicMock()
        repo = ScreeningRepository(engine)
        conn = MagicMock()
        conn.execute.return_value.mappings.return_value.first.return_value = {
            "id": 18, "external_uuid": "u", "status": "success",
            "created_at": datetime.now(timezone.utc), "finished_at": None,
            "universe_size": 1, "snapshot_ok": 1, "snapshot_failed": 0,
            "provider_label": None, "meta_json": {},
        }
        self.assertEqual(repo.get_run(conn, 18, for_update=True).id, 18)
        sql = str(conn.execute.call_args.args[0].compile(dialect=mysql.dialect()))
        self.assertIn("FOR UPDATE", sql)
        repo.replace_run_meta(conn, 18, {"post_pipeline_token": "new"})
        update = conn.execute.call_args.args[0].compile(dialect=mysql.dialect())
        self.assertEqual(update.params["meta_json"], {"post_pipeline_token": "new"})
        engine.begin.assert_not_called()

    def test_generic_meta_merge_also_locks_against_claims(self) -> None:
        from sqlalchemy.dialects import mysql

        engine = MagicMock()
        conn = engine.begin.return_value.__enter__.return_value
        conn.execute.return_value.first.return_value = ({"post_pipeline_token": "new"},)
        ScreeningRepository(engine).merge_meta_json_patch(18, {"batch_count": 3})
        read, write = conn.execute.call_args_list
        self.assertIn("FOR UPDATE", str(read.args[0].compile(dialect=mysql.dialect())))
        self.assertEqual(write.args[0].compile(dialect=mysql.dialect()).params["meta_json"], {
            "post_pipeline_token": "new", "batch_count": 3,
        })
