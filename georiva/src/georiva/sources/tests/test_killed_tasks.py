"""What becomes of a task whose worker is killed or stopped under it (ADR 0071, #1076)."""

import os
import signal
from datetime import timedelta
from threading import Event
from unittest.mock import MagicMock, patch

from billiard.einfo import ExceptionInfo
from billiard.exceptions import WorkerLostError
from celery.signals import worker_shutting_down
from celery.worker.request import Request
from django.test import SimpleTestCase, TestCase, override_settings
from django.utils import timezone
from task_ferry.models import JOB_FAILED, JOB_STARTED

from georiva.config.celery import app
from georiva.core.models import Collection
from georiva.sources.acquisition_recovery import (
    INTERRUPTED_FILE_ERROR,
    sweep_abandoned_file_retries,
    sweep_stale_fetch_runs,
)
from georiva.sources.feed_tick import FeedTick
from georiva.sources.models import DataFeedCollectionLink, FetchedFile, FetchRun

from .test_acquisition_recovery import _make_feed, _make_loader_job, _make_run


def requeued_when_killed(name: str) -> bool:
    """Whether Celery puts the message of task `name` back on its queue when its process is killed."""
    task = app.tasks[name]
    message = MagicMock(
        headers={"id": "1", "task": name}, properties={}, delivery_info={}, body=((), {}, {}), acknowledged=False
    )
    acked, rejected = MagicMock(), MagicMock()
    request = Request(message, app=app, task=task, on_ack=acked, on_reject=rejected, decoded=True, connection_errors=())
    request.on_accepted(os.getpid(), 0)
    try:
        raise WorkerLostError("Worker exited prematurely: signal 9 (SIGKILL)")
    except WorkerLostError:
        with patch.object(type(task), "backend", MagicMock(), create=True):
            request.on_failure(ExceptionInfo())
    if not rejected.called:
        assert acked.called, "neither acknowledged nor rejected"
        return False
    return rejected.call_args.args[-1]


class KilledTaskIsNotRequeuedTests(TestCase):
    """A file that exhausts the worker's memory would do so again, at the head of the queue, for good."""

    def setUp(self):
        app.loader.import_default_modules()
        import task_ferry.tasks  # noqa: F401 — registers run_async_job

    def test_a_killed_fetch_is_left_to_the_recovery_sweep(self):
        for name in (
            "georiva.sources.tasks.run_data_feed_loader",
            "georiva.sources.tasks.continue_data_feed_tick",
            "task_ferry.tasks.run_async_job",
        ):
            with self.subTest(task=name):
                self.assertFalse(requeued_when_killed(name))
                # Nor is it handed back when its worker stops: its run is retried by the sweep.
                self.assertFalse(app.tasks[name].acks_late)

    def test_other_tasks_that_nothing_else_holds_back_are_not_requeued(self):
        for name in (
            "georiva.sources.tasks.retry_fetched_file",
            "georiva.harvest.tasks.materialize_harvested_asset",
            "georiva.processing.tasks.preview_task",
        ):
            with self.subTest(task=name):
                self.assertFalse(requeued_when_killed(name))
                self.assertTrue(app.tasks[name].acks_late)

    def test_a_killed_deletion_is_still_requeued(self):
        self.assertTrue(requeued_when_killed("georiva.core.tasks.delete_run_items"))


class StoppingWorkerTests(SimpleTestCase):
    def _killed_with(self, how):
        done = Event()
        with patch("georiva.config.celery.os.kill", side_effect=lambda *_: done.set()) as kill:
            worker_shutting_down.send(sender="w", sig="SIGTERM", how=how, exitcode=0)
            done.wait(1)
        return [call.args for call in kill.call_args_list]

    @override_settings(GEORIVA_CELERY_WORKER_STOP_SECONDS=0.01)
    def test_a_worker_asked_to_stop_hands_back_what_it_has_not_finished_in_time(self):
        self.assertEqual(self._killed_with("Warm"), [(os.getpid(), signal.SIGQUIT)])

    @override_settings(GEORIVA_CELERY_WORKER_STOP_SECONDS=0.01)
    def test_a_task_that_does_not_stop_when_told_to_is_killed(self):
        killed = Event()
        child = MagicMock(pid=4242)
        with (
            patch("billiard.active_children", return_value=[child]),
            patch(
                "georiva.config.celery.os.kill", side_effect=lambda pid, _: killed.set() if pid == 4242 else None
            ) as kill,
        ):
            worker_shutting_down.send(sender="w", sig="SIGTERM", how="Warm", exitcode=0)
            killed.wait(1)
        self.assertEqual(kill.call_args_list[-1].args, (4242, signal.SIGKILL))

    @override_settings(GEORIVA_CELERY_WORKER_STOP_SECONDS=0.01)
    def test_a_worker_already_handing_back_is_not_signalled_again(self):
        self.assertEqual(self._killed_with("Cold"), [])


@patch("task_ferry.handler.get_executor")
class KilledRunTests(TestCase):
    def setUp(self):
        self.feed = _make_feed()

    def _link(self, slug, **fields):
        collection = Collection.objects.create(catalog=self.feed.catalog, name=slug, slug=slug)
        return DataFeedCollectionLink.objects.create(data_feed=self.feed, collection=collection, **fields)

    def _die(self, link, **fields):
        run = _make_run(self.feed, hours_ago=7, **fields)
        FetchRun.objects.filter(pk=run.pk).update(collection=link.collection)
        sweep_stale_fetch_runs()
        link.refresh_from_db()
        run.refresh_from_db()
        return run

    def test_the_killed_collection_waits_its_interval(self, _executor):
        link = self._link("a")

        run = self._die(link)

        self.assertEqual(link.last_run_at, run.started_at)

    def test_a_killed_retry_leaves_the_schedule_alone(self, _executor):
        link = self._link("a")

        self._die(link, resumed_from=_make_run(self.feed, status="failed"))

        self.assertIsNone(link.last_run_at)

    def test_the_collections_a_killed_tick_never_reached_go_first(self, _executor):
        killed, never_reached = self._link("a"), self._link("b")
        self._die(killed)

        self.assertEqual(FeedTick.begin(self.feed.pk).link_ids, [never_reached.pk, killed.pk])

    def test_the_killed_runs_job_ends_with_it(self, _executor):
        job = _make_loader_job(self.feed, state=JOB_STARTED)
        run = _make_run(self.feed)
        FetchRun.objects.filter(pk=run.pk).update(loader_job=job, heartbeat_at=timezone.now() - timedelta(minutes=10))

        sweep_stale_fetch_runs()

        job.refresh_from_db()
        self.assertEqual(job.state, JOB_FAILED)

    def _file_being_fetched_again(self, hours_ago):
        run = _make_run(self.feed, status="completed")
        FetchRun.objects.filter(pk=run.pk).update(finished_at=timezone.now() - timedelta(hours=5))
        fetched_file = FetchedFile.objects.create(fetch_run=run, file_path="c/a.tif")
        fetched_file.mark_fetching()
        FetchedFile.objects.filter(pk=fetched_file.pk).update(started_at=timezone.now() - timedelta(hours=hours_ago))
        return run, fetched_file

    def test_a_file_whose_retry_was_killed_can_be_retried_again(self, _executor):
        run, fetched_file = self._file_being_fetched_again(hours_ago=3)

        self.assertEqual(sweep_abandoned_file_retries(), 1)

        fetched_file.refresh_from_db()
        run.refresh_from_db()
        self.assertEqual(fetched_file.status, FetchedFile.Status.FAILED)
        self.assertEqual(fetched_file.error, INTERRUPTED_FILE_ERROR)
        self.assertEqual(run.files_failed, 1)

    def test_a_request_its_run_left_queued_with_the_provider_is_left_alone(self, _executor):
        self._file_being_fetched_again(hours_ago=6)

        self.assertEqual(sweep_abandoned_file_retries(), 0)

    def test_a_file_still_being_fetched_again_is_left_alone(self, _executor):
        self._file_being_fetched_again(hours_ago=1)

        self.assertEqual(sweep_abandoned_file_retries(), 0)
