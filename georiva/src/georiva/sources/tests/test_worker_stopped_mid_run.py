"""A worker told to stop raises ``SystemExit`` inside the task it runs (ADR 0071, #1076).

The real job, spine and Loader run here; the exit is raised where the pool's signal handler raises it.
"""

from datetime import timedelta
from unittest import mock

from django.db import DatabaseError
from django.test import TestCase

from georiva.harvest import harvester
from georiva.harvest.tasks import run_harvest
from georiva.harvest.tests.support import HarvestFeedMixin, day, rain_href
from georiva.sources.fetch.base import FailureScope
from georiva.sources.fetch_run_spine import RunResult, run_tracked
from georiva.sources.models import DataFeed, DataFeedCollectionLink, FetchedFile, FetchRun
from georiva.sources.tests.test_cancel_fetch_job import NOT_FETCHED, STORED
from georiva.sources.tests.test_recovery_not_stopped import RetriedOnceTestCase, come_due

CUT_OFF = (FetchedFile.Status.FAILED, FailureScope.TRANSIENT)


def stop_the_worker(*args, **kwargs):
    raise SystemExit(-(256 - 15))


class FetchStoppedTests(RetriedOnceTestCase):
    def run_stopped_job(self, job=None):
        with self.assertRaises(SystemExit):
            self.run_job(job)
        self.job.refresh_from_db()
        return FetchRun.objects.latest("pk")

    def assertInterrupted(self, run):
        self.assertEqual(run.status, FetchRun.Status.INTERRUPTED)
        self.assertEqual(run.retry_due_at - run.finished_at, timedelta(minutes=5))
        self.assertEqual(self.job.state, "failed")

    def test_mid_fetch_the_run_is_interrupted_and_its_retry_fetches_the_rest(self):
        self.during["surface1"] = stop_the_worker

        run = self.run_stopped_job()

        self.assertInterrupted(run)
        self.assertEqual(self.rows(), [STORED, CUT_OFF, NOT_FETCHED, NOT_FETCHED])
        self.assertEqual((run.files_fetched, run.files_failed), (1, 3))
        self.assertEqual(run.phases[-1]["status"], "failed")
        self.assertEqual(DataFeedCollectionLink.objects.get().last_run_at, run.started_at)
        self.assertEqual(DataFeed.objects.get().last_run_status, "failed")

        self.during.clear()
        come_due(run)
        self.assertEqual(self.sweep_and_work(), 1)
        retry = run.resumes.get()
        self.assertEqual((retry.status, retry.files_fetched), (FetchRun.Status.COMPLETED, 3))

    def test_while_planning_the_run_is_retried(self):
        self.planning = stop_the_worker

        run = self.run_stopped_job()

        self.assertInterrupted(run)
        self.assertEqual(self.rows(), [])

    def test_it_uses_up_one_of_its_lineages_retries(self):
        """A deploy is not a run cut at its time limit, which starts the count again."""
        self.during["surface1"] = stop_the_worker
        run = self.run_stopped_job()
        come_due(run)

        self.assertRaises(SystemExit, self.sweep_and_work)

        self.assertEqual(run.resumes.get().retries_used(), 1)

    def test_a_row_being_marked_is_settled_too(self):
        """The exit may come between any two statements, right after the row is saved as Fetching."""
        real = FetchedFile.mark_fetching

        def marked_then_stopped(row):
            real(row)
            stop_the_worker()

        with mock.patch.object(FetchedFile, "mark_fetching", marked_then_stopped):
            self.run_stopped_job()

        self.assertEqual(self.rows()[0], CUT_OFF)

    def test_one_that_was_cancelled_ends_cancelled(self):
        def cancelled_then_stopped():
            self.cancel()
            stop_the_worker()

        self.during["surface1"] = cancelled_then_stopped

        run = self.run_stopped_job()

        self.assertEqual((run.status, run.retry_due_at), (FetchRun.Status.CANCELLED, None))
        self.assertEqual(self.job.state, "cancelled")

    def test_stopped_before_its_retry_has_a_run_it_is_dispatched_again(self):
        run = self.failed_run(self.surface)
        with mock.patch("georiva.sources.loader.Loader.run", stop_the_worker):
            self.assertRaises(SystemExit, self.sweep_and_work)

        self.assertEqual(self.sweep_and_work(), 1)
        self.assertEqual(run.resumes.get().status, FetchRun.Status.COMPLETED)

    def test_a_run_that_cannot_be_ended_is_left_to_the_sweep_and_the_worker_still_stops(self):
        with (
            mock.patch.object(FetchRun, "mark_interrupted", side_effect=DatabaseError("gone")),
            self.assertRaises(SystemExit),
        ):
            run_tracked(stop_the_worker, result=RunResult(), data_feed=self.feed, collection=self.surface)

        self.assertEqual(FetchRun.objects.get().status, FetchRun.Status.RUNNING)


class HarvestStoppedTests(HarvestFeedMixin, TestCase):
    """A harvest's message goes back to the queue, and is run again when a worker starts."""

    def setUp(self):
        super().setUp()
        self.map_variable("rainfall")
        for n in (1, 2, 3):
            self.upstream.add_item(day(n), {"rainfall": rain_href(n)})

    def run_task(self, **kwargs):
        with mock.patch.object(type(self.feed), "upstream_client", return_value=self.upstream):
            return run_harvest(self.feed.pk, **kwargs)

    def stopped(self, **kwargs):
        with mock.patch.object(harvester, "_create_asset", stop_the_worker), self.assertRaises(SystemExit):
            self.run_task(**kwargs)
        return FetchRun.objects.latest("pk")

    def test_the_run_is_interrupted_and_the_message_harvests_the_window(self):
        run = self.stopped()
        self.assertEqual(run.status, FetchRun.Status.INTERRUPTED)
        self.assertIsNotNone(run.retry_due_at)

        self.assertEqual(self.run_task()["indexed"], 3)
        self.assertTrue(run.superseded())

    def test_a_stopped_retry_is_due_its_own(self):
        """Its message finds the run it retried already retried, and does nothing."""
        first = self.stopped()
        retry = self.stopped(resume_of_run_id=first.pk)
        self.assertEqual(retry.resumed_from, first)

        self.assertIsNone(self.run_task(resume_of_run_id=first.pk))
        self.assertIsNotNone(retry.retry_due_at)
        self.assertFalse(first.superseded())
        self.assertEqual(self.run_task(resume_of_run_id=retry.pk)["indexed"], 3)
