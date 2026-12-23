"""Cancelling a pull feed's fetch job stops the fetch (#1074).

The real job runs here through task_ferry's handler, with the real Loader inside it: only
the source, the transfer of a file and the look into storage are faked. A cancel is the
one the jobs API makes, `JobHandler.cancel`, arriving while a file is being fetched.
"""

from contextlib import ExitStack
from datetime import UTC, datetime
from unittest.mock import MagicMock, patch

from django.contrib.contenttypes.models import ContentType
from django.test import TestCase, override_settings
from task_ferry.handler import JobHandler

from georiva.core.models import Catalog, Collection
from georiva.ingestion.models import FileIngestion, LoaderJob, RunIngestion
from georiva.organisations.testing import make_organisation
from georiva.sources.acquisition_recovery import RETRY_CANCELLED, dispatch_retry
from georiva.sources.fetch.base import FailureScope, FetchResult, FileRequest
from georiva.sources.loader import Loader
from georiva.sources.models import DataFeed, DataFeedCollectionLink, FetchedFile, FetchRun, FetchRunFinished

RUN_00Z = datetime(2026, 9, 2, 0, tzinfo=UTC)


class FetchJobTestCase(TestCase):
    def setUp(self):
        self.catalog = Catalog.objects.create(
            organisation=make_organisation(), name="Models", slug="models", file_format="grib2"
        )
        self.feed = DataFeed.objects.create(name="IFS", catalog=self.catalog)
        self.surface = self.link("surface")
        self.fetched = []
        self.held = set()  # filenames storage already holds
        self.during = {}  # filename: what happens while it is fetched, or its own FetchResult
        self.planning = lambda: None
        self.sibling_copy = None  # where a sibling collection's copy of every file is said to be

    def link(self, slug):
        collection = Collection.objects.create(catalog=self.catalog, name=slug.title(), slug=slug, is_forecast=True)
        DataFeedCollectionLink.objects.create(data_feed=self.feed, collection=collection)
        return collection

    def make_job(self, **fields):
        job = LoaderJob.objects.create(
            content_type=ContentType.objects.get_for_model(LoaderJob, for_concrete_model=False),
            data_feed=self.feed,
            **fields,
        )
        job.clear_cache()  # a job of another run may have had this id
        self.addCleanup(job.clear_cache)
        return job

    def cancel(self):
        JobHandler.cancel(None, self.job.pk)

    def request(self, name):
        return FileRequest(identifier=name, filename=f"{name}.grib2", reference_time=RUN_00Z)

    def data_source(self, collection):
        def generate(_):
            self.planning()
            return [self.request(f"{collection.slug}{step}") for step in range(4)]

        source = MagicMock(request_interval=0)
        source.name = "ifs"
        source.not_published.return_value = None
        source.generate_requests_for_collection.side_effect = generate
        return source

    def run_job(self, job=None):
        self.job = job or self.make_job()

        def fetch(request):
            name = request.filename.removesuffix(".grib2")
            self.fetched.append(name)
            result = self.during.get(name, lambda: None)()
            if isinstance(result, FetchResult):
                result.request = request
                return result
            return FetchResult(request=request, success=True, status="complete", bytes_transferred=10)

        def already_exists(request):
            name = request.filename.removesuffix(".grib2")
            self.during.get(f"look for {name}", lambda: None)()
            return name in self.held

        with ExitStack() as stack:
            for target, name, fake in (
                (DataFeed, "get_data_source", lambda feed, collection=None: self.data_source(collection)),
                (Loader, "_already_exists", lambda loader, request: already_exists(request)),
                (Loader, "_find_existing_catalog_path", lambda loader, request: self.sibling_copy),
                (Loader, "_fetch_and_store", lambda loader, request: fetch(request)),
            ):
                stack.enter_context(patch.object(target, name, fake))
            stack.enter_context(self.captureOnCommitCallbacks(execute=True))
            JobHandler.run(self.job)
        self.job = LoaderJob.objects.get(pk=self.job.pk)
        return self.job

    def rows(self, run=None):
        run = run or FetchRun.objects.get()
        return list(run.fetched_files.values_list("status", "failure_scope"))


STORED = (FetchedFile.Status.STORED, None)
SKIPPED = (FetchedFile.Status.SKIPPED, None)
NOT_FETCHED = (FetchedFile.Status.FAILED, FailureScope.NOT_ATTEMPTED)


class CancelWhileFetchingTests(FetchJobTestCase):
    def test_the_fetch_stops_at_the_next_file_and_keeps_what_it_stored(self):
        self.during["surface1"] = self.cancel

        job = self.run_job()

        self.assertEqual(self.fetched, ["surface0", "surface1"])
        self.assertEqual(job.state, "cancelled")
        run = FetchRun.objects.get()
        self.assertEqual(run.status, FetchRun.Status.CANCELLED)
        self.assertEqual(self.rows(), [STORED, STORED, NOT_FETCHED, NOT_FETCHED])
        last = run.fetched_files.last()
        self.assertEqual(last.error, "not attempted: the run stopped (cancelled by operator)")
        self.assertEqual((run.files_requested, run.files_fetched, run.files_failed), (4, 2, 2))
        self.assertEqual((job.files_fetched, job.files_failed, job.bytes_transferred), (2, 2, 20))

    def test_a_cancelled_run_is_not_retried_and_leaves_no_failure(self):
        self.during["surface1"] = self.cancel

        self.run_job()

        run = FetchRun.objects.get()
        self.assertIsNone(run.retry_due_at)
        self.assertFalse(run.parked)
        self.assertFalse(FetchRunFinished.objects.exists())

    def test_its_later_collections_are_not_started(self):
        self.link("waves")
        self.during["surface1"] = self.cancel

        job = self.run_job()

        self.assertEqual(self.fetched, ["surface0", "surface1"])
        self.assertEqual(FetchRun.objects.get().collection, self.surface)
        self.assertEqual(job.state, "cancelled")

    def test_a_cancel_during_a_collections_last_file_stops_before_the_next_collection(self):
        self.link("waves")
        self.during["surface3"] = self.cancel

        job = self.run_job()

        self.assertEqual(self.fetched, ["surface0", "surface1", "surface2", "surface3"])
        self.assertEqual(FetchRun.objects.get().files_fetched, 4)
        self.assertEqual(job.state, "cancelled")

    def test_a_cancel_the_progress_cache_lost_is_still_heard(self):
        """A progress update that began before the cancel writes `started` back over it."""

        def cancel_and_lose_it():
            self.cancel()
            job = LoaderJob.objects.get(pk=self.job.pk)
            job.state = "started"
            job.set_progress(10)

        self.during["surface1"] = cancel_and_lose_it

        self.assertEqual(self.run_job().state, "cancelled")
        self.assertEqual(self.fetched, ["surface0", "surface1"])

    def test_the_model_run_closes_on_what_was_stored(self):
        self.during["surface1"] = self.cancel
        self.run_job()

        for path in FetchedFile.objects.filter(status="stored").values_list("file_path", flat=True):
            log, _ = FileIngestion.register(bucket="sources", file_path=path, reference_time=RUN_00Z)
            log.collections.set([self.surface])
            FileIngestion.acquire("sources", path)
            FileIngestion.mark_completed(bucket="sources", file_path=path)

        model_run = RunIngestion.objects.get()
        self.assertEqual((model_run.status, model_run.closed_by), ("closed", RunIngestion.Closer.DECLARED_SET))
        self.assertEqual(model_run.expected_file_count, 2)


class CancelWhereNoFileArrivesTests(FetchJobTestCase):
    """Nothing calls the job back for a file that is skipped or fails."""

    def fails(self, scope=FailureScope.FILE, cancel=False):
        def happens():
            if cancel:
                self.cancel()
            return FetchResult(request=None).fail("HTTP 404", scope)

        return happens

    def test_a_stretch_of_files_already_held(self):
        self.held = {"surface0", "surface1", "surface2"}
        self.during["look for surface1"] = self.cancel

        job = self.run_job()

        self.assertEqual(self.fetched, [])
        self.assertEqual(self.rows(), [SKIPPED, SKIPPED, NOT_FETCHED, NOT_FETCHED])
        self.assertEqual(FetchRun.objects.get().status, FetchRun.Status.CANCELLED)
        self.assertEqual((job.state, job.files_skipped), ("cancelled", 2))

    def test_a_file_whose_copy_failed_is_not_left_fetching(self):
        """Its row was marked fetching for the copy, and the download that would follow never comes."""
        self.sibling_copy = "test-org/models/waves/nowhere.grib2"
        self.during["look for surface2"] = self.cancel

        self.run_job()

        self.assertEqual((self.fetched, self.rows()), ([], [NOT_FETCHED] * 4))

    def test_a_stretch_of_files_that_fail(self):
        self.during = {"surface0": self.fails(), "surface1": self.fails(cancel=True)}

        job = self.run_job()

        self.assertEqual(self.fetched, ["surface0", "surface1"])
        self.assertEqual(FetchRun.objects.get().status, FetchRun.Status.CANCELLED)
        self.assertEqual(job.state, "cancelled")

    def test_the_source_going_down_at_the_same_file_does_not_make_it_a_failure_to_retry(self):
        self.during["surface1"] = self.fails(FailureScope.SOURCE, cancel=True)

        job = self.run_job()

        run = FetchRun.objects.get()
        self.assertEqual((run.status, run.retry_due_at), (FetchRun.Status.CANCELLED, None))
        self.assertEqual(job.state, "cancelled")

    @override_settings(GEORIVA_FETCH_RATE_LIMIT_WAITS=5)
    def test_a_wait_the_source_asked_for(self):
        def refused():
            self.cancel()
            return FetchResult(request=None, rate_limited=True).fail("HTTP 429", FailureScope.SOURCE)

        self.during["surface0"] = refused

        no_wait = {**Loader.__init__.__kwdefaults__, "sleep": lambda seconds: None}
        with patch.object(Loader.__init__, "__kwdefaults__", no_wait):
            job = self.run_job()

        self.assertEqual(self.fetched, ["surface0"])
        self.assertEqual(job.state, "cancelled")


class CancelWhilePlanningTests(FetchJobTestCase):
    def test_before_the_run_begins_nothing_is_fetched_or_recorded(self):
        self.planning = self.cancel

        job = self.run_job()

        self.assertEqual((self.fetched, job.state), ([], "cancelled"))
        self.assertFalse(FetchRun.objects.exists())

    def test_while_the_run_plans_its_files_say_they_were_not_fetched(self):
        def once_the_run_is_going():
            if FetchRun.objects.exists():
                self.cancel()

        self.planning = once_the_run_is_going

        job = self.run_job()

        self.assertEqual((self.fetched, job.state), ([], "cancelled"))
        self.assertEqual(FetchRun.objects.get().status, FetchRun.Status.CANCELLED)
        self.assertEqual(self.rows(), [NOT_FETCHED] * 4)

    def cancel_then_fail(self, *, run_is_going):
        def planning():
            if FetchRun.objects.exists() == run_is_going:
                self.cancel()
                raise OSError("no route to host")

        return planning

    def test_planning_that_fails_after_the_cancel_is_still_a_cancel(self):
        self.planning = self.cancel_then_fail(run_is_going=False)

        self.assertEqual(self.run_job().state, "cancelled")

    def test_a_run_whose_planning_fails_after_the_cancel_is_cancelled(self):
        self.planning = self.cancel_then_fail(run_is_going=True)

        self.assertEqual(self.run_job().state, "cancelled")
        run = FetchRun.objects.get()
        self.assertEqual((run.status, run.retry_due_at), (FetchRun.Status.CANCELLED, None))


class CancelledRetryTests(FetchJobTestCase):
    def setUp(self):
        super().setUp()
        self.failed = FetchRun.begin(data_feed=self.feed, collection=self.surface)
        self.failed.mark_failed(error="Stopped: source unavailable")

    def assertGivenUp(self):
        self.failed.refresh_from_db()
        self.assertEqual((self.failed.parked, self.failed.retry_due_at), (True, None))

    def test_a_retry_cancelled_before_it_starts_is_not_started_again(self):
        self.job = self.make_job(resume_of_run=self.failed, collection=self.surface)
        self.cancel()

        self.run_job(self.job)

        self.assertEqual(self.fetched, [])
        self.assertGivenUp()

    def test_the_sweep_coming_before_the_worker_does_not_start_it_again(self):
        self.job = self.make_job(resume_of_run=self.failed, collection=self.surface)
        self.cancel()

        self.assertEqual(dispatch_retry(self.failed), RETRY_CANCELLED)

        self.assertEqual(LoaderJob.objects.count(), 1)
        self.assertGivenUp()


class WhatACancelLeavesAloneTests(FetchJobTestCase):
    def test_the_feed_keeps_what_its_last_run_came_to(self):
        """A cancelled run says nothing about the source, neither that it works nor that it does not."""
        DataFeed.objects.filter(pk=self.feed.pk).update(last_run_status="failed", last_run_message="HTTP 503")
        self.during["surface1"] = self.cancel

        self.run_job()

        self.feed.refresh_from_db()
        self.assertEqual((self.feed.last_run_status, self.feed.last_run_message), ("failed", "HTTP 503"))
        self.assertIsNone(self.feed.last_success_at)
        self.assertEqual((self.feed.total_runs, self.feed.total_files_fetched), (1, 2))
        self.assertIsNotNone(self.feed.collection_links.get().last_run_at)

    def test_another_error_of_the_callback_does_not_stop_the_fetch(self):
        with patch("task_ferry.progress.Progress._child_advanced", side_effect=RuntimeError("redis is away")):
            job = self.run_job()

        self.assertEqual(len(self.fetched), 4)
        self.assertEqual(FetchRun.objects.get().status, FetchRun.Status.COMPLETED)
        self.assertEqual(job.state, "finished")

    def test_a_job_nobody_cancels_runs_every_collection(self):
        self.link("waves")

        self.assertEqual(self.run_job().state, "finished")
        self.assertEqual(len(self.fetched), 8)
