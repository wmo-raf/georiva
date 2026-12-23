"""A pull feed's model run closes only when all its files are in (ADR 0026, #1074 bug 27).

The Loader writes its whole plan before it fetches anything, and files are ingested while
it is still fetching the rest. So the real Loader runs here with only the fetch itself
faked, and each fetch says what the ingestion worker had finished by then.
"""

from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock, patch

from django.test import TestCase
from django.utils import timezone

from georiva.core.models import Catalog, Collection
from georiva.ingestion.models import FileIngestion, RunIngestion, RunIngestionClosed
from georiva.ingestion.run_closers import close_quiet_runs
from georiva.organisations.testing import make_organisation
from georiva.sources.acquisition_recovery import sweep_stale_fetch_runs
from georiva.sources.fetch.base import FailureScope, FetchResult, FileRequest, NotPublished
from georiva.sources.loader import Loader
from georiva.sources.models import DataFeed, FetchedFile, FetchRun

RUN_00Z = datetime(2026, 9, 2, 0, tzinfo=UTC)
RUN_12Z = datetime(2026, 9, 2, 12, tzinfo=UTC)


class PullRunTestCase(TestCase):
    def setUp(self):
        catalog = Catalog.objects.create(
            organisation=make_organisation(), name="Models", slug="models", file_format="grib2"
        )
        self.collection = Collection.objects.create(catalog=catalog, name="Surface", slug="surface", is_forecast=True)
        self.feed = DataFeed.objects.create(name="IFS", catalog=catalog)

    def key(self, step, run=RUN_00Z):
        prefix = self.collection.catalog.storage_prefix
        return f"{prefix}/{self.collection.slug}/GR--{run:%Y%m%dT%H%M}--step{step}.grib2"

    def ingest(self, step, run=RUN_00Z):
        """The ingestion worker finishes one file, as the pipeline records it."""
        self.begin_ingesting(step, run)
        FileIngestion.mark_completed(bucket="sources", file_path=self.key(step, run))

    def begin_ingesting(self, step, run=RUN_00Z):
        log, created = FileIngestion.register(bucket="sources", file_path=self.key(step, run), reference_time=run)
        log.collections.set([self.collection])
        if not created:
            FileIngestion.reset_for_reingest("sources", log.file_path)
        FileIngestion.acquire("sources", log.file_path)

    def fetch(self, plan):
        """Run the Loader over `plan`: {step or (step, run): what happens while that file is fetched}.

        A callable is run, and the file is then stored; or it returns its own FetchResult."""
        requests, behaviour, unmet = [], {}, []
        for spec, happens in plan.items():
            step, run = spec if isinstance(spec, tuple) else (spec, RUN_00Z)
            request = FileRequest(identifier=f"{run}{step}", filename=f"step{step}.grib2", reference_time=run)
            requests.append(request)
            behaviour[id(request)] = happens

        def fetch_and_store(request):
            try:
                result = behaviour[id(request)]()
            except AssertionError as e:
                # The Loader would record it as a failed run and go on.
                unmet.append(e)
                raise
            if isinstance(result, FetchResult):
                result.request = request
                return result
            return FetchResult(request=request, success=True, status="complete", bytes_transferred=10)

        loader = Loader(data_source=MagicMock(), collection=self.collection, data_feed=self.feed)
        loader.data_source.name = "ifs"
        loader.data_source.request_interval = 0
        loader.data_source.not_published.side_effect = lambda request, result: (
            NotPublished() if result.error == "not out yet" else None
        )
        loader.data_source.generate_requests_for_collection.return_value = requests
        with (
            patch.object(loader, "_already_exists", return_value=False),
            patch.object(loader, "_find_existing_catalog_path", return_value=None),
            patch.object(loader, "_fetch_and_store", side_effect=fetch_and_store),
            self.captureOnCommitCallbacks(execute=True),
        ):
            loader.run()
        if unmet:
            raise unmet[0]

    def fails(self, *before, scope=FailureScope.FILE, error="HTTP 404"):
        def happens():
            for step in before:
                self.ingest(step)
            return FetchResult(request=None).fail(error, scope)

        return happens

    def run_row(self, run=RUN_00Z):
        return RunIngestion.objects.get(collection=self.collection, reference_time=run)

    def assertOpen(self, run=RUN_00Z):
        self.assertEqual(self.run_row(run).status, RunIngestion.Status.OPEN)

    def assertClosedOnce(self, run=RUN_00Z, by=RunIngestion.Closer.DECLARED_SET):
        row = self.run_row(run)
        self.assertEqual((row.status, row.closed_by, row.revision), (RunIngestion.Status.CLOSED, by, 0))
        self.assertEqual(RunIngestionClosed.objects.filter(run=row).count(), 1)

    def go_quiet(self):
        RunIngestion.objects.update(last_file_at=timezone.now() - timedelta(hours=1))
        return close_quiet_runs(minutes=20)


def nothing():
    pass


class WhileTheFetchGoesOnTests(PullRunTestCase):
    def test_a_file_ingested_while_the_rest_are_fetched_leaves_the_run_open(self):
        seen = []

        def step_6_is_fetched():
            self.ingest(0)
            seen.append(self.run_row())

        self.fetch({0: nothing, 6: step_6_is_fetched, 12: nothing})

        self.assertEqual((seen[0].status, seen[0].expected_file_count), (RunIngestion.Status.OPEN, 3))
        self.ingest(6)
        self.assertOpen()
        self.ingest(12)
        self.assertClosedOnce()

    def test_the_last_file_ingested_before_the_loader_marks_it_stored_closes_the_run(self):
        self.fetch(
            {
                0: lambda: self.ingest(0),
                6: lambda: self.ingest(6),
                (0, RUN_12Z): self.assertClosedOnce,
            }
        )

        self.assertClosedOnce()

    def test_a_slow_fetch_is_not_a_quiet_run(self):
        def step_6_takes_an_hour():
            self.ingest(0)
            self.assertEqual(self.go_quiet(), 0)

        self.fetch({0: nothing, 6: step_6_takes_an_hour})

        self.assertOpen()
        self.ingest(6)
        self.assertClosedOnce()


class NoArrivalFollowsTests(PullRunTestCase):
    """The plan's last word is not a file: the end of the fetch decides the run."""

    def test_the_last_file_fails(self):
        self.fetch({0: nothing, 6: nothing, 12: self.fails(0, 6)})

        self.assertClosedOnce()
        self.assertEqual(self.run_row().expected_file_count, 2)

    def test_the_last_file_is_not_published_yet(self):
        self.fetch({0: nothing, 6: self.fails(0, error="not out yet")})

        self.assertClosedOnce()

    def test_the_source_stops_the_run_midway(self):
        self.fetch({0: nothing, 6: self.fails(0, scope=FailureScope.SOURCE), 12: nothing, 18: nothing})

        self.assertClosedOnce()

    def test_files_stored_but_not_ingested_when_the_fetch_ends_are_waited_for(self):
        self.fetch({0: nothing, 6: nothing, 12: self.fails(0)})

        self.assertOpen()
        self.ingest(6)
        self.assertClosedOnce()

    def test_each_model_run_of_one_fetch_is_decided(self):
        self.fetch({0: nothing, (0, RUN_12Z): lambda: self.ingest(0), 6: self.fails(), (6, RUN_12Z): nothing})

        self.assertClosedOnce(RUN_00Z)
        self.ingest(0, RUN_12Z)
        self.assertOpen(RUN_12Z)
        self.ingest(6, RUN_12Z)
        self.assertClosedOnce(RUN_12Z)

    def test_a_fetch_that_fed_no_model_run_closes_nothing(self):
        self.fetch({0: self.fails()})

        self.assertFalse(RunIngestion.objects.exists())


class FetchThatDiesTests(PullRunTestCase):
    def _fetching(self):
        """A fetch still running, with step 0 stored, 6 under way and 12 waiting."""
        run = FetchRun.begin(data_feed=self.feed, collection=self.collection)
        stored, fetching, _waiting = [
            FetchedFile.objects.create(fetch_run=run, file_path=self.key(step)) for step in (0, 6, 12)
        ]
        stored.mark_stored()
        fetching.mark_fetching()
        return run

    def test_the_sweep_that_finds_the_worker_dead_decides_the_run(self):
        run = self._fetching()
        self.ingest(0)
        self.assertOpen()

        FetchRun.objects.filter(pk=run.pk).update(heartbeat_at=timezone.now() - timedelta(hours=1))
        with self.captureOnCommitCallbacks(execute=True):
            sweep_stale_fetch_runs()

        self.assertClosedOnce()

    def test_cancelling_the_fetch_decides_the_run(self):
        run = self._fetching()
        self.ingest(0)

        with self.captureOnCommitCallbacks(execute=True):
            run.mark_cancelled()

        self.assertClosedOnce()

    def test_a_row_left_behind_by_a_fetch_that_ended_is_not_waited_for(self):
        run = self._fetching()
        with self.captureOnCommitCallbacks(execute=True):
            run.mark_cancelled()

        self.ingest(0)

        self.assertClosedOnce()

    def test_the_retry_that_brings_the_missing_files_reopens_the_run_once(self):
        self.fetch({0: nothing, 6: self.fails(0), 12: self.fails()})
        self.assertClosedOnce()

        self.fetch({6: nothing, 12: lambda: self.ingest(6)})
        self.assertOpen()
        self.ingest(12)

        self.assertEqual((self.run_row().status, self.run_row().revision), (RunIngestion.Status.CLOSED, 1))
        self.assertEqual(RunIngestionClosed.objects.count(), 2)


class OverlappingFetchesTests(PullRunTestCase):
    def test_the_run_waits_for_what_either_fetch_has_still_to_bring(self):
        def another_fetch_runs_meanwhile():
            self.fetch({0: nothing, 6: self.fails()})
            self.ingest(0)
            self.assertOpen()

        self.fetch({6: another_fetch_runs_meanwhile, 12: lambda: self.ingest(6)})

        self.assertOpen()
        self.ingest(12)
        self.assertClosedOnce()

    def test_a_run_published_again_closes_once_more_not_once_per_file(self):
        self.fetch({0: nothing, 6: nothing})
        self.ingest(0)
        self.ingest(6)
        self.assertClosedOnce()

        self.fetch({0: nothing, 6: lambda: self.ingest(0), 12: lambda: self.ingest(6)})
        self.ingest(12)

        self.assertEqual((self.run_row().status, self.run_row().revision), (RunIngestion.Status.CLOSED, 1))

    def test_files_fetched_again_and_left_as_they_were_do_not_hold_the_run(self):
        """No arrival follows a copy nobody ingests again: the end of the fetch decides."""

        self.fetch({0: nothing, 6: nothing})
        self.ingest(0)

        def the_first_fetchs_last_file_lands():
            self.ingest(6)
            self.assertOpen()

        self.fetch({0: the_first_fetchs_last_file_lands, 6: nothing})

        self.assertClosedOnce()


class IngestionThatFailsTests(PullRunTestCase):
    def _fail(self, step):
        self.begin_ingesting(step)
        FileIngestion.mark_failed(bucket="sources", file_path=self.key(step), error="corrupt")

    def test_a_failed_file_with_tries_left_is_still_waited_for(self):
        self.fetch({0: nothing, 6: nothing})
        self.ingest(0)
        self._fail(6)

        self.assertEqual(self.go_quiet(), 0)

        self.ingest(6)
        self.assertClosedOnce()

    def test_a_file_that_failed_for_good_leaves_the_run_to_close_on_quiet(self):
        self.fetch({0: nothing, 6: nothing})
        self.ingest(0)
        self._fail(6)
        FileIngestion.objects.filter(file_path=self.key(6)).update(retry_count=FileIngestion.MAX_RETRIES)
        self.assertOpen()

        self.assertEqual(self.go_quiet(), 1)

        self.assertClosedOnce(by=RunIngestion.Closer.QUIET_PERIOD)
        self.assertEqual(self.go_quiet(), 0)
