"""One run cannot stop recovery for the others, nor be retried without end (#1076).

Driven through the recovery sweep, and the retry's real job run as its worker would run it.
"""

from datetime import timedelta
from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.test import TestCase
from django.urls import reverse
from django.utils import timezone

from georiva.core.models import Catalog, Collection
from georiva.ingestion.models import LoaderJob
from georiva.organisations.testing import dial_org, make_organisation
from georiva.sources import acquisition_recovery
from georiva.sources.acquisition_recovery import sweep_stale_fetch_runs
from georiva.sources.models import DataFeed, FetchedFile, FetchRun, FetchRunFinished
from georiva.sources.tests.test_cancel_fetch_job import FetchJobTestCase


def come_due(run):
    FetchRun.objects.filter(pk=run.pk).update(retry_due_at=timezone.now() - timedelta(minutes=1))


class RetriedOnceTestCase(FetchJobTestCase):
    def setUp(self):
        super().setUp()
        executor = patch("task_ferry.handler.get_executor")
        executor.start()
        self.addCleanup(executor.stop)

    def failed_run(self, collection, **fields):
        run = FetchRun.begin(data_feed=self.feed, collection=collection)
        run.mark_failed(error="not attempted: source unavailable", **fields)
        come_due(run)
        return run

    def sweep_and_work(self):
        """One pass of the sweep, and every job it dispatched run by a worker."""
        dispatched = sweep_stale_fetch_runs()["resumed"]
        for job in LoaderJob.objects.filter(state="pending"):
            self.run_job(job)
        return dispatched


class RetryWithNothingToFetchTests(RetriedOnceTestCase):
    def data_source(self, collection):
        source = super().data_source(collection)
        source.generate_requests_for_collection.side_effect = lambda _: []
        return source

    def test_a_retry_the_source_has_nothing_for_is_dispatched_once(self):
        run = self.failed_run(self.surface)

        dispatched = [self.sweep_and_work() for _ in range(3)]

        self.assertEqual(dispatched, [1, 0, 0])
        retry = run.resumes.get()
        self.assertEqual((retry.status, retry.files_requested), (FetchRun.Status.COMPLETED, 0))
        self.assertIsNone(retry.retry_due_at)

    def test_run_now_records_a_run_for_each_collection_the_source_has_nothing_for(self):
        self.link("pressure")

        job = self.run_job()

        self.assertEqual((job.state, job.files_total), ("finished", 0))
        self.assertEqual(
            list(FetchRun.objects.order_by("pk").values_list("collection__slug", "status")),
            [("surface", "completed"), ("pressure", "completed")],
        )


class FilesFetchedAgainByHandTests(TestCase):
    def setUp(self):
        catalog = Catalog.objects.create(
            organisation=make_organisation(), name="Models", slug="models", file_format="grib2"
        )
        self.feed = DataFeed.objects.create(name="IFS", catalog=catalog)
        self.run_ = FetchRun.begin(data_feed=self.feed)
        self.rows = [FetchedFile.objects.create(fetch_run=self.run_, file_path=name) for name in "ab"]
        for row in self.rows:
            row.mark_failed(error="x")
        self.run_.mark_completed(files_failed=2)

    def retry_due(self):
        return FetchRun.objects.get(pk=self.run_.pk).retry_due_at is not None

    def test_a_run_whose_failed_files_were_all_fetched_by_hand_is_not_retried(self):
        self.rows[0].mark_stored()
        self.run_.recompute_counters()
        self.assertTrue(self.retry_due())

        self.rows[1].mark_stored()
        self.run_.recompute_counters()
        self.assertFalse(self.retry_due())

    def test_the_retry_stands_while_a_file_is_still_being_fetched_by_hand(self):
        self.rows[1].mark_fetching()
        self.rows[0].mark_stored()

        self.run_.recompute_counters()

        self.assertTrue(self.retry_due())


class RemovedCollectionTests(RetriedOnceTestCase):
    def setUp(self):
        super().setUp()
        self.pressure = self.link("pressure")

    def test_the_retry_of_a_removed_collection_is_dropped_and_fetches_nothing(self):
        run = self.failed_run(self.surface)
        self.surface.delete()

        self.assertEqual(self.sweep_and_work(), 0)

        run.refresh_from_db()
        self.assertEqual((run.retry_due_at, run.parked), (None, False))
        self.assertEqual((self.fetched, LoaderJob.objects.count()), ([], 0))

    def test_a_collection_removed_once_its_retry_is_queued_fetches_nothing_either(self):
        run = self.failed_run(self.surface)
        self.assertEqual(sweep_stale_fetch_runs()["resumed"], 1)
        self.surface.delete()

        job = self.run_job(LoaderJob.objects.get())

        run.refresh_from_db()
        self.assertEqual(job.state, "finished")
        self.assertEqual((run.retry_due_at, run.parked), (None, False))
        self.assertEqual((self.fetched, FetchRun.objects.count()), ([], 1))

    def test_an_operator_recovering_a_run_of_a_removed_collection_is_told_why_nothing_was_queued(self):
        run = FetchRun.begin(data_feed=self.feed, collection=self.surface)
        self.surface.delete()
        dial_org(self.client)
        self.client.force_login(get_user_model().objects.create_superuser("admin_gone", "g@test.com", "pw"))

        response = self.client.post(reverse("data_feed_fetch_run_recover", args=[self.feed.pk, run.pk]), follow=True)

        self.assertContains(response, "its collection was removed")
        self.assertFalse(LoaderJob.objects.exists())


@patch("task_ferry.handler.get_executor")
class OneRunCannotStopTheSweepTests(TestCase):
    def dead_run(self, slug, *, minutes):
        """A run of its own organisation's feed, whose worker went quiet `minutes` ago."""
        organisation = make_organisation(slug)
        catalog = Catalog.objects.create(organisation=organisation, name=slug, slug=slug, file_format="grib2")
        collection = Collection.objects.create(catalog=catalog, name="C", slug="c")
        run = FetchRun.begin(data_feed=DataFeed.objects.create(name=slug, catalog=catalog), collection=collection)
        since = timezone.now() - timedelta(minutes=minutes)
        FetchRun.objects.filter(pk=run.pk).update(started_at=since, heartbeat_at=since)
        return run

    def test_a_dead_run_of_a_feed_whose_catalog_was_deleted_is_interrupted(self, _executor):
        run = self.dead_run("kenya", minutes=60)
        organisation_id = run.data_feed.catalog.organisation_id
        Catalog.objects.filter(slug="kenya").get().delete()

        sweep_stale_fetch_runs()

        run.refresh_from_db()
        self.assertEqual(run.status, FetchRun.Status.INTERRUPTED)
        # The run's story stays its organisation's, under the catalog's name.
        ended = FetchRunFinished.objects.get(fetch_run=run)
        self.assertEqual((ended.organisation_id, ended.catalog_slug), (organisation_id, "kenya"))

    def test_a_run_that_cannot_be_swept_leaves_the_others_and_the_retries_to_go_on(self, _executor):
        bad, dead = self.dead_run("kenya", minutes=60), self.dead_run("uganda", minutes=50)
        failed = self.dead_run("ghana", minutes=40)
        failed.mark_failed(error="x")
        come_due(failed)
        mark_interrupted = FetchRun.mark_interrupted

        def raise_for_bad(run, *args, **kwargs):
            if run.pk == bad.pk:
                raise RuntimeError("cannot be interrupted")
            return mark_interrupted(run, *args, **kwargs)

        with (
            patch.object(FetchRun, "mark_interrupted", raise_for_bad),
            self.assertLogs(acquisition_recovery.logger, "ERROR") as logs,
        ):
            result = sweep_stale_fetch_runs()

        self.assertEqual((result["swept"], result["resumed"]), (1, 1))
        dead.refresh_from_db()
        self.assertEqual(dead.status, FetchRun.Status.INTERRUPTED)
        self.assertIn(f"FetchRun {bad.pk}", logs.output[0])
