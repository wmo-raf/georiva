"""*Keep the latest run only* does not take a pull feed's run for complete while files its fetches declared never
came (#1079, ADR 0026). Such a run closes, so that nobody waits for it, but it does not replace the one before."""

from datetime import UTC, timedelta

from django.utils import timezone

from georiva.core import retention
from georiva.core.models import Item
from georiva.core.tasks import prune_forecast_items
from georiva.ingestion.models import RunIngestion
from georiva.ingestion.tests.test_pull_run_closing import PullRunTestCase, nothing
from georiva.sources.fetch.base import FailureScope
from georiva.sources.models import FetchedFile, FetchRun


class PullRunRetentionTests(PullRunTestCase):
    def setUp(self):
        super().setUp()
        self.collection.retain_past_forecasts = False
        self.collection.retain_latest_run_only = True
        self.collection.save()
        today = timezone.now().astimezone(UTC).replace(hour=0, minute=0, second=0, microsecond=0)
        self.oldest, self.older, self.newer = (today - timedelta(hours=hours) for hours in (36, 24, 12))

    def ingest(self, step, run):
        Item.objects.get_or_create(
            collection=self.collection, time=run + timedelta(days=5, hours=step), reference_time=run
        )
        super().ingest(step, run)

    def bring(self, run, *steps, fails=(), how=None):
        """A fetch of ``run`` that stores ``steps`` and not ``fails``, and the ingestion of what it stored."""
        plan = {(step, run): nothing for step in steps}
        plan |= {(step, run): how or self.fails() for step in fails}
        self.fetch(plan)
        for step in steps:
            self.ingest(step, run)

    def assertHeld(self, *runs):
        prune_forecast_items()
        held = set(Item.objects.values_list("reference_time", flat=True))
        self.assertEqual(held, set(runs))

    def retires(self, run):
        return retention.retires(
            self.collection, valid_time_end=run + timedelta(days=5), reference_time=run, now=timezone.now()
        )

    def assertClosed(self, run):
        self.assertEqual(self.run_row(run).status, RunIngestion.Status.CLOSED)

    def test_a_run_that_brought_one_file_of_its_plan_does_not_replace_the_complete_one(self):
        self.bring(self.older, 0, 6, 12)
        self.bring(self.newer, 0, fails=(6, 12))
        self.assertClosed(self.newer)

        self.assertHeld(self.older, self.newer)
        self.assertFalse(self.retires(self.older))

    def test_the_newest_complete_run_before_it_stays_and_older_ones_go(self):
        self.bring(self.oldest, 0, 6)
        self.bring(self.older, 0, 6)
        self.bring(self.newer, 0, fails=(6,))

        self.assertTrue(self.retires(self.oldest))
        self.assertHeld(self.older, self.newer)

    def test_the_retry_that_brings_the_missing_files_lets_the_older_run_go(self):
        self.bring(self.older, 0, 6, 12)
        self.bring(self.newer, 0, fails=(6, 12))
        self.assertHeld(self.older, self.newer)

        self.fetch({(6, self.newer): nothing, (12, self.newer): nothing})
        self.ingest(6, self.newer)

        # Every file is in the bucket, and the run is open again: it was never complete.
        self.assertOpen(self.newer)
        self.assertFalse(self.retires(self.older))
        self.assertHeld(self.older, self.newer)

        self.ingest(12, self.newer)

        self.assertClosed(self.newer)
        self.assertTrue(self.retires(self.older))
        self.assertHeld(self.newer)

    def test_files_a_retry_stored_do_not_count_until_the_run_has_closed_with_them(self):
        self.bring(self.older, 0, 6, 12)
        self.bring(self.newer, 0, fails=(6, 12))

        self.fetch({(6, self.newer): nothing, (12, self.newer): nothing})

        self.assertClosed(self.newer)
        self.assertFalse(self.retires(self.older))
        self.assertHeld(self.older, self.newer)

        self.ingest(6, self.newer)
        self.ingest(12, self.newer)

        self.assertClosed(self.newer)
        self.assertHeld(self.newer)

    def test_a_stored_file_fetched_again_after_the_close_is_not_a_late_one(self):
        self.bring(self.older, 0, 6)
        self.bring(self.newer, 0, 6)

        self.fetch({(0, self.newer): nothing, (6, self.newer): nothing})

        self.assertClosed(self.newer)
        self.assertHeld(self.newer)

    def test_a_file_ingested_before_the_loader_marks_it_stored_is_not_a_late_one(self):
        self.bring(self.older, 0, 6)
        self.fetch({(0, self.newer): nothing, (6, self.newer): lambda: self.ingest_both(self.newer)})

        self.assertClosed(self.newer)
        self.assertLess(
            self.run_row(self.newer).closed_at,
            FetchedFile.objects.get(file_path=self.key(6, self.newer)).completed_at,
        )
        self.assertHeld(self.newer)

    def ingest_both(self, run):
        self.ingest(0, run)
        self.ingest(6, run)

    def test_a_file_not_published_yet_is_lacking_too(self):
        self.bring(self.older, 0, 6)
        self.bring(self.newer, 0, fails=(6,), how=self.fails(error="not out yet"))
        self.assertClosed(self.newer)

        self.assertHeld(self.older, self.newer)

    def test_so_are_the_files_the_source_was_never_asked_for(self):
        self.bring(self.older, 0, 6, 12)
        refused = self.fails(scope=FailureScope.SOURCE)
        self.fetch({(0, self.newer): nothing, (6, self.newer): refused, (12, self.newer): nothing})
        self.ingest(0, self.newer)
        self.assertClosed(self.newer)

        self.assertHeld(self.older, self.newer)

    def test_so_is_a_file_left_waiting_under_a_fetch_that_ended(self):
        self.bring(self.older, 0, 6)
        run = FetchRun.begin(data_feed=self.feed, collection=self.collection)
        stored = FetchedFile.objects.create(fetch_run=run, file_path=self.key(0, self.newer))
        FetchedFile.objects.create(fetch_run=run, file_path=self.key(6, self.newer))
        stored.mark_fetching()
        stored.mark_stored()
        with self.captureOnCommitCallbacks(execute=True):
            run.mark_cancelled()
        self.ingest(0, self.newer)
        self.assertClosed(self.newer)

        self.assertHeld(self.older, self.newer)

    def test_a_file_that_came_once_and_fails_when_fetched_again_is_not_lacking(self):
        self.bring(self.older, 0, 6)
        self.bring(self.newer, 0, 6)
        self.bring(self.newer, 0, fails=(6,))
        self.assertClosed(self.newer)

        self.assertHeld(self.newer)
        self.assertTrue(self.retires(self.older))

    def test_a_file_that_was_there_already_is_not_lacking(self):
        self.bring(self.older, 0, 6)
        self.bring(self.newer, 0, fails=(6,))
        run = FetchRun.begin(data_feed=self.feed, collection=self.collection)
        FetchedFile.objects.create(fetch_run=run, file_path=self.key(6, self.newer)).mark_skipped("already exists")

        self.assertHeld(self.newer)

    def test_what_a_complete_run_retired_stays_so_when_it_opens_again_or_its_plan_grows(self):
        self.bring(self.older, 0, 6)
        self.bring(self.newer, 0, 6)
        self.assertHeld(self.newer)

        self.bring(self.newer, fails=(12,))
        self.assertTrue(self.retires(self.older))

        self.bring(self.newer, 18, fails=(12,))
        self.assertTrue(self.retires(self.older))

    def test_a_feed_whose_plan_always_holds_a_file_that_never_comes_drops_no_older_run(self):
        for run in (self.oldest, self.older, self.newer):
            self.bring(run, 0, fails=(6,))
            self.assertClosed(run)

        self.assertHeld(self.oldest, self.older, self.newer)
        self.assertFalse(self.retires(self.oldest))

    def test_a_run_no_fetch_declared_is_complete_once_closed(self):
        self.bring(self.older, 0, 6)
        self.ingest(0, self.newer)
        self.assertHeld(self.older, self.newer)

        self.go_quiet()

        self.assertHeld(self.newer)

    def test_a_file_another_run_or_collection_lacks_is_not_this_ones(self):
        self.bring(self.oldest, 0, fails=(6,))
        self.bring(self.older, 0)
        self.bring(self.newer, 0)

        self.assertHeld(self.newer)

    def test_the_question_costs_one_query_however_many_runs_are_held(self):
        def asked():
            with self.assertNumQueries(2):
                retention.retained_items_q(self.collection, timezone.now())

        self.bring(self.oldest, 0, fails=(6,))
        asked()
        self.bring(self.older, 0, fails=(6,))
        self.bring(self.newer, 0, fails=(6,))
        asked()
