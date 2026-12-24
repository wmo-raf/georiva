"""Retries try every file they should, and leave the schedule alone (#1076).

The real job runs through task_ferry's handler with the real Loader inside it; what a feed's
tick does is asked of the tick's own task.
"""

from datetime import timedelta
from unittest.mock import patch

from django.test import override_settings
from django.utils import timezone

from georiva.sources.acquisition_tracking import failed_and_not_attempted
from georiva.sources.fetch.base import FailureScope, FetchResult
from georiva.sources.loader import Loader
from georiva.sources.models import FetchedFile, FetchRun
from georiva.sources.tests.test_cancel_fetch_job import NOT_FETCHED, STORED
from georiva.sources.tests.test_fetch_duration_limits import FakeClock
from georiva.sources.tests.test_recovery_not_stopped import RetriedOnceTestCase

HOUR = 3600


@override_settings(GEORIVA_FETCH_RUN_MAX_SECONDS=2 * HOUR)
class CutAtTheTimeLimitTests(RetriedOnceTestCase):
    """A collection of `files` files, each an hour's download; a run may take two."""

    def setUp(self):
        super().setUp()
        self.clock = FakeClock()
        self.files = 4
        self.payload = True
        self.result = lambda: None
        with_clock = {**Loader.__init__.__kwdefaults__, "clock": self.clock}
        patcher = patch.object(Loader.__init__, "__kwdefaults__", with_clock)
        patcher.start()
        self.addCleanup(patcher.stop)

    def data_source(self, collection):
        source = super().data_source(collection)

        def generate(_):
            names = [f"{collection.slug}{step}" for step in range(self.files)]
            for name in names:
                self.during[name] = self.an_hour
            return [self.request(name) for name in names]

        source.generate_requests_for_collection.side_effect = generate
        return source

    def an_hour(self):
        self.clock.advance(HOUR)
        return self.result()

    def carry_on(self, passes):
        """Every retry falls due at once, `passes` times over."""
        for _ in range(passes):
            FetchRun.objects.filter(retry_due_at__isnull=False).update(retry_due_at=timezone.now())
            self.sweep_and_work()

    def test_the_files_a_run_never_reached_are_kept_for_its_retry(self):
        self.run_job()

        run = FetchRun.objects.get()
        self.assertEqual(run.status, FetchRun.Status.COMPLETED)
        self.assertEqual(self.rows(), [STORED, STORED, NOT_FETCHED, NOT_FETCHED])
        self.assertEqual((run.files_requested, run.files_fetched, run.files_failed), (4, 2, 2))
        self.assertEqual(
            run.fetched_files.last().error, "not attempted: the run stopped (reached its time limit of 2h)"
        )
        self.assertEqual(failed_and_not_attempted(run), (0, 2))
        self.assertEqual(run.retry_due_at - run.finished_at, timedelta(minutes=5))
        self.feed.refresh_from_db()
        self.assertEqual(self.feed.last_run_message, "Reached the run time limit (2h): 2 files left for the next run")

    def test_a_retry_that_is_cut_leaves_the_rest_to_the_next(self):
        run = FetchRun.begin(data_feed=self.feed, collection=self.surface)
        for name in ("a", "b", "c", "d"):
            self.during[name] = self.an_hour
            FetchedFile.objects.create(
                fetch_run=run, file_path=name, request_payload=self.request(name).to_dict()
            ).mark_failed(error="timed out")
        run.mark_failed(error="Stopped: source unavailable")

        self.carry_on(3)

        self.assertEqual(self.fetched, ["a", "b", "c", "d"])
        self.assertFalse(FetchRun.objects.filter(retry_due_at__isnull=False, resumes__isnull=True).exists())

    def test_a_long_backfill_is_carried_to_its_end_however_many_runs_it_takes(self):
        """More runs than a lineage has retries: each run but the last fetched its share."""
        self.files = 15
        self.run_job()

        self.carry_on(10)

        self.assertEqual(self.fetched, [f"surface{i}" for i in range(15)])
        self.assertEqual(FetchRun.objects.count(), 8)
        self.assertFalse(FetchRun.objects.filter(parked=True).exists())

    def test_files_that_keep_failing_do_not_keep_the_others_from_being_tried(self):
        self.files = 6
        self.result = lambda: (
            FetchResult(request=None).fail("HTTP 404", FailureScope.FILE)
            if self.fetched[-1] in ("surface0", "surface1")
            else None
        )
        self.run_job()

        self.carry_on(10)

        stored = FetchedFile.objects.filter(status="stored").values_list("file_path", flat=True)
        self.assertEqual({path[-14:-6] for path in stored}, {f"surface{i}" for i in range(2, 6)})
        self.assertTrue(FetchRun.objects.latest("pk").parked)

    def test_a_backfill_that_gets_nowhere_is_parked(self):
        self.files = 40
        self.result = lambda: FetchResult(request=None).fail("HTTP 404", FailureScope.FILE)
        self.run_job()

        self.carry_on(10)

        self.assertEqual(FetchRun.objects.count(), 5)
        self.assertTrue(FetchRun.objects.latest("pk").parked)

    def test_a_backfill_whose_requests_cannot_be_stored_does_not_start_over_without_end(self):
        """Its retry has no plan of its own: it asks the source, which plans from the first file."""
        with patch.object(Loader, "_request_payload", return_value=None):
            self.run_job()
            self.carry_on(10)

        self.assertEqual(FetchRun.objects.count(), 5)
        self.assertTrue(FetchRun.objects.latest("pk").parked)

    def test_a_carried_on_run_that_then_fails_has_its_four_retries(self):
        self.files = 6
        self.run_job()
        self.carry_on(1)
        self.result = lambda: FetchResult(request=None).fail("refused", FailureScope.SOURCE)

        self.carry_on(10)

        self.assertEqual(FetchRun.objects.count(), 6)
        self.assertTrue(FetchRun.objects.latest("pk").parked)
