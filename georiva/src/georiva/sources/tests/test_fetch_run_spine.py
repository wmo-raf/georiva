"""
The FetchRun lifecycle is a seam any loop can run inside (ADR 0031, ADR 0042 §4).

Driven here with loop bodies that fetch no files and plan no rows: what a
harvest will be. The file Loader's own use of the seam is covered by the
fetch-run, abort and retry families.
"""

from datetime import timedelta
from unittest.mock import patch

from django.test import TestCase
from django.utils import timezone
from task_ferry.exceptions import JobCancelled

from georiva.core.models import Catalog, Collection
from georiva.organisations.testing import make_organisation
from georiva.sources.fetch_run_spine import (
    FeedAlreadyRunning,
    RunResult,
    RunStopped,
    record_not_attempted,
    run_tracked,
)
from georiva.sources.models import (
    DataFeed,
    DataFeedCollectionLink,
    FetchedFile,
    FetchRun,
    FetchRunFinished,
    FetchRunStarted,
)
from georiva.sources.run_heartbeat import RunHeartbeat

UNREACHABLE = "source unavailable — upstream catalog unreachable"


class RunTrackedTests(TestCase):
    def setUp(self):
        catalog = Catalog.objects.create(
            organisation=make_organisation(), name="Test", slug="test", file_format="grib2"
        )
        self.collection = Collection.objects.create(name="Col", slug="col", catalog=catalog)
        self.feed = DataFeed.objects.create(name="Feed", catalog=catalog)
        self.link = DataFeedCollectionLink.objects.create(data_feed=self.feed, collection=self.collection)

    def _run(self, walk, **kwargs):
        return run_tracked(walk, result=RunResult(), data_feed=self.feed, collection=self.collection, **kwargs)

    # ── clean finish ────────────────────────────────────────────────────────

    def test_the_loop_runs_inside_a_running_run_that_has_started(self):
        seen = {}

        def walk(fetch_run):
            seen["status"] = fetch_run.status
            seen["started"] = FetchRunStarted.objects.filter(fetch_run=fetch_run).count()
            seen["collection"] = fetch_run.collection

        self._run(walk)

        self.assertEqual(seen, {"status": FetchRun.Status.RUNNING, "started": 1, "collection": self.collection})

    def test_a_loop_that_returns_completes_the_run(self):
        result = self._run(lambda fetch_run: None)

        run = FetchRun.objects.get()
        self.assertEqual(run.status, FetchRun.Status.COMPLETED)
        self.assertEqual(run.error_message, "")
        self.assertIsNotNone(run.finished_at)
        self.assertIsNone(run.retry_due_at)
        self.assertFalse(run.parked)
        self.assertIsNone(result.stop_reason)
        self.assertIsNone(result.source_unavailable)
        self.assertIsNotNone(result.finished_at)

    def test_a_loop_whose_job_was_cancelled_cancels_the_run(self):
        def walk(fetch_run):
            raise JobCancelled

        settled = []
        result = self._run(walk, settle=lambda run, reason: settled.append((run.status, reason)))

        run = FetchRun.objects.get()
        self.assertEqual((run.status, run.retry_due_at, run.parked), (FetchRun.Status.CANCELLED, None, False))
        self.assertEqual(settled, [(FetchRun.Status.RUNNING, "cancelled by operator")])
        self.assertTrue(result.cancelled)
        self.assertEqual((result.status, result.success, result.source_unavailable), ("cancelled", False, None))

    def test_a_clean_run_records_its_start_and_a_completed_finish(self):
        self._run(lambda fetch_run: None)

        started = FetchRunStarted.objects.get()
        finished = FetchRunFinished.objects.get()
        self.assertEqual(started.collection_slug, "col")
        self.assertEqual((finished.outcome, finished.error), ("completed", ""))
        self.assertEqual(finished.caused_by_id, started.pk)

    def test_no_plan_rows_are_needed(self):
        self._run(lambda fetch_run: None)

        self.assertFalse(FetchedFile.objects.exists())
        run = FetchRun.objects.get()
        self.assertEqual((run.files_requested, run.files_fetched, run.files_skipped, run.files_failed), (0, 0, 0, 0))

    def test_the_feed_and_link_are_stamped_from_the_runs_start(self):
        self._run(lambda fetch_run: None)

        run = FetchRun.objects.get()
        self.link.refresh_from_db()
        self.feed.refresh_from_db()
        self.assertEqual(self.link.last_run_at, run.started_at)
        self.assertEqual((self.feed.last_run_status, self.feed.total_runs), ("success", 1))
        self.assertIsNotNone(self.feed.last_success_at)

    # ── a stop on a source failure ──────────────────────────────────────────

    def _stop(self, fetch_run):
        raise RunStopped(UNREACHABLE)

    def test_a_stop_fails_the_run_with_its_reason(self):
        result = self._run(self._stop)

        run = FetchRun.objects.get()
        self.assertEqual(run.status, FetchRun.Status.FAILED)
        self.assertEqual(run.error_message, f"Stopped: {UNREACHABLE}")
        self.assertEqual(run.stopped_early, UNREACHABLE)
        self.assertEqual(result.stop_reason, UNREACHABLE)
        self.assertEqual(result.source_unavailable, UNREACHABLE)
        self.assertEqual(result.errors, [UNREACHABLE])
        self.assertFalse(FetchedFile.objects.exists())

    def test_a_stopped_run_is_due_its_first_retry_five_minutes_after_it_finished(self):
        self._run(self._stop)

        run = FetchRun.objects.get()
        self.assertEqual(run.retry_due_at, run.finished_at + timedelta(minutes=5))

    def test_the_loops_retry_after_is_a_floor_under_the_backoff(self):
        def walk(fetch_run):
            result.retry_after = 3600
            raise RunStopped(UNREACHABLE)

        result = RunResult()
        run_tracked(walk, result=result, data_feed=self.feed, collection=self.collection)

        run = FetchRun.objects.get()
        self.assertEqual(run.retry_due_at, run.finished_at + timedelta(hours=1))

    def test_a_stopped_run_records_a_failed_finish(self):
        self._run(self._stop)

        finished = FetchRunFinished.objects.get()
        self.assertEqual((finished.outcome, finished.error), ("failed", f"Stopped: {UNREACHABLE}"))
        self.assertEqual(finished.caused_by_id, FetchRunStarted.objects.get().pk)

    def test_a_stopped_run_leaves_the_feed_failed(self):
        self._run(self._stop)

        self.feed.refresh_from_db()
        self.assertEqual((self.feed.last_run_status, self.feed.last_run_message), ("failed", UNREACHABLE))
        self.assertIsNone(self.feed.last_success_at)

    def test_a_retry_is_linked_to_the_run_it_retries(self):
        self._run(self._stop)
        earlier = FetchRun.objects.get()

        self._run(self._stop, resumed_from=earlier)

        retry = FetchRun.objects.exclude(pk=earlier.pk).get()
        self.assertEqual(retry.resumed_from, earlier)
        self.assertEqual(retry.correlation_id, earlier.correlation_id)
        self.assertEqual(retry.retry_due_at, retry.finished_at + timedelta(minutes=15))

    # ── an escaping exception ───────────────────────────────────────────────

    def _crash(self, fetch_run):
        raise ValueError("boom")

    def test_an_escaping_exception_fails_the_run_and_does_not_propagate(self):
        result = self._run(self._crash)

        run = FetchRun.objects.get()
        self.assertEqual(run.status, FetchRun.Status.FAILED)
        self.assertEqual(run.error_message, "Stopped: ValueError: boom")
        self.assertEqual(run.retry_due_at, run.finished_at + timedelta(minutes=5))
        self.assertEqual(result.stop_reason, "ValueError: boom")
        self.assertEqual(result.errors, ["boom"])

    def test_an_escaping_exception_is_our_failure_not_the_sources(self):
        result = self._run(self._crash)

        self.assertIsNone(result.source_unavailable)

    def test_an_escaping_exception_records_a_failed_finish(self):
        self._run(self._crash)

        finished = FetchRunFinished.objects.get()
        self.assertEqual((finished.outcome, finished.error), ("failed", "Stopped: ValueError: boom"))
        self.assertEqual(finished.caused_by_id, FetchRunStarted.objects.get().pk)

    # ── what the loop reports of itself ─────────────────────────────────────

    def test_settle_runs_once_the_loop_has_ended_and_is_told_why(self):
        calls = []

        def settle(fetch_run, stop_reason):
            calls.append((fetch_run.status, stop_reason))

        self._run(lambda fetch_run: None, settle=settle)
        self._run(self._stop, settle=settle)

        self.assertEqual(calls, [(FetchRun.Status.RUNNING, None), (FetchRun.Status.RUNNING, UNREACHABLE)])

    def test_the_results_counters_land_on_the_run(self):
        class Counted(RunResult):
            def counters(self):
                return {"files_fetched": 2, "files_failed": 1}

        run_tracked(self._stop, result=Counted(), data_feed=self.feed, collection=self.collection)

        run = FetchRun.objects.get()
        self.assertEqual((run.files_fetched, run.files_failed), (2, 1))
        self.assertEqual(FetchRunFinished.objects.get().files_fetched, 2)

    def test_without_a_feed_the_loop_runs_untracked(self):
        seen = []

        result = run_tracked(seen.append, result=RunResult(), data_feed=None, collection=self.collection)

        self.assertEqual(seen, [None])
        self.assertIsNotNone(result.finished_at)
        self.assertFalse(FetchRun.objects.exists())

    # ── one run of the feed at a time (#683) ────────────────────────────────

    def test_an_exclusive_run_does_not_begin_while_another_of_the_feed_is_running(self):
        running = FetchRun.objects.create(data_feed=self.feed, status=FetchRun.Status.RUNNING)
        walked = []

        with self.assertRaises(FeedAlreadyRunning) as raised:
            self._run(walked.append, exclusive=True)

        self.assertEqual(raised.exception.running, running)
        self.assertEqual(walked, [])
        self.assertEqual(list(FetchRun.objects.all()), [running])
        self.assertFalse(FetchRunStarted.objects.exists())

    def test_an_exclusive_run_begins_once_the_feeds_other_runs_have_ended(self):
        FetchRun.objects.create(data_feed=self.feed, status=FetchRun.Status.FAILED)

        self._run(lambda fetch_run: None, exclusive=True)

        self.assertEqual(FetchRun.objects.filter(status=FetchRun.Status.COMPLETED).count(), 1)

    def test_a_run_that_is_not_exclusive_begins_beside_a_running_one(self):
        FetchRun.objects.create(data_feed=self.feed, status=FetchRun.Status.RUNNING)

        self._run(lambda fetch_run: None)

        self.assertEqual(FetchRun.objects.count(), 2)

    # ── the heartbeat (ADR 0031 §9) ─────────────────────────────────────────

    def test_a_run_begins_with_its_heartbeat_stamped(self):
        seen = {}

        def walk(fetch_run):
            seen["heartbeat_at"] = FetchRun.objects.get(pk=fetch_run.pk).heartbeat_at

        self._run(walk)

        self.assertIsNotNone(seen["heartbeat_at"])

    def test_the_heartbeat_beats_while_the_loop_runs_and_stops_when_it_ends(self):
        beats = []

        class Recorder:
            def __init__(self, run_id):
                beats.append(("start", run_id))

            def start(self):
                return self

            def stop(self):
                beats.append(("stop",))

        def walk(fetch_run):
            beats.append(("walk", fetch_run.pk))

        with patch("georiva.sources.fetch_run_spine.RunHeartbeat", Recorder):
            self._run(walk)

        run_id = FetchRun.objects.get().pk
        self.assertEqual(beats, [("start", run_id), ("walk", run_id), ("stop",)])

    def test_the_heartbeat_stops_when_the_loop_raises(self):
        stopped = []

        class Recorder:
            def __init__(self, run_id):
                pass

            def start(self):
                return self

            def stop(self):
                stopped.append(True)

        def walk(fetch_run):
            raise RuntimeError("boom")

        with patch("georiva.sources.fetch_run_spine.RunHeartbeat", Recorder):
            self._run(walk)

        self.assertEqual(stopped, [True])

    # ── a run declared dead that finishes after all ─────────────────────────

    def test_a_run_interrupted_while_its_loop_ran_stays_interrupted_when_the_loop_returns(self):
        from georiva.sources.acquisition_recovery import sweep_stale_fetch_runs

        def walk(fetch_run):
            # The sweep declares the run dead while its loop is still going.
            sweep_stale_fetch_runs(run_ids=[fetch_run.pk], resume=False)

        self._run(walk)

        run = FetchRun.objects.get()
        self.assertEqual(run.status, FetchRun.Status.INTERRUPTED)
        self.assertEqual(FetchRunFinished.objects.filter(outcome="completed").count(), 0)
        self.assertEqual(FetchRunFinished.objects.count(), 1)

    def test_a_late_finish_leaves_the_feed_as_the_sweep_left_it(self):
        from georiva.sources.acquisition_recovery import sweep_stale_fetch_runs

        def walk(fetch_run):
            sweep_stale_fetch_runs(run_ids=[fetch_run.pk], resume=False)

        self._run(walk)

        self.feed.refresh_from_db()
        self.assertEqual(self.feed.last_run_status, "failed")
        self.assertEqual(self.feed.total_runs, 0)


class RunHeartbeatTests(TestCase):
    def setUp(self):
        catalog = Catalog.objects.create(
            organisation=make_organisation(), name="Test", slug="test", file_format="grib2"
        )
        self.feed = DataFeed.objects.create(name="Feed", catalog=catalog)

    def _backdated_run(self, status=FetchRun.Status.RUNNING):
        run = FetchRun.objects.create(data_feed=self.feed, status=status)
        long_ago = timezone.now() - timedelta(hours=1)
        FetchRun.objects.filter(pk=run.pk).update(heartbeat_at=long_ago)
        return run, long_ago

    def test_a_tick_stamps_a_running_run(self):
        run, long_ago = self._backdated_run()

        RunHeartbeat(run.pk).tick()

        run.refresh_from_db()
        self.assertGreater(run.heartbeat_at, long_ago)

    def test_a_tick_leaves_a_finished_run_alone(self):
        run, long_ago = self._backdated_run(status=FetchRun.Status.INTERRUPTED)

        RunHeartbeat(run.pk).tick()

        run.refresh_from_db()
        self.assertEqual(run.heartbeat_at, long_ago)

    def test_a_stopped_heartbeat_does_not_tick(self):
        run, long_ago = self._backdated_run()
        heartbeat = RunHeartbeat(run.pk)

        heartbeat.stop()
        heartbeat.tick()

        run.refresh_from_db()
        self.assertEqual(run.heartbeat_at, long_ago)

    def test_the_interval_is_a_setting(self):
        with self.settings(GEORIVA_FETCH_RUN_HEARTBEAT_SECONDS=7):
            self.assertEqual(RunHeartbeat(1).interval, 7)


class RecordNotAttemptedTests(TestCase):
    def setUp(self):
        catalog = Catalog.objects.create(
            organisation=make_organisation(), name="Test", slug="test", file_format="grib2"
        )
        self.collection = Collection.objects.create(name="Col", slug="col", catalog=catalog)
        self.feed = DataFeed.objects.create(name="Feed", catalog=catalog)

    def test_the_run_fails_at_once_with_the_reason_and_was_never_started(self):
        reason = "not attempted: source unavailable — aborted in Other"

        result = record_not_attempted(RunResult(), reason, data_feed=self.feed, collection=self.collection)

        run = FetchRun.objects.get()
        self.assertEqual((run.status, run.error_message), (FetchRun.Status.FAILED, reason))
        self.assertEqual(run.retry_due_at, run.finished_at + timedelta(minutes=5))
        self.assertEqual(result.stop_reason, reason)
        self.assertFalse(FetchRunStarted.objects.exists())
        self.assertEqual(FetchRunFinished.objects.get().outcome, "failed")
        self.assertFalse(FetchedFile.objects.exists())


class RunPhasesTests(TestCase):
    """A run's loop names its stages; the run keeps them (ADR 0031 §10)."""

    def setUp(self):
        catalog = Catalog.objects.create(
            organisation=make_organisation(), name="Test", slug="test", file_format="grib2"
        )
        self.collection = Collection.objects.create(name="Col", slug="col", catalog=catalog)
        self.feed = DataFeed.objects.create(name="Feed", catalog=catalog)

    def _run(self, walk, result=None):
        result = result or RunResult()
        return run_tracked(
            lambda fetch_run: walk(fetch_run, result.progress),
            result=result,
            data_feed=self.feed,
            collection=self.collection,
        )

    @staticmethod
    def _by_name(phases):
        return {phase["name"]: phase for phase in phases}

    def test_the_stages_a_loop_names_are_on_the_run_while_it_runs(self):
        seen = {}

        def walk(fetch_run, progress):
            progress.expect("Listing window", "Indexing items")
            progress.phase("Listing window")
            seen["phases"] = FetchRun.objects.get(pk=fetch_run.pk).phases

        self._run(walk)

        phases = self._by_name(seen["phases"])
        self.assertEqual(list(phases), ["Listing window", "Indexing items"])
        self.assertEqual(phases["Listing window"]["status"], "running")
        self.assertEqual(phases["Indexing items"]["status"], "pending")

    def test_a_completed_run_keeps_its_stages_each_closed_with_its_duration(self):
        def walk(fetch_run, progress):
            progress.expect("Listing window", "Indexing items")
            progress.phase("Listing window")
            progress.phase("Indexing items", total=3)
            progress.advance(3)
            progress.count("indexed", 2)

        self._run(walk)

        phases = self._by_name(FetchRun.objects.get().phases)
        self.assertEqual([p["status"] for p in phases.values()], ["done", "done"])
        self.assertIsNotNone(phases["Listing window"]["duration"])
        self.assertEqual((phases["Indexing items"]["position"], phases["Indexing items"]["total"]), (3, 3))
        self.assertEqual(phases["Indexing items"]["counts"], {"indexed": 2})

    def test_a_stopped_run_fails_the_stage_it_stopped_in(self):
        def walk(fetch_run, progress):
            progress.expect("Listing window", "Indexing items")
            progress.phase("Listing window")
            raise RunStopped(UNREACHABLE)

        self._run(walk)

        phases = self._by_name(FetchRun.objects.get().phases)
        self.assertEqual(phases["Listing window"]["status"], "failed")
        self.assertEqual(phases["Indexing items"]["status"], "pending")

    def test_a_loop_that_names_no_stages_leaves_none(self):
        self._run(lambda fetch_run, progress: None)

        self.assertEqual(FetchRun.objects.get().phases, [])

    def test_the_sweep_fails_the_stage_a_dead_run_was_in(self):
        from georiva.sources.acquisition_recovery import sweep_stale_fetch_runs

        run = FetchRun.objects.create(
            data_feed=self.feed,
            status=FetchRun.Status.RUNNING,
            phases=[
                {"name": "Listing window", "status": "done", "duration": 1.0},
                {"name": "Indexing items", "status": "running", "duration": None},
            ],
        )

        sweep_stale_fetch_runs(run_ids=[run.pk], resume=False)

        run.refresh_from_db()
        self.assertEqual([p["status"] for p in run.phases], ["done", "failed"])

    def test_without_a_feed_the_stages_are_tracked_in_memory_only(self):
        result = RunResult()

        run_tracked(lambda fetch_run: result.progress.phase("Planning"), result=result, data_feed=None, collection=None)

        self.assertEqual([p["name"] for p in result.progress.phases], ["Planning"])
