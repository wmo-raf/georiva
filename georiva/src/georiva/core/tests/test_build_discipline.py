"""The discipline a derived artefact is rebuilt under (ADR 0027).

The first builder debugged this machinery once already — the double-dispatch
race of #398, and the recycled-claim window that claiming alone does not close.
What is pinned here is the part that was expensive to learn:

- a build is claimed in the same conditional UPDATE that decides to dispatch it,
  so a record queued behind a backlog is not dispatched again by the next sweep;
- the claim identifies the *dispatch*, not the worker, so a copy whose claim was
  recycled while it waited stands down instead of running beside its
  replacement;
- an expired lock is the only crash recovery there is, and it has to cover the
  queued window as well as the build.
"""

import contextvars
import logging
import threading
from datetime import timedelta
from unittest.mock import MagicMock, patch

from django.db import connection, models
from django.dispatch import receiver
from django.test import TestCase, override_settings
from django.utils import timezone

from georiva.config.celery import app
from georiva.core import phases
from georiva.core.build_discipline import (
    BuildAttemptLog,
    BuildBlocked,
    BuildDisciplinedModel,
    BuildFacts,
    BuildNoData,
    BuildSuperseded,
    build_attempt,
    dispatch_build,
    hooks,
    stand_down,
    sweep_builds,
)
from georiva.core.build_discipline.heartbeat import Heartbeat
from georiva.core.build_discipline.tasks import ChainedBuildTask
from georiva.events.context import current_context, new_context, use_context
from georiva.events.tasks import context_to_headers


class Buildable(BuildDisciplinedModel):
    """A concrete subclass standing in for a real one.

    Defined in a test module, so the app registry only ever sees it during a
    test run and ``makemigrations`` never does.
    """

    label = models.CharField(max_length=50, blank=True, default="")
    #: What the fixture's configuration lacks; blank means nothing blocks it.
    missing = models.CharField(max_length=100, blank=True, default="")

    class Meta:
        app_label = "georivacore"


@hooks.blocked_reason_for(Buildable)
def _missing_configuration(record):
    """What blocks the fixture, registered as an app registers its own."""
    return f"no {record.missing} configured" if record.missing else None


#: Every ``build_blocked`` received, as ``(pk, reason, attempt pk or None)``.
entered_blocked = []
#: Every ``build_task_failed`` received, as ``(pk, error, attempt, correlation in force)``.
task_failed = []


@receiver(hooks.build_blocked, sender=Buildable)
def _entered_blocked(sender, record, reason, attempt=None, **kwargs):
    entered_blocked.append((record.pk, reason, attempt.pk if attempt is not None else None))


@receiver(hooks.build_task_failed, sender=Buildable)
def _task_failed(sender, record, error, attempt=None, **kwargs):
    context = current_context()
    task_failed.append((record.pk, error, attempt, context.correlation_id if context else None))


class BuildableLog(BuildAttemptLog):
    TARGET_FIELD = "target"

    target = models.ForeignKey(Buildable, on_delete=models.CASCADE, related_name="build_logs")
    mode = models.CharField(max_length=20, blank=True, default="")

    class Meta(BuildAttemptLog.Meta):
        app_label = "georivacore"


@app.task(
    name="georiva.core.tests.build_probe",
    base=ChainedBuildTask,
    bind=True,
    build_model="georivacore.Buildable",
    build_log_model="georivacore.BuildableLog",
)
def build_probe(self, pk, claim="", then="build"):
    """A build task as a plugin writes one, told how to end by ``then``."""
    record = Buildable.objects.get(pk=pk)
    if stand_down(record, claim):
        return
    record.refresh_build_lock(f"celery-{self.request.id}")
    if then == "raise before building":
        raise RuntimeError("the store would not open")
    with build_attempt(BuildableLog, record):
        if then == "raise while building":
            raise ValueError("the grid moved")
    record.mark_ready()


class BuildDisciplineTestCase(TestCase):
    """Creates the two tables for the fixture models above.

    DDL is transactional in Postgres and this runs inside the class-level
    atomic block, so the tables go away with it whatever the tests do.
    """

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        with connection.schema_editor() as editor:
            editor.create_model(Buildable)
            editor.create_model(BuildableLog)

    def make(self, status=Buildable.Status.PENDING, **kwargs):
        return Buildable.objects.create(status=status, **kwargs)

    def reread(self, record):
        return Buildable.objects.get(pk=record.pk)


class ClaimTests(BuildDisciplineTestCase):
    def test_a_claim_moves_the_record_to_building_and_records_the_token(self):
        record = self.make()

        self.assertTrue(Buildable.claim_for_build(record.pk, "sweep-abc123"))

        record = self.reread(record)
        self.assertEqual(record.status, Buildable.Status.BUILDING)
        self.assertEqual(record.locked_by, "sweep-abc123")
        self.assertIsNotNone(record.locked_at)

    def test_only_one_of_two_racing_claims_wins(self):
        record = self.make()

        first = Buildable.claim_for_build(record.pk, "sweep-aaa")
        second = Buildable.claim_for_build(record.pk, "sweep-bbb")

        self.assertEqual([first, second], [True, False])
        self.assertEqual(self.reread(record).locked_by, "sweep-aaa")

    def test_stale_and_failed_are_claimable_but_ready_is_not(self):
        for status in (Buildable.Status.PENDING, Buildable.Status.STALE, Buildable.Status.FAILED):
            with self.subTest(status=status):
                self.assertTrue(Buildable.claim_for_build(self.make(status).pk, "c"))

        for status in (Buildable.Status.READY, Buildable.Status.NO_DATA):
            with self.subTest(status=status):
                self.assertFalse(Buildable.claim_for_build(self.make(status).pk, "c"))

    def test_force_claims_a_record_that_does_not_need_building(self):
        record = self.make(Buildable.Status.READY)

        self.assertTrue(Buildable.claim_for_build(record.pk, "operator-1", force=True))
        self.assertEqual(self.reread(record).status, Buildable.Status.BUILDING)

    def test_force_still_refuses_a_lock_someone_is_holding(self):
        record = self.make(Buildable.Status.BUILDING, locked_at=timezone.now(), locked_by="worker-1")

        self.assertFalse(Buildable.claim_for_build(record.pk, "operator-1", force=True))
        self.assertEqual(self.reread(record).locked_by, "worker-1")

    def test_force_takes_over_a_lock_that_has_expired(self):
        expired = timezone.now() - Buildable.LOCK_TIMEOUT - timedelta(minutes=1)
        record = self.make(Buildable.Status.BUILDING, locked_at=expired, locked_by="dead-worker")

        self.assertTrue(Buildable.claim_for_build(record.pk, "operator-1", force=True))

    def test_a_claim_clears_the_previous_error(self):
        record = self.make(Buildable.Status.FAILED, error="last time it exploded")

        Buildable.claim_for_build(record.pk, "c")

        self.assertEqual(self.reread(record).error, "")


class LockRecoveryTests(BuildDisciplineTestCase):
    def test_an_expired_lock_returns_the_record_to_pending(self):
        expired = timezone.now() - Buildable.LOCK_TIMEOUT - timedelta(seconds=1)
        record = self.make(Buildable.Status.BUILDING, locked_at=expired, locked_by="dead")

        self.assertEqual(Buildable.reset_stale_locks(), 1)

        record = self.reread(record)
        self.assertEqual(record.status, Buildable.Status.PENDING)
        self.assertEqual(record.locked_by, "")
        self.assertIsNone(record.locked_at)

    def test_a_live_lock_is_left_alone(self):
        self.make(Buildable.Status.BUILDING, locked_at=timezone.now(), locked_by="alive")

        self.assertEqual(Buildable.reset_stale_locks(), 0)

    def test_refreshing_restarts_the_clock_without_taking_the_lock(self):
        old = timezone.now() - timedelta(minutes=20)
        record = self.make(Buildable.Status.BUILDING, locked_at=old, locked_by="claim-1")

        record.refresh_build_lock("celery-task-9")

        record = self.reread(record)
        self.assertGreater(record.locked_at, old)
        self.assertEqual(record.locked_by, "celery-task-9")

    def test_holds_claim_is_true_for_the_token_on_the_row(self):
        record = self.make(Buildable.Status.BUILDING, locked_by="claim-1")

        self.assertTrue(record.holds_claim("claim-1"))
        self.assertFalse(record.holds_claim("claim-2"))

    def test_a_blank_claim_predates_claims_and_is_trusted(self):
        record = self.make(Buildable.Status.BUILDING, locked_by="claim-1")

        self.assertTrue(record.holds_claim(""))


class TransitionTests(BuildDisciplineTestCase):
    def test_ready_clears_the_lock_and_stamps_the_build(self):
        record = self.make(Buildable.Status.BUILDING, locked_at=timezone.now(), locked_by="c", error="old")

        record.mark_ready(input_fingerprint="run-42", label="kenya")

        record = self.reread(record)
        self.assertEqual(record.status, Buildable.Status.READY)
        self.assertEqual(record.input_fingerprint, "run-42")
        self.assertEqual(record.label, "kenya")
        self.assertEqual(record.locked_by, "")
        self.assertEqual(record.error, "")
        self.assertIsNotNone(record.built_at)

    def test_failure_keeps_the_message_and_releases_the_lock(self):
        record = self.make(Buildable.Status.BUILDING, locked_at=timezone.now(), locked_by="c")

        record.mark_failed("boom")

        record = self.reread(record)
        self.assertEqual(record.status, Buildable.Status.FAILED)
        self.assertEqual(record.error, "boom")
        self.assertIsNone(record.locked_at)

    def test_a_long_error_is_truncated_rather_than_refused(self):
        record = self.make()

        record.mark_failed("x" * 5000)

        self.assertEqual(len(self.reread(record).error), 2000)

    def test_stale_applies_to_ready_and_no_data_only(self):
        for status in (Buildable.Status.READY, Buildable.Status.NO_DATA):
            with self.subTest(status=status):
                record = self.make(status)
                record.mark_stale()
                self.assertEqual(self.reread(record).status, Buildable.Status.STALE)

        for status in (Buildable.Status.PENDING, Buildable.Status.BUILDING, Buildable.Status.FAILED):
            with self.subTest(status=status):
                record = self.make(status)
                record.mark_stale()
                self.assertEqual(self.reread(record).status, status)

    def test_marking_a_building_record_stale_would_drop_a_live_claim(self):
        record = self.make(Buildable.Status.BUILDING, locked_at=timezone.now(), locked_by="claim-1")

        record.mark_stale()

        self.assertEqual(self.reread(record).locked_by, "claim-1")

    def test_no_data_is_not_buildable_so_the_sweep_stops_retrying(self):
        record = self.make()

        record.mark_no_data()

        self.assertNotIn(self.reread(record).pk, Buildable.get_buildable().values_list("pk", flat=True))


class QueueRebuildTests(BuildDisciplineTestCase):
    def test_an_operator_can_requeue_a_ready_record(self):
        record = self.make(Buildable.Status.READY)

        self.assertTrue(record.queue_rebuild())
        self.assertEqual(self.reread(record).status, Buildable.Status.PENDING)

    def test_a_record_a_worker_is_holding_is_left_to_it(self):
        record = self.make(Buildable.Status.BUILDING, locked_at=timezone.now(), locked_by="worker")

        self.assertFalse(record.queue_rebuild())
        self.assertEqual(self.reread(record).status, Buildable.Status.BUILDING)

    def test_a_stuck_record_is_reset_like_the_sweep_would(self):
        expired = timezone.now() - Buildable.LOCK_TIMEOUT - timedelta(minutes=5)
        record = self.make(Buildable.Status.BUILDING, locked_at=expired, locked_by="dead")

        self.assertTrue(record.queue_rebuild())
        self.assertEqual(self.reread(record).status, Buildable.Status.PENDING)

    def test_a_building_record_with_no_lock_stamp_is_stuck_not_live(self):
        record = self.make(Buildable.Status.BUILDING, locked_at=None, locked_by="ghost")

        self.assertTrue(record.queue_rebuild())


class FingerprintTests(BuildDisciplineTestCase):
    def test_a_ready_record_over_unchanged_inputs_has_nothing_to_do(self):
        record = self.make(Buildable.Status.READY, input_fingerprint="run-42")

        self.assertTrue(record.is_up_to_date("run-42"))

    def test_changed_inputs_are_not_up_to_date(self):
        record = self.make(Buildable.Status.READY, input_fingerprint="run-42")

        self.assertFalse(record.is_up_to_date("run-43"))

    def test_a_matching_fingerprint_on_a_record_that_is_not_ready_still_builds(self):
        record = self.make(Buildable.Status.STALE, input_fingerprint="run-42")

        self.assertFalse(record.is_up_to_date("run-42"))

    def test_an_unfingerprintable_input_always_builds(self):
        record = self.make(Buildable.Status.READY, input_fingerprint="")

        self.assertFalse(record.is_up_to_date(""))


class DispatchTests(BuildDisciplineTestCase):
    def test_dispatch_claims_before_queueing(self):
        record = self.make()
        task = MagicMock()

        self.assertTrue(dispatch_build(Buildable, record.pk, task, claimed_by="sweep"))

        record = self.reread(record)
        self.assertEqual(record.status, Buildable.Status.BUILDING)
        task.delay.assert_called_once_with(record.pk, record.locked_by)

    def test_the_claim_travels_with_the_task(self):
        record = self.make()
        task = MagicMock()

        dispatch_build(Buildable, record.pk, task)

        (_, claim), _ = task.delay.call_args
        self.assertEqual(claim, self.reread(record).locked_by)
        self.assertTrue(claim.startswith("dispatch-"))

    def test_a_record_already_in_flight_is_not_queued_again(self):
        """The #398 regression: a build waiting behind a backlog is BUILDING,
        not PENDING, so the next sweep passes over it."""
        record = self.make()
        task = MagicMock()
        dispatch_build(Buildable, record.pk, task, claimed_by="sweep")

        self.assertFalse(dispatch_build(Buildable, record.pk, task, claimed_by="sweep"))
        self.assertEqual(task.delay.call_count, 1)

    def test_two_dispatches_of_one_record_never_share_a_claim(self):
        first, second = self.make(), self.make()
        task = MagicMock()

        dispatch_build(Buildable, first.pk, task)
        dispatch_build(Buildable, second.pk, task)

        self.assertNotEqual(self.reread(first).locked_by, self.reread(second).locked_by)

    def test_dispatch_never_names_a_queue(self):
        """ADR 0025: the queue a task declares is the routing, and a caller that
        overrides it silently wins. ``apply_async`` is not reached from here."""
        record = self.make()
        task = MagicMock()

        dispatch_build(Buildable, record.pk, task)

        task.apply_async.assert_not_called()


class StandDownTests(BuildDisciplineTestCase):
    def test_a_copy_holding_the_current_claim_proceeds(self):
        record = self.make(Buildable.Status.BUILDING, locked_by="claim-1")

        self.assertFalse(stand_down(record, "claim-1"))

    def test_a_copy_whose_claim_was_recycled_stands_down(self):
        """The window claiming alone does not close: a queue wait longer than
        LOCK_TIMEOUT frees the row, a later sweep dispatches a replacement, and
        both copies are live."""
        record = self.make(Buildable.Status.BUILDING, locked_by="claim-2")

        self.assertTrue(stand_down(record, "claim-1"))


class SweepTests(BuildDisciplineTestCase):
    def test_the_sweep_recovers_locks_before_looking_for_work(self):
        expired = timezone.now() - Buildable.LOCK_TIMEOUT - timedelta(minutes=1)
        crashed = self.make(Buildable.Status.BUILDING, locked_at=expired, locked_by="dead")
        task = MagicMock()

        result = sweep_builds(Buildable, task)

        self.assertEqual(result.reset, 1)
        self.assertEqual(result.dispatched, 1)
        self.assertEqual(self.reread(crashed).status, Buildable.Status.BUILDING)

    def test_the_sweep_dispatches_every_buildable_record_once(self):
        pending = self.make(Buildable.Status.PENDING)
        stale = self.make(Buildable.Status.STALE)
        failed = self.make(Buildable.Status.FAILED)
        self.make(Buildable.Status.READY)
        self.make(Buildable.Status.NO_DATA)
        task = MagicMock()

        result = sweep_builds(Buildable, task)

        self.assertEqual(result.dispatched, 3)
        dispatched = {call.args[0] for call in task.delay.call_args_list}
        self.assertEqual(dispatched, {pending.pk, stale.pk, failed.pk})

    def test_a_second_sweep_over_a_backlog_dispatches_nothing(self):
        for _ in range(3):
            self.make()
        task = MagicMock()
        sweep_builds(Buildable, task)

        self.assertEqual(sweep_builds(Buildable, task).dispatched, 0)


class BuildLogTests(BuildDisciplineTestCase):
    def test_an_attempt_that_succeeds_is_recorded_with_its_facts(self):
        record = self.make()

        with build_attempt(BuildableLog, record) as facts:
            facts["mode"] = "rebuild"

        log = BuildableLog.objects.get()
        self.assertEqual(log.outcome, BuildableLog.Outcome.SUCCESS)
        self.assertEqual(log.mode, "rebuild")
        self.assertEqual(log.target, record)

    def test_a_failed_attempt_keeps_what_it_had_learned_before_it_died(self):
        record = self.make()

        with self.assertRaises(ValueError):
            with build_attempt(BuildableLog, record) as facts:
                facts["mode"] = "append"
                raise ValueError("the grid moved")

        log = BuildableLog.objects.get()
        self.assertEqual(log.outcome, BuildableLog.Outcome.FAILURE)
        self.assertEqual(log.mode, "append")
        self.assertEqual(log.error, "the grid moved")

    def test_the_exception_propagates_so_the_caller_decides_what_failed_means(self):
        record = self.make()

        with self.assertRaises(ValueError):
            with build_attempt(BuildableLog, record):
                raise ValueError("boom")

        self.assertEqual(self.reread(record).status, Buildable.Status.PENDING)

    def test_a_retention_pass_is_logged_under_its_own_kind(self):
        record = self.make()

        with build_attempt(BuildableLog, record, kind=BuildableLog.Kind.GC):
            pass

        self.assertEqual(BuildableLog.objects.get().kind, BuildableLog.Kind.GC)

    def test_while_a_build_runs_its_attempt_is_recorded_as_running_in_its_chain(self):
        record = self.make()
        context = new_context(actor="system:test")

        with use_context(context), build_attempt(BuildableLog, record):
            log = BuildableLog.objects.get()

        self.assertEqual(log.outcome, BuildableLog.Outcome.RUNNING)
        self.assertIsNone(log.finished_at)
        self.assertEqual(log.correlation_id, context.correlation_id)

    def test_a_build_outside_any_chain_is_recorded_without_a_correlation(self):
        record = self.make()

        with build_attempt(BuildableLog, record):
            pass

        self.assertIsNone(BuildableLog.objects.get().correlation_id)

    def test_a_successful_build_completes_the_row_it_started_rather_than_adding_one(self):
        record = self.make()

        with build_attempt(BuildableLog, record) as facts:
            started = BuildableLog.objects.get()
            facts["mode"] = "rebuild"

        log = BuildableLog.objects.get()
        self.assertEqual(log.pk, started.pk)
        self.assertEqual(log.outcome, BuildableLog.Outcome.SUCCESS)
        self.assertEqual(log.mode, "rebuild")
        self.assertIsNotNone(log.finished_at)

    def test_a_failed_build_completes_the_row_it_started_rather_than_adding_one(self):
        record = self.make()

        with self.assertRaises(ValueError):
            with build_attempt(BuildableLog, record):
                started = BuildableLog.objects.get()
                raise ValueError("the grid moved")

        log = BuildableLog.objects.get()
        self.assertEqual(log.pk, started.pk)
        self.assertEqual(log.outcome, BuildableLog.Outcome.FAILURE)
        self.assertEqual(log.error, "the grid moved")
        self.assertIsNotNone(log.finished_at)

    def test_a_running_attempt_has_no_duration_yet(self):
        record = self.make()

        with build_attempt(BuildableLog, record):
            log = BuildableLog.objects.get()

        self.assertTrue(log.is_running)
        self.assertIsNone(log.duration)

    def test_retention_leaves_a_recent_running_attempt_alone(self):
        with build_attempt(BuildableLog, self.make()):
            self.assertEqual(BuildableLog.prune_expired(), 0)
            self.assertEqual(BuildableLog.objects.count(), 1)

    def test_retention_prunes_a_running_attempt_older_than_the_window(self):
        """Nobody completed it — a claim taken back before its row was tracked,
        a log written by hand — and no worker runs a build for a month, so it
        goes with everything else of its age rather than living forever."""
        record = self.make()
        old = timezone.now() - BuildableLog.RETENTION - timedelta(days=1)
        BuildableLog.objects.create(target=record, kind="build", outcome=BuildableLog.Outcome.RUNNING, started_at=old)

        self.assertEqual(BuildableLog.prune_expired(), 1)
        self.assertFalse(BuildableLog.objects.exists())

    def test_the_running_attempt_is_the_one_of_the_claim_held_now(self):
        record = self.make(Buildable.Status.BUILDING, locked_at=timezone.now(), locked_by="celery-new")
        BuildableLog.objects.create(
            target=record, kind="build", outcome="running", started_at=timezone.now(), claim="celery-old"
        )
        current = BuildableLog.objects.create(
            target=record,
            kind="build",
            outcome="running",
            started_at=timezone.now() - timedelta(minutes=1),
            claim="celery-new",
        )

        self.assertEqual(record.running_attempt(), current)
        self.assertIsNone(self.make().running_attempt())

    def test_duration_is_the_span_of_the_attempt(self):
        record = self.make()
        started = timezone.now() - timedelta(seconds=30)

        log = BuildableLog.record(record, BuildableLog.Kind.BUILD, BuildableLog.Outcome.SUCCESS, started)

        self.assertGreaterEqual(log.duration, timedelta(seconds=30))

    def test_rows_older_than_retention_are_pruned(self):
        record = self.make()
        old = timezone.now() - BuildableLog.RETENTION - timedelta(days=1)
        BuildableLog.record(record, BuildableLog.Kind.BUILD, BuildableLog.Outcome.SUCCESS, old)
        BuildableLog.objects.update(started_at=old)
        BuildableLog.record(record, BuildableLog.Kind.BUILD, BuildableLog.Outcome.SUCCESS, timezone.now())

        self.assertEqual(BuildableLog.prune_expired(), 1)
        self.assertEqual(BuildableLog.objects.count(), 1)


class CapturedLinesTests(BuildDisciplineTestCase):
    """Why a build went wrong, kept on its row (ADR 0055 §5)."""

    def setUp(self):
        self.log = logging.getLogger("georiva.tests.build_capture")
        self.log.setLevel(logging.DEBUG)
        self.addCleanup(self.log.setLevel, logging.NOTSET)
        # Keep the console quiet: the lines are for the row, not the test output.
        quiet = logging.Filter("")
        quiet.filter = lambda record: record.name != self.log.name
        for handler in logging.getLogger().handlers:
            if not isinstance(handler, logging.StreamHandler):
                continue
            handler.addFilter(quiet)
            self.addCleanup(handler.removeFilter, quiet)

    def test_warnings_and_errors_logged_during_a_build_are_kept_and_info_is_not(self):
        record = self.make()

        with build_attempt(BuildableLog, record):
            self.log.info("reading 9 steps")
            self.log.warning("step %s is missing", 6)
            self.log.error("the grid moved")

        log = BuildableLog.objects.get()
        self.assertEqual(
            [(line["level"], line["message"]) for line in log.log_lines],
            [("WARNING", "step 6 is missing"), ("ERROR", "the grid moved")],
        )
        self.assertEqual(log.log_lines[0]["logger"], "georiva.tests.build_capture")
        self.assertEqual(log.log_lines_dropped, 0)

    def test_past_the_cap_further_lines_are_counted_not_kept(self):
        record = self.make()

        with build_attempt(BuildableLog, record):
            for n in range(BuildableLog.MAX_LOG_LINES + 7):
                self.log.warning("line %s", n)

        log = BuildableLog.objects.get()
        self.assertEqual(len(log.log_lines), BuildableLog.MAX_LOG_LINES)
        self.assertEqual(log.log_lines[0]["message"], "line 0")
        self.assertEqual(log.log_lines_dropped, 7)

    def test_lines_logged_by_another_thread_while_the_build_runs_are_not_kept(self):
        record = self.make()

        with build_attempt(BuildableLog, record):
            other = threading.Thread(target=self.log.warning, args=("another build's warning",))
            other.start()
            other.join()
            self.log.warning("this build's warning")

        messages = [line["message"] for line in BuildableLog.objects.get().log_lines]
        self.assertEqual(messages, ["this build's warning"])

    def test_lines_from_a_georiva_logger_that_does_not_propagate_are_kept(self):
        """``georiva.processing`` and its like log to their own handler, never
        the root's — a build calling into them still keeps their warnings."""
        isolated = logging.getLogger("georiva.tests.build_capture_isolated")
        isolated.propagate = False
        isolated.addHandler(logging.NullHandler())
        self.addCleanup(setattr, isolated, "propagate", True)
        self.addCleanup(isolated.handlers.clear)

        with build_attempt(BuildableLog, self.make()):
            isolated.warning("a derivation input is late")

        messages = [line["message"] for line in BuildableLog.objects.get().log_lines]
        self.assertEqual(messages, ["a derivation input is late"])

    def test_lines_from_work_handed_to_a_thread_in_the_builds_context_are_kept(self):
        record = self.make()

        with build_attempt(BuildableLog, record):
            other = threading.Thread(
                target=contextvars.copy_context().run, args=(self.log.warning, "a town did not answer")
            )
            other.start()
            other.join()

        messages = [line["message"] for line in BuildableLog.objects.get().log_lines]
        self.assertEqual(messages, ["a town did not answer"])

    def test_lines_logged_after_the_build_are_not_kept(self):
        record = self.make()

        with build_attempt(BuildableLog, record):
            pass
        self.log.warning("after the build")

        self.assertEqual(BuildableLog.objects.get().log_lines, [])

    def test_a_failed_build_keeps_its_traceback_and_what_it_logged_before_it_died(self):
        record = self.make()

        def read_step():
            raise ValueError("the grid moved")

        with self.assertRaises(ValueError):
            with build_attempt(BuildableLog, record):
                self.log.warning("step 6 is missing")
                read_step()

        log = BuildableLog.objects.get()
        self.assertIn("Traceback (most recent call last)", log.traceback)
        self.assertIn("in read_step", log.traceback)
        self.assertIn("ValueError: the grid moved", log.traceback)
        self.assertEqual([line["message"] for line in log.log_lines], ["step 6 is missing"])

    def test_a_failure_raised_before_the_build_does_anything_keeps_its_traceback(self):
        record = self.make()

        class MissingSomething(Exception):
            pass

        with self.assertRaises(MissingSomething):
            with build_attempt(BuildableLog, record):
                raise MissingSomething("no task context")

        self.assertIn("MissingSomething: no task context", BuildableLog.objects.get().traceback)

    def test_a_clean_build_keeps_no_lines_and_no_traceback(self):
        record = self.make()

        with build_attempt(BuildableLog, record):
            self.log.info("all fine")

        log = BuildableLog.objects.get()
        self.assertEqual((log.log_lines, log.log_lines_dropped, log.traceback), ([], 0, ""))


class BlockedTests(BuildDisciplineTestCase):
    """ADR 0054: a build that cannot run until its configuration changes is
    blocked, not failed — and blocked is not buildable."""

    def test_dispatch_blocks_a_record_its_model_says_cannot_build(self):
        record = self.make(missing="slots")
        task = MagicMock()

        self.assertFalse(dispatch_build(Buildable, record.pk, task))

        record = self.reread(record)
        self.assertEqual(record.status, Buildable.Status.BLOCKED)
        self.assertEqual(record.blocked_because, "no slots configured")
        self.assertEqual(record.locked_by, "")
        task.delay.assert_not_called()

    def test_a_blocked_record_is_not_buildable(self):
        self.make(Buildable.Status.BLOCKED, missing="slots")

        self.assertFalse(Buildable.get_buildable().exists())
        self.assertFalse(Buildable.claim_for_build(Buildable.objects.get().pk, "c"))

    def test_the_sweep_blocks_rather_than_claims(self):
        record = self.make(missing="slots")
        task = MagicMock()

        result = sweep_builds(Buildable, task)

        self.assertEqual(result.dispatched, 0)
        self.assertEqual(self.reread(record).status, Buildable.Status.BLOCKED)

    def test_the_sweep_unblocks_a_record_once_its_reason_clears(self):
        """The change that unblocks it is often made elsewhere, by someone who
        does not know the record exists."""
        still = self.make(Buildable.Status.BLOCKED, missing="slots", blocked_because="no slots configured")
        cleared = self.make(Buildable.Status.BLOCKED, blocked_because="no slots configured")
        task = MagicMock()

        result = sweep_builds(Buildable, task)

        self.assertEqual(result.unblocked, 1)
        self.assertEqual(self.reread(still).status, Buildable.Status.BLOCKED)
        self.assertEqual(self.reread(cleared).status, Buildable.Status.BUILDING)
        self.assertEqual(self.reread(cleared).blocked_because, "")
        task.delay.assert_called_once()

    def test_a_dispatch_unblocks_a_record_whose_reason_has_cleared(self):
        record = self.make(Buildable.Status.BLOCKED, blocked_because="no slots configured")
        task = MagicMock()

        self.assertTrue(dispatch_build(Buildable, record.pk, task))
        self.assertEqual(self.reread(record).status, Buildable.Status.BUILDING)

    def test_a_forced_dispatch_still_blocks(self):
        record = self.make(Buildable.Status.READY, missing="slots")

        self.assertFalse(dispatch_build(Buildable, record.pk, MagicMock(), force=True))
        self.assertEqual(self.reread(record).status, Buildable.Status.BLOCKED)

    def test_dispatch_never_blocks_a_record_a_worker_is_holding(self):
        record = self.make(Buildable.Status.BUILDING, locked_at=timezone.now(), locked_by="claim-1", missing="slots")

        self.assertFalse(dispatch_build(Buildable, record.pk, MagicMock(), force=True))
        self.assertEqual(self.reread(record).locked_by, "claim-1")

    def test_an_operator_requeue_of_a_record_that_cannot_build_blocks_it(self):
        record = self.make(Buildable.Status.READY, missing="slots")

        self.assertFalse(record.queue_rebuild())

        record = self.reread(record)
        self.assertEqual(record.status, Buildable.Status.BLOCKED)
        self.assertEqual(record.blocked_because, "no slots configured")

    def test_a_refusal_during_the_build_blocks_and_is_logged(self):
        record = self.make(Buildable.Status.BUILDING, locked_at=timezone.now(), locked_by="celery-1")

        with build_attempt(BuildableLog, record) as facts:
            facts["mode"] = "plan"
            raise BuildBlocked("no variable mapped to slot 2t")

        record = self.reread(record)
        self.assertEqual(record.status, Buildable.Status.BLOCKED)
        self.assertEqual(record.blocked_because, "no variable mapped to slot 2t")
        self.assertEqual(record.locked_by, "")
        log = BuildableLog.objects.get()
        self.assertEqual(log.outcome, BuildableLog.Outcome.BLOCKED)
        self.assertEqual(log.error, "no variable mapped to slot 2t")
        self.assertEqual(log.mode, "plan")

    def test_any_other_exception_still_propagates_for_the_caller_to_fail(self):
        record = self.make(Buildable.Status.BUILDING, locked_at=timezone.now(), locked_by="celery-1")

        with self.assertRaises(ValueError):
            with build_attempt(BuildableLog, record):
                raise ValueError("boom")

        self.assertEqual(self.reread(record).status, Buildable.Status.BUILDING)

    def test_a_successful_build_clears_the_reason(self):
        record = self.make(Buildable.Status.BUILDING, blocked_because="old")

        record.mark_ready()

        self.assertEqual(self.reread(record).blocked_because, "")


class EnteringBlockedTests(BuildDisciplineTestCase):
    """``build_blocked`` is sent on the change into BLOCKED and on nothing else,
    so an app can say it happened once (georiva#847)."""

    def setUp(self):
        entered_blocked.clear()

    def test_a_dispatch_that_blocks_calls_it_once_with_the_reason(self):
        record = self.make(missing="slots")

        dispatch_build(Buildable, record.pk, MagicMock())

        self.assertEqual(entered_blocked, [(record.pk, "no slots configured", None)])

    def test_sweeps_that_find_it_still_blocked_do_not_call_it_again(self):
        record = self.make(missing="slots")
        sweep_builds(Buildable, MagicMock())

        sweep_builds(Buildable, MagicMock())
        dispatch_build(Buildable, record.pk, MagicMock())
        Buildable.objects.get(pk=record.pk).queue_rebuild()

        self.assertEqual(len(entered_blocked), 1)

    def test_leaving_and_entering_again_calls_it_again(self):
        record = self.make(missing="slots")
        dispatch_build(Buildable, record.pk, MagicMock())
        Buildable.objects.filter(pk=record.pk).update(missing="")
        sweep_builds(Buildable, MagicMock())  # unblocked, claimed
        Buildable.objects.filter(pk=record.pk).update(
            status=Buildable.Status.STALE, locked_at=None, locked_by="", missing="units"
        )

        dispatch_build(Buildable, record.pk, MagicMock())

        self.assertEqual([reason for _, reason, _ in entered_blocked], ["no slots configured", "no units configured"])

    def test_an_operator_requeue_that_blocks_calls_it(self):
        record = self.make(Buildable.Status.READY, missing="slots")

        record.queue_rebuild()

        self.assertEqual(entered_blocked, [(record.pk, "no slots configured", None)])

    def test_a_refusal_during_the_build_calls_it_with_the_attempt(self):
        record = self.make(Buildable.Status.BUILDING, locked_at=timezone.now(), locked_by="celery-1")

        with build_attempt(BuildableLog, record):
            raise BuildBlocked("no variable mapped to slot 2t")

        self.assertEqual(entered_blocked, [(record.pk, "no variable mapped to slot 2t", BuildableLog.objects.get().pk)])

    def test_a_record_that_is_not_blocked_never_calls_it(self):
        record = self.make()

        sweep_builds(Buildable, MagicMock())
        Buildable.objects.get(pk=record.pk).queue_rebuild()

        self.assertEqual(entered_blocked, [])

    def test_a_hook_that_raises_does_not_undo_or_interrupt_the_block(self):
        record = self.make(missing="slots")

        def raises(**kwargs):
            raise RuntimeError("no context")

        hooks.build_blocked.connect(raises, sender=Buildable)
        self.addCleanup(hooks.build_blocked.disconnect, raises, sender=Buildable)
        self.assertFalse(dispatch_build(Buildable, record.pk, MagicMock()))

        record = self.reread(record)
        self.assertEqual(record.status, Buildable.Status.BLOCKED)
        self.assertEqual(record.blocked_because, "no slots configured")


class BackoffTests(BuildDisciplineTestCase):
    """ADR 0054: FAILED is retried by the sweep after 5 min, then 15, then an
    hour and no longer — and anything a person or new data does resets it."""

    def fail_build(self, record, times=1):
        for _ in range(times):
            record.mark_failed("boom")
        return self.reread(record)

    def wait_due(self, record):
        """Move the record's retry into the past, as time passing would."""
        Buildable.objects.filter(pk=record.pk).update(retry_after=timezone.now() - timedelta(seconds=1))

    def test_the_delay_grows_five_fifteen_sixty_then_stays(self):
        record = self.make(Buildable.Status.BUILDING)
        expected = [5, 15, 60, 60]

        for attempt, minutes in enumerate(expected, start=1):
            with self.subTest(attempt=attempt):
                before = timezone.now()
                record = self.fail_build(record)
                self.assertEqual(record.attempts, attempt)
                delay = record.retry_after - before
                self.assertGreaterEqual(delay, timedelta(minutes=minutes))
                self.assertLess(delay, timedelta(minutes=minutes, seconds=10))

    def test_the_sweep_leaves_a_failed_record_until_its_retry_is_due(self):
        record = self.fail_build(self.make(Buildable.Status.BUILDING))
        task = MagicMock()

        self.assertEqual(sweep_builds(Buildable, task).dispatched, 0)

        self.wait_due(record)
        self.assertEqual(sweep_builds(Buildable, task).dispatched, 1)

    def test_a_success_resets_the_count(self):
        record = self.fail_build(self.make(Buildable.Status.BUILDING), times=2)

        record.mark_ready()

        record = self.reread(record)
        self.assertEqual(record.attempts, 0)
        self.assertIsNone(record.retry_after)

    def test_the_sweeps_own_retry_keeps_backing_off(self):
        record = self.fail_build(self.make(Buildable.Status.BUILDING))
        self.wait_due(record)
        sweep_builds(Buildable, MagicMock())

        record = self.fail_build(record)

        self.assertEqual(record.attempts, 2)

    def test_an_operator_requeue_resets_the_backoff(self):
        record = self.fail_build(self.make(Buildable.Status.BUILDING), times=3)

        record.queue_rebuild()

        record = self.reread(record)
        self.assertEqual(record.attempts, 0)
        self.assertIn(record.pk, Buildable.get_buildable().values_list("pk", flat=True))

    def test_a_configuration_save_resets_the_backoff(self):
        record = self.fail_build(self.make(Buildable.Status.BUILDING), times=3)

        record.reset_backoff()

        record = self.reread(record)
        self.assertEqual(record.attempts, 0)
        self.assertEqual(record.status, Buildable.Status.FAILED)
        self.assertIn(record.pk, Buildable.get_buildable().values_list("pk", flat=True))

    def test_a_configuration_save_unblocks_a_record_whose_reason_cleared(self):
        record = self.make(Buildable.Status.BLOCKED, blocked_because="no slots configured")

        record.reset_backoff()

        self.assertEqual(self.reread(record).status, Buildable.Status.PENDING)

    def test_a_configuration_save_leaves_a_record_still_blocked(self):
        record = self.make(Buildable.Status.BLOCKED, missing="slots", blocked_because="no slots configured")

        record.reset_backoff()

        self.assertEqual(self.reread(record).status, Buildable.Status.BLOCKED)

    def test_new_inputs_reset_the_backoff(self):
        """A run closing: the signal calls ``mark_stale`` and dispatches."""
        record = self.fail_build(self.make(Buildable.Status.BUILDING), times=2)

        record.mark_stale()

        record = self.reread(record)
        self.assertEqual(record.attempts, 0)
        self.assertIsNone(record.retry_after)
        self.assertTrue(dispatch_build(Buildable, record.pk, MagicMock(), claimed_by="signal"))


class ArrivalDuringBuildTests(BuildDisciplineTestCase):
    """Inputs that arrive while a build runs (#1081): the build may have read the
    old ones already, so the record is built again however that build ends."""

    def build(self, record=None):
        """A build that has started: claimed, then taken over by its worker."""
        record = record or self.make()
        self.assertTrue(Buildable.claim_for_build(record.pk, "sweep-1"))
        record = self.reread(record)
        record.refresh_build_lock("celery-1")
        return record

    def arrive(self, record):
        """A run closes: its receiver marks the record stale, through an instance of its own."""
        self.reread(record).mark_stale()

    def assertBuiltAgain(self, record):
        self.assertEqual(sweep_builds(Buildable, MagicMock()).dispatched, 1)

    def test_a_build_finishing_after_an_arrival_leaves_the_record_stale(self):
        record = self.build()
        self.arrive(record)

        record.mark_ready(input_fingerprint="revision 1")

        settled = self.reread(record)
        self.assertEqual(settled.status, Buildable.Status.STALE)
        self.assertEqual(settled.input_fingerprint, "revision 1")
        self.assertIsNotNone(settled.built_at)
        self.assertEqual(settled.locked_by, "")
        self.assertBuiltAgain(record)

    def test_a_build_finding_no_data_after_an_arrival_leaves_the_record_stale(self):
        record = self.build()

        with build_attempt(BuildableLog, record):
            self.arrive(record)
            raise BuildNoData("no closed run")

        self.assertEqual(self.reread(record).status, Buildable.Status.STALE)
        self.assertBuiltAgain(record)

    def test_a_build_failing_after_an_arrival_is_retried_by_the_next_sweep(self):
        """As inputs arriving just after the failure reset its backoff."""
        record = self.make()
        record.mark_failed("boom")
        Buildable.objects.filter(pk=record.pk).update(retry_after=timezone.now() - timedelta(seconds=1))
        record = self.build(record)
        self.arrive(record)

        record.mark_failed("boom")

        settled = self.reread(record)
        self.assertEqual((settled.status, settled.attempts), (Buildable.Status.FAILED, 0))
        self.assertBuiltAgain(record)

    def test_an_arrival_is_not_forgotten_when_the_configuration_is_saved_during_the_build(self):
        record = self.build()
        self.arrive(record)
        self.reread(record).reset_backoff()

        record.mark_ready()

        self.assertEqual(self.reread(record).status, Buildable.Status.STALE)

    def test_an_arrival_is_answered_by_one_more_build(self):
        record = self.build()
        self.arrive(record)
        record.mark_ready()

        record = self.build(record)
        record.mark_ready()

        self.assertEqual(self.reread(record).status, Buildable.Status.READY)

    def test_an_arrival_during_a_build_lost_with_its_worker_is_answered_by_the_replacement(self):
        record = self.build()
        self.arrive(record)
        Buildable.objects.filter(pk=record.pk).update(locked_at=timezone.now() - timedelta(minutes=5))
        self.assertEqual(Buildable.reset_stale_locks(), 1)

        record = self.build(record)
        record.mark_ready()

        self.assertEqual(self.reread(record).status, Buildable.Status.READY)

    def test_an_arrival_the_starting_build_already_knew_of_needs_no_second_build(self):
        """Inputs that arrived while the build was queued are read by it."""
        record = self.make()
        Buildable.claim_for_build(record.pk, "sweep-1")
        self.arrive(record)
        record = self.reread(record)
        record.refresh_build_lock("celery-1")

        record.mark_ready()

        self.assertEqual(self.reread(record).status, Buildable.Status.READY)

    def test_an_arrival_between_loading_the_record_and_starting_the_build_is_kept(self):
        record = self.make()
        Buildable.claim_for_build(record.pk, "sweep-1")
        record = self.reread(record)
        self.arrive(record)
        record.refresh_build_lock("celery-1")

        record.mark_ready()

        self.assertEqual(self.reread(record).status, Buildable.Status.STALE)

    def test_the_backoff_of_an_earlier_failure_is_not_taken_for_an_arrival(self):
        for claimed in (True, False):
            with self.subTest(claimed=claimed):
                record = self.make()
                record.mark_failed("boom")
                if claimed:
                    Buildable.claim_for_build(record.pk, "admin-1", force=True)
                record.refresh_build_lock("celery-1")

                record.mark_ready()

                self.assertEqual(self.reread(record).status, Buildable.Status.READY)


class LostClaimTests(BuildDisciplineTestCase):
    """A build that went quiet long enough to lose its claim, but is alive (#1081):
    its replacement holds the record now, and what it settles is nobody's."""

    #: The transitions a build ends by, each as a caller makes it.
    SETTLE = {
        "ready": lambda record: record.mark_ready(input_fingerprint="old"),
        "failed": lambda record: record.mark_failed("boom"),
        "blocked": lambda record: record.mark_blocked("no slots configured"),
        "no_data": lambda record: record.mark_no_data(),
    }

    def started(self):
        record = self.make(Buildable.Status.BUILDING, locked_at=timezone.now(), locked_by="sweep-1")
        record.refresh_build_lock("celery-1")
        return record

    def lose_claim(self, record):
        """The sweep takes the claim back and a replacement starts under its own."""
        Buildable.objects.filter(pk=record.pk).update(locked_at=timezone.now() - timedelta(minutes=5))
        Buildable.reset_stale_locks()
        Buildable.claim_for_build(record.pk, "sweep-2")
        self.reread(record).refresh_build_lock("celery-2")

    def row(self, record):
        return Buildable.objects.filter(pk=record.pk).values().get()

    def test_a_build_that_lost_its_claim_settles_nothing_and_is_told(self):
        for name, settle in self.SETTLE.items():
            with self.subTest(settle=name):
                record = self.started()
                self.lose_claim(record)
                before = self.row(record)

                self.assertIs(settle(record), False)

                self.assertEqual(self.row(record), before)
                self.assertEqual(before["locked_by"], "celery-2")

    def test_a_build_holding_its_claim_settles_the_record_and_is_told(self):
        for name, settle in self.SETTLE.items():
            with self.subTest(settle=name):
                record = self.started()

                self.assertIs(settle(record), True)

                self.assertEqual(self.reread(record).status, name)
                self.assertEqual(self.reread(record).locked_by, "")

    def test_a_caller_holding_no_started_claim_settles_the_record(self):
        for name, settle in self.SETTLE.items():
            with self.subTest(settle=name):
                record = self.make(Buildable.Status.STALE)

                self.assertIs(settle(record), True)

                self.assertEqual(self.reread(record).status, name)

    def test_a_build_may_fail_after_it_marked_the_record_ready(self):
        """What a publish does after its markers — refreshing a config, say — can still raise."""
        record = self.started()
        record.mark_ready()

        self.assertIs(record.mark_failed("the config would not write"), True)

        self.assertEqual(self.reread(record).status, Buildable.Status.FAILED)

    def test_a_build_that_lost_its_claim_is_stopped_where_it_asks_or_saves(self):
        record = self.started()
        self.lose_claim(record)
        with self.assertRaises(BuildSuperseded):
            record.require_claim()
        with self.assertRaises(BuildSuperseded):
            record.save_build(label="old")
        self.assertEqual((record.label, self.reread(record).label), ("", ""))

    def test_one_holding_its_claim_or_none_saves(self):
        held, unclaimed = self.make(Buildable.Status.PENDING), self.make(Buildable.Status.READY)
        held.refresh_build_lock("celery-1")
        for record in (held, unclaimed):
            record.require_claim()
            record.save_build(label="new")
            self.assertEqual((record.label, self.reread(record).label), ("new", "new"))

    def test_a_refusal_after_the_claim_was_lost_is_not_announced(self):
        entered_blocked.clear()
        record = self.started()

        with build_attempt(BuildableLog, record):
            self.lose_claim(record)
            raise BuildBlocked("no slots configured")

        self.assertEqual(self.reread(record).locked_by, "celery-2")
        self.assertEqual(entered_blocked, [])


class AbandonedClaimTests(BuildDisciplineTestCase):
    """ADR 0054: a started claim (``celery-…``) sends a heartbeat, so one gone
    quiet for HEARTBEAT_TIMEOUT is a dead worker. A queued claim sends none —
    it may be waiting in a busy queue — and keeps LOCK_TIMEOUT."""

    def quiet_for(self, delta, claim):
        return self.make(Buildable.Status.BUILDING, locked_at=timezone.now() - delta, locked_by=claim)

    def just_past_heartbeat(self):
        return Buildable.HEARTBEAT_TIMEOUT + timedelta(seconds=10)

    def test_the_heartbeat_window_is_about_two_minutes(self):
        self.assertEqual(Buildable.HEARTBEAT_TIMEOUT, timedelta(minutes=2))

    def test_a_quiet_started_claim_is_reset(self):
        record = self.quiet_for(self.just_past_heartbeat(), "celery-f5bc7fae")

        self.assertEqual(Buildable.reset_stale_locks(), 1)
        self.assertEqual(self.reread(record).status, Buildable.Status.PENDING)

    def test_a_queued_claim_waiting_longer_than_the_heartbeat_window_is_not_reset(self):
        record = self.quiet_for(self.just_past_heartbeat(), "sweep-1a2b3c4d")

        self.assertEqual(Buildable.reset_stale_locks(), 0)
        self.assertEqual(self.reread(record).locked_by, "sweep-1a2b3c4d")

    def test_a_started_claim_inside_its_heartbeat_window_is_live(self):
        record = self.quiet_for(timedelta(seconds=30), "celery-f5bc7fae")

        self.assertEqual(Buildable.reset_stale_locks(), 0)
        self.assertTrue(self.reread(record).lock_is_live)

    def test_a_quiet_started_claim_is_not_live(self):
        record = self.quiet_for(self.just_past_heartbeat(), "celery-f5bc7fae")

        self.assertFalse(record.lock_is_live)

    def test_force_takes_over_a_quiet_started_claim(self):
        record = self.quiet_for(self.just_past_heartbeat(), "celery-f5bc7fae")

        self.assertTrue(Buildable.claim_for_build(record.pk, "operator-1", force=True))

    def test_force_still_refuses_a_waiting_queued_claim(self):
        record = self.quiet_for(self.just_past_heartbeat(), "signal-1a2b3c4d")

        self.assertFalse(Buildable.claim_for_build(record.pk, "operator-1", force=True))

    def test_an_operator_requeue_frees_a_quiet_started_claim(self):
        """The 2026-11-30 Republish that answered 'being published right now'
        for half an hour after the worker had restarted."""
        record = self.quiet_for(self.just_past_heartbeat(), "celery-f5bc7fae")

        self.assertTrue(record.queue_rebuild())
        self.assertEqual(self.reread(record).status, Buildable.Status.PENDING)


class HeartbeatTests(BuildDisciplineTestCase):
    def test_a_beat_restarts_the_clock_of_the_claim_it_holds(self):
        old = timezone.now() - timedelta(minutes=1)
        record = self.make(Buildable.Status.BUILDING, locked_at=old, locked_by="celery-1")

        self.assertTrue(Buildable.beat_lock(record.pk, "celery-1"))
        self.assertGreater(self.reread(record).locked_at, old)

    def test_a_beat_never_revives_a_claim_it_no_longer_holds(self):
        old = timezone.now() - timedelta(minutes=1)
        recycled = self.make(Buildable.Status.BUILDING, locked_at=old, locked_by="celery-2")
        finished = self.make(Buildable.Status.READY, locked_at=None, locked_by="")

        self.assertFalse(Buildable.beat_lock(recycled.pk, "celery-1"))
        self.assertFalse(Buildable.beat_lock(finished.pk, ""))
        self.assertEqual(self.reread(recycled).locked_at, old)

    def started(self):
        record = self.make(Buildable.Status.BUILDING, locked_at=timezone.now(), locked_by="sweep-1")
        record.refresh_build_lock("celery-9")
        return record

    def heartbeat_of(self, record):
        """The heartbeat ``build_attempt`` starts for ``record``, its thread never started:
        the test drives its ticks itself (no wall clock)."""
        started = []

        def start(target, facts, kind=None):
            heartbeat = Heartbeat(type(target), facts)
            started.append(heartbeat)
            return heartbeat

        return started, patch.object(Heartbeat, "start", side_effect=start)

    def test_a_tick_beats_under_the_started_claim_of_a_build_naming_no_phases(self):
        record = self.started()
        started, starting = self.heartbeat_of(record)

        later = timezone.now() + Buildable.HEARTBEAT_INTERVAL + timedelta(seconds=1)
        with starting, patch.object(Buildable, "beat_lock") as beat:
            with build_attempt(BuildableLog, record):
                with patch.object(phases, "_now", return_value=later):
                    started[0].tick()

        beat.assert_called_once_with(record.pk, "celery-9")

    def test_a_build_that_names_phases_is_kept_alive_by_its_saves_alone(self):
        """ADR 0055 §3: the save is the heartbeat. A phased build that stops
        saving goes quiet, and its claim is abandoned like a dead worker's."""
        record = self.started()
        started, starting = self.heartbeat_of(record)

        with starting, build_attempt(BuildableLog, record) as facts:
            facts.phase("read")
            with patch.object(Buildable, "beat_lock") as beat:
                started[0].tick()
                started[0].tick()
            Buildable.objects.filter(pk=record.pk).update(
                locked_at=timezone.now() - Buildable.HEARTBEAT_TIMEOUT - timedelta(seconds=1)
            )
            self.assertEqual(Buildable.reset_stale_locks(), 1)

        beat.assert_not_called()
        self.assertTrue(started[0].stopped)
        self.assertEqual(BuildableLog.objects.get().error, BuildableLog.WORKER_LOST)

    def test_the_beat_stops_when_the_build_ends(self):
        record = self.started()
        started, starting = self.heartbeat_of(record)

        with starting, build_attempt(BuildableLog, record):
            pass
        with patch.object(Buildable, "beat_lock") as beat:
            started[0].tick()

        self.assertTrue(started[0].stopped)
        beat.assert_not_called()

    def test_the_thread_ticks_once_per_interval_until_stopped(self):
        """The loop, driven without waiting: each ``wait`` returning False is an
        interval gone by, True is the stop."""
        heartbeat = Heartbeat(Buildable, BuildFacts())
        heartbeat._stopped = MagicMock(**{"wait.side_effect": [False, False, True]})

        with patch.object(heartbeat, "tick") as tick:
            heartbeat._run()

        self.assertEqual(tick.call_count, 2)
        heartbeat._stopped.wait.assert_called_with(Buildable.HEARTBEAT_INTERVAL.total_seconds())


@override_settings(GEORIVA_TASK_CONTEXT_MODE="strict")
class UnstartedBuildTests(BuildDisciplineTestCase):
    """ADR 0054: a build task that fails before its build starts releases its
    claim, rather than leaving the row BUILDING until the lock expires."""

    def claimed(self):
        record = self.make()
        task = MagicMock()
        dispatch_build(Buildable, record.pk, task, claimed_by="signal")
        (pk, claim), _ = task.delay.call_args
        return record, claim

    def run_probe(self, record, claim, then="build", context=True):
        if not context:
            return build_probe.apply(args=(record.pk, claim), kwargs={"then": then}, throw=False)
        headers = context_to_headers(new_context(actor="system:test"))
        return build_probe.apply(args=(record.pk, claim), kwargs={"then": then}, headers=headers, throw=False)

    def test_a_task_refused_for_want_of_context_fails_and_releases_its_claim(self):
        """The 2026-11-30 case: ``MissingTaskContext`` is raised before the
        task body, so nothing inside the body can catch it."""
        record, claim = self.claimed()

        result = self.run_probe(record, claim, context=False)

        self.assertTrue(result.failed())
        record = self.reread(record)
        self.assertEqual(record.status, Buildable.Status.FAILED)
        self.assertEqual(record.locked_by, "")
        self.assertIsNone(record.locked_at)
        self.assertEqual(record.attempts, 1)
        self.assertIsNotNone(record.retry_after)
        self.assertIn("MissingTaskContext", record.error)
        log = BuildableLog.objects.get()
        self.assertEqual(log.outcome, BuildableLog.Outcome.FAILURE)
        self.assertIn("MissingTaskContext", log.error)

    def test_a_task_refused_for_want_of_context_keeps_its_traceback(self):
        """ADR 0055 §5: the failure before any build still says where it came from."""
        record, claim = self.claimed()

        self.run_probe(record, claim, context=False)

        traceback = BuildableLog.objects.get().traceback
        self.assertIn("Traceback (most recent call last)", traceback)
        self.assertIn("MissingTaskContext", traceback)

    def test_a_task_that_raises_after_taking_over_its_claim_releases_it(self):
        record, claim = self.claimed()

        self.run_probe(record, claim, then="raise before building")

        record = self.reread(record)
        self.assertEqual(record.status, Buildable.Status.FAILED)
        self.assertEqual(record.locked_by, "")
        self.assertIn("the store would not open", BuildableLog.objects.get().error)

    def test_a_failure_inside_the_build_is_logged_once(self):
        record, claim = self.claimed()

        self.run_probe(record, claim, then="raise while building")

        self.assertEqual(self.reread(record).status, Buildable.Status.FAILED)
        self.assertEqual(BuildableLog.objects.count(), 1)

    def test_a_build_that_succeeds_is_left_alone(self):
        record, claim = self.claimed()

        self.run_probe(record, claim)

        self.assertEqual(self.reread(record).status, Buildable.Status.READY)

    def test_the_attempt_of_a_task_that_failed_before_building_carries_its_correlation(self):
        record, claim = self.claimed()
        context = new_context(actor="system:test")

        build_probe.apply(
            args=(record.pk, claim),
            kwargs={"then": "raise before building"},
            headers=context_to_headers(context),
            throw=False,
        )

        self.assertEqual(BuildableLog.objects.get().correlation_id, context.correlation_id)

    def test_a_task_that_failed_before_building_says_so_in_its_chain(self):
        """The model's app writes its failed event from this (georiva#845)."""
        task_failed.clear()
        record, claim = self.claimed()
        context = new_context(actor="system:test")

        build_probe.apply(
            args=(record.pk, claim),
            kwargs={"then": "raise before building"},
            headers=context_to_headers(context),
            throw=False,
        )

        [(pk, error, attempt, correlation)] = task_failed
        self.assertEqual(pk, record.pk)
        self.assertIn("the store would not open", error)
        self.assertEqual(attempt, BuildableLog.objects.get())
        self.assertEqual(correlation, context.correlation_id)

    def test_a_task_refused_for_want_of_context_says_so_with_no_chain(self):
        task_failed.clear()
        record, claim = self.claimed()

        self.run_probe(record, claim, context=False)

        [(_, error, attempt, correlation)] = task_failed
        self.assertIn("MissingTaskContext", error)
        self.assertIsNone(attempt.correlation_id)
        self.assertIsNone(correlation)

    def test_a_failure_inside_the_build_left_unsettled_is_sent_with_its_attempt(self):
        task_failed.clear()
        record, claim = self.claimed()

        self.run_probe(record, claim, then="raise while building")

        [(_, error, attempt, _)] = task_failed
        self.assertIn("the grid moved", error)
        self.assertEqual(attempt, BuildableLog.objects.get())

    def test_a_claim_recycled_to_another_copy_is_not_released(self):
        record, claim = self.claimed()
        Buildable.objects.filter(pk=record.pk).update(locked_by="sweep-newer")

        self.run_probe(record, claim, context=False)

        record = self.reread(record)
        self.assertEqual(record.status, Buildable.Status.BUILDING)
        self.assertEqual(record.locked_by, "sweep-newer")
        self.assertFalse(BuildableLog.objects.exists())
