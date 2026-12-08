"""A build's phases, saved where somebody watching can see them (ADR 0055 §2–§4).

The builder names its phases and counts through them on the facts object
``build_attempt`` yields; Build discipline stores them on the attempt row and
knows nothing of what they mean. What is pinned here:

- a phase change is saved straight away, and advances within a phase at most
  every ``SAVE_INTERVAL`` — time is a patched clock, never a sleep;
- however the attempt ends, the phase it was in is closed with it: done on
  success, failed on failure, the earlier ones left done;
- a builder that never starts a phase is recorded exactly as before;
- progress is saved outside the build's own transaction, so another connection
  reads it before the build commits (the last class, on real transactions).
"""

import threading
from datetime import UTC, datetime, timedelta
from unittest import mock

from django.db import connection, transaction
from django.test import TransactionTestCase
from django.utils import timezone

from georiva.core import phases
from georiva.core.build_discipline import BuildBlocked, BuildFacts, BuildNoData, build_attempt, progress
from georiva.core.build_discipline.heartbeat import Heartbeat

from .test_build_discipline import Buildable, BuildableLog, BuildDisciplineTestCase

START = datetime(2026, 11, 30, 12, tzinfo=UTC)


class Clock:
    """What ``progress`` reads the time from, moved by hand."""

    def __init__(self):
        self.now = START

    def __call__(self):
        return self.now

    def tick(self, seconds):
        self.now += timedelta(seconds=seconds)


class ProgressTestCase(BuildDisciplineTestCase):
    def setUp(self):
        super().setUp()
        self.clock = Clock()
        patcher = mock.patch.object(phases, "_now", self.clock)
        patcher.start()
        self.addCleanup(patcher.stop)

    def saved(self):
        """The phases as somebody reading the row sees them."""
        return BuildableLog.objects.get().phases

    def by_name(self, phases):
        return {phase["name"]: phase for phase in phases}


class PhaseTests(ProgressTestCase):
    def test_a_phase_is_saved_on_the_row_as_soon_as_it_starts(self):
        with build_attempt(BuildableLog, self.make()) as facts:
            facts.phase("read", total=12)
            phases = self.saved()

        self.assertEqual(len(phases), 1)
        self.assertEqual(phases[0]["name"], "read")
        self.assertEqual(phases[0]["status"], "running")
        self.assertEqual(phases[0]["total"], 12)
        self.assertEqual(phases[0]["position"], 0)
        self.assertEqual(phases[0]["started_at"], START.isoformat())

    def test_starting_the_next_phase_finishes_the_one_before_with_its_duration(self):
        with build_attempt(BuildableLog, self.make()) as facts:
            facts.phase("plan")
            self.clock.tick(4)
            facts.phase("read")
            phases = self.saved()

        self.assertEqual([phase["status"] for phase in phases], ["done", "running"])
        self.assertEqual(phases[0]["duration"], 4.0)

    def test_phases_expected_up_front_wait_as_pending_in_their_order(self):
        with build_attempt(BuildableLog, self.make()) as facts:
            facts.expect("plan", "read", "write")
            facts.phase("plan")
            phases = self.saved()

        self.assertEqual([phase["name"] for phase in phases], ["plan", "read", "write"])
        self.assertEqual([phase["status"] for phase in phases], ["running", "pending", "pending"])

    def test_an_advance_moves_the_position_and_names_what_it_reached(self):
        with build_attempt(BuildableLog, self.make()) as facts:
            facts.phase("read", total=3)
            facts.advance(label="2t")
            facts.advance(2, label="tp")

        read = self.by_name(self.saved())["read"]
        self.assertEqual(read["position"], 3)
        self.assertEqual(read["label"], "tp")

    def test_many_advances_within_a_phase_are_saved_at_most_once_per_interval(self):
        with build_attempt(BuildableLog, self.make()) as facts:
            facts.phase("read", total=100)
            for _ in range(50):
                facts.advance()
                self.clock.tick(0.05)
            unsaved = self.saved()[0]["position"]

            self.clock.tick(progress.SAVE_INTERVAL.total_seconds())
            facts.advance()
            saved = self.saved()[0]["position"]

        self.assertEqual(unsaved, 0)
        self.assertEqual(saved, 51)

    def test_a_phase_change_is_saved_however_recently_the_last_save_was(self):
        with build_attempt(BuildableLog, self.make()) as facts:
            facts.phase("plan")
            facts.phase("read")
            phases = self.saved()

        self.assertEqual([phase["name"] for phase in phases], ["plan", "read"])

    def test_a_phase_counts_named_figures_beside_its_position(self):
        """What a builder can count that is not the phase's own position — the
        points a read covers, say (ADR 0055 §2)."""
        with build_attempt(BuildableLog, self.make()) as facts:
            facts.phase("read", total=61)
            facts.count("points", 1320)
            self.clock.tick(progress.SAVE_INTERVAL.total_seconds())
            facts.advance()
            during = self.saved()[0]

        self.assertEqual(during["counts"], {"points": 1320})
        self.assertEqual(during["position"], 1)

    def test_advancing_outside_any_phase_is_refused(self):
        with self.assertRaises(RuntimeError):
            with build_attempt(BuildableLog, self.make()) as facts:
                facts.advance()


class CompletionTests(ProgressTestCase):
    def test_a_successful_build_finishes_the_phase_it_was_in(self):
        with build_attempt(BuildableLog, self.make()) as facts:
            facts.phase("plan")
            self.clock.tick(1)
            facts.phase("write", total=2)
            facts.advance(2)
            self.clock.tick(3)

        write = self.by_name(self.saved())["write"]
        self.assertEqual(write["status"], "done")
        self.assertEqual(write["duration"], 3.0)
        self.assertEqual(write["position"], 2)

    def test_a_failed_build_marks_the_phase_it_failed_in_and_keeps_the_earlier_ones_done(self):
        with self.assertRaises(ValueError):
            with build_attempt(BuildableLog, self.make()) as facts:
                facts.expect("plan", "read", "write")
                facts.phase("plan")
                self.clock.tick(1)
                facts.phase("read", total=10)
                facts.advance(4)
                self.clock.tick(2)
                raise ValueError("the grid moved")

        log = BuildableLog.objects.get()
        phases = self.by_name(log.phases)
        self.assertEqual(log.outcome, BuildableLog.Outcome.FAILURE)
        self.assertEqual(phases["plan"]["status"], "done")
        self.assertEqual(phases["read"]["status"], "failed")
        self.assertEqual(phases["read"]["position"], 4)
        self.assertEqual(phases["read"]["duration"], 2.0)
        self.assertEqual(phases["write"]["status"], "pending")

    def test_a_blocked_build_marks_the_phase_it_stopped_in_blocked_not_failed(self):
        with build_attempt(BuildableLog, self.make()) as facts:
            facts.expect("plan", "read")
            facts.phase("plan")
            raise BuildBlocked("no variable mapped to slot 2t")

        phases = self.by_name(BuildableLog.objects.get().phases)
        self.assertEqual(phases["plan"]["status"], progress.BLOCKED)
        self.assertEqual(phases["read"]["status"], progress.PENDING)

    def test_a_build_with_no_data_ends_waiting_for_data_not_failed(self):
        """ADR 0054: nothing to build from is NO_DATA, a state of its own — nobody
        has anything to fix, and the sweep leaves it until data arrives."""
        record = self.make()
        with build_attempt(BuildableLog, record) as facts:
            facts.expect("plan", "read")
            facts.phase("plan")
            raise BuildNoData("no run has data for every variable yet")

        log = BuildableLog.objects.get()
        self.assertEqual(log.outcome, BuildableLog.Outcome.NO_DATA)
        self.assertEqual(log.error, "no run has data for every variable yet")
        self.assertIsNotNone(log.finished_at)
        self.assertEqual(self.by_name(log.phases)["plan"]["status"], progress.DONE)
        self.assertEqual(self.reread(record).status, Buildable.Status.NO_DATA)

    def test_a_builder_that_never_starts_a_phase_is_recorded_as_before(self):
        with build_attempt(BuildableLog, self.make()) as facts:
            facts["mode"] = "rebuild"

        log = BuildableLog.objects.get()
        self.assertEqual(log.outcome, BuildableLog.Outcome.SUCCESS)
        self.assertEqual(log.mode, "rebuild")
        self.assertEqual(log.phases, [])

    def test_facts_still_land_in_their_columns_beside_the_phases(self):
        with build_attempt(BuildableLog, self.make()) as facts:
            facts.phase("plan")
            facts["mode"] = "append"

        log = BuildableLog.objects.get()
        self.assertEqual(log.mode, "append")
        self.assertEqual(len(log.phases), 1)


class ProgressIsTheHeartbeatTests(ProgressTestCase):
    """ADR 0055 §3: the progress save refreshes the lock, so a started claim is
    kept alive by the build saying how far it has got."""

    def started(self):
        record = self.make(Buildable.Status.BUILDING, locked_at=timezone.now(), locked_by="sweep-1")
        record.refresh_build_lock("celery-9")
        Buildable.objects.filter(pk=record.pk).update(locked_at=timezone.now() - timedelta(minutes=1))
        return record

    def test_a_progress_save_restarts_the_clock_of_the_claim(self):
        record = self.started()
        before = self.reread(record).locked_at

        with build_attempt(BuildableLog, record) as facts:
            facts.phase("read")
            during = self.reread(record).locked_at

        self.assertGreater(during, before)

    def test_a_progress_save_never_revives_a_claim_the_build_no_longer_holds(self):
        record = self.started()

        with build_attempt(BuildableLog, record) as facts:
            Buildable.objects.filter(pk=record.pk).update(locked_by="celery-10")
            before = self.reread(record).locked_at
            facts.phase("read")
            during = self.reread(record).locked_at

        self.assertEqual(during, before)

    def test_the_tick_saves_a_build_naming_no_phases_once_it_has_gone_quiet(self):
        record = self.started()
        interval = Buildable.HEARTBEAT_INTERVAL
        with build_attempt(BuildableLog, record) as facts:
            heartbeat = Heartbeat(Buildable, facts)
            self.clock.tick(interval.total_seconds() - 1)
            with mock.patch.object(Buildable, "beat_lock") as early:
                heartbeat.tick()
            self.clock.tick(1)
            with mock.patch.object(Buildable, "beat_lock") as quiet:
                heartbeat.tick()

        early.assert_not_called()
        quiet.assert_called_once_with(record.pk, "celery-9")


class WorkerLostTests(ProgressTestCase):
    """ADR 0055 §7: a started claim found abandoned has its ``running`` row
    completed as a failure, "worker lost", with the phases it reached.

    A dead worker is what it leaves behind: an open row whose facts saved some
    phases, and a lock nobody has refreshed since."""

    def died_while_reading(self, claim="celery-9"):
        record = self.make(Buildable.Status.BUILDING, locked_at=timezone.now(), locked_by="sweep-1")
        record.refresh_build_lock(claim)
        facts = BuildFacts(BuildableLog.open(record, BuildableLog.Kind.BUILD))
        facts.expect("plan", "read", "write")
        facts.phase("plan")
        self.clock.tick(3)
        facts.phase("read", total=10)
        facts.advance(4)
        facts.phase("read", total=10)  # a phase change saves; nothing after it does
        self.go_quiet(record)
        return record

    def go_quiet(self, record):
        quiet = Buildable.HEARTBEAT_TIMEOUT + timedelta(seconds=10)
        Buildable.objects.filter(pk=record.pk).update(locked_at=timezone.now() - quiet)

    def test_recovering_the_claim_completes_its_row_as_worker_lost(self):
        self.died_while_reading()

        Buildable.reset_stale_locks()

        log = BuildableLog.objects.get()
        self.assertEqual(log.outcome, BuildableLog.Outcome.FAILURE)
        self.assertEqual(log.error, "worker lost")
        self.assertTrue(log.worker_lost)
        self.assertIsNotNone(log.finished_at)

    def test_the_row_keeps_the_phases_and_fails_the_one_it_stopped_in(self):
        self.died_while_reading()

        Buildable.reset_stale_locks()

        phases = self.by_name(BuildableLog.objects.get().phases)
        self.assertEqual(phases["plan"]["status"], "done")
        self.assertEqual(phases["plan"]["duration"], 3.0)
        self.assertEqual(phases["read"]["status"], "failed")
        self.assertEqual(phases["read"]["total"], 10)
        self.assertEqual(phases["write"]["status"], "pending")

    def test_the_row_is_completed_once(self):
        record = self.died_while_reading()
        Buildable.reset_stale_locks()
        first = BuildableLog.objects.get().finished_at

        Buildable.claim_for_build(record.pk, "signal-1")
        record.refresh_build_lock("celery-9")
        self.go_quiet(record)
        Buildable.reset_stale_locks()

        self.assertEqual(BuildableLog.objects.get().finished_at, first)

    def test_a_worker_that_was_not_dead_after_all_cannot_overwrite_it(self):
        self.died_while_reading()
        attempt = BuildableLog.objects.get()
        Buildable.reset_stale_locks()

        attempt.complete(BuildableLog.Outcome.SUCCESS)

        self.assertTrue(BuildableLog.objects.get().worker_lost)

    def test_an_operator_force_rebuild_completes_it(self):
        record = self.died_while_reading()

        self.assertTrue(Buildable.claim_for_build(record.pk, "operator-1", force=True))

        self.assertTrue(BuildableLog.objects.get().worker_lost)

    def test_an_operator_requeue_completes_it(self):
        record = self.died_while_reading()

        self.assertTrue(record.queue_rebuild())

        self.assertTrue(BuildableLog.objects.get().worker_lost)

    def test_a_live_build_keeps_its_running_row(self):
        record = self.died_while_reading()
        Buildable.objects.filter(pk=record.pk).update(locked_at=timezone.now())

        Buildable.reset_stale_locks()
        self.assertFalse(record.queue_rebuild())
        self.assertFalse(Buildable.claim_for_build(record.pk, "operator-1", force=True))

        self.assertTrue(BuildableLog.objects.get().is_running)

    def test_only_the_abandoned_claims_row_is_completed(self):
        self.died_while_reading("celery-9")
        alive = self.make(Buildable.Status.BUILDING, locked_at=timezone.now(), locked_by="celery-7")
        BuildableLog.open(alive, BuildableLog.Kind.BUILD)

        Buildable.reset_stale_locks()

        rows = {row.target_id: row for row in BuildableLog.objects.all()}
        self.assertTrue(rows[alive.pk].is_running)
        self.assertEqual(sum(row.worker_lost for row in rows.values()), 1)

    def test_a_queued_claim_keeps_lock_timeout_and_has_no_row_to_complete(self):
        """#836: a task waiting in a busy queue sends no heartbeat and is not dead."""
        record = self.make(Buildable.Status.BUILDING, locked_at=timezone.now(), locked_by="signal-1a2b3c4d")
        self.go_quiet(record)

        self.assertEqual(Buildable.reset_stale_locks(), 0)
        self.assertEqual(self.reread(record).locked_by, "signal-1a2b3c4d")
        self.assertFalse(BuildableLog.objects.exists())


class FactsTests(ProgressTestCase):
    def test_the_facts_name_the_attempt_they_belong_to(self):
        with build_attempt(BuildableLog, self.make()) as facts:
            attempt_pk = facts.attempt_pk

        self.assertEqual(attempt_pk, BuildableLog.objects.get().pk)

    def test_facts_made_outside_any_attempt_track_phases_without_writing(self):
        facts = BuildFacts()
        facts.expect("plan", "read")
        facts.phase("plan")
        facts.phase("read", total=2)
        facts.advance(label="2t")

        self.assertIsNone(facts.attempt_pk)
        self.assertEqual([phase["status"] for phase in facts.phases], ["done", "running"])
        self.assertEqual(facts.phases[1]["position"], 1)
        self.assertFalse(BuildableLog.objects.exists())

    def test_facts_are_still_the_dict_a_builder_fills_in(self):
        facts = BuildFacts()
        facts["version"] = 7

        self.assertEqual(dict(facts), {"version": 7})


class ProgressOutsideTheBuildsTransactionTests(TransactionTestCase):
    """A build running inside its own transaction is watched from another
    connection: real transactions, and a thread for the watcher."""

    def _fixture_teardown(self):
        # No flush: it would take the migrations' data with it, and a --keepdb
        # run could not migrate again. The tables below go with the class.
        pass

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        with connection.schema_editor() as editor:
            editor.create_model(Buildable)
            editor.create_model(BuildableLog)

    @classmethod
    def tearDownClass(cls):
        with connection.schema_editor() as editor:
            editor.delete_model(BuildableLog)
            editor.delete_model(Buildable)
        super().tearDownClass()

    def watch(self, pk):
        """The row's phases as another connection reads them."""
        seen = []

        def read():
            try:
                seen.append(BuildableLog.objects.get(pk=pk).phases)
            finally:
                connection.close()

        thread = threading.Thread(target=read)
        thread.start()
        thread.join(10)
        return seen[0]

    def test_progress_saved_inside_the_builds_transaction_is_read_before_it_commits(self):
        record = Buildable.objects.create()

        with build_attempt(BuildableLog, record) as facts:
            with transaction.atomic():
                facts.phase("read", total=5)
                Buildable.objects.filter(pk=record.pk).update(label="uncommitted")
                watched = self.watch(facts.attempt_pk)

        self.assertEqual([phase["name"] for phase in watched], ["read"])
        self.assertEqual(watched[0]["status"], "running")

    def test_a_save_inside_the_builds_transaction_does_not_wait_on_the_lock_the_build_holds(self):
        """The build has written its record in its own transaction; the save's
        heartbeat must not wait for that write to commit, or the build waits on
        its own save forever. The build holding the row is alive anyway."""
        record = Buildable.objects.create(status=Buildable.Status.BUILDING, locked_by="celery-9")
        record.refresh_build_lock("celery-9")
        saved = threading.Event()

        def build():
            try:
                with build_attempt(BuildableLog, record) as facts:
                    with transaction.atomic():
                        Buildable.objects.filter(pk=record.pk).update(label="uncommitted")
                        facts.phase("markers")
                        saved.set()
            finally:
                connection.close()

        thread = threading.Thread(target=build, daemon=True)
        thread.start()
        self.assertTrue(saved.wait(10), "the progress save waited on the build's own row lock")
        thread.join(10)
