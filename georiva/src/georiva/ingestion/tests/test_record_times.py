"""When a file's record last changed is what its readers go by, not when it was created (#1074, bug 32).

A key reused for every run keeps the row of its first delivery, weeks old here.
"""

from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import patch

from asgiref.sync import async_to_sync
from django.utils import timezone

from georiva.ingestion.ingestion_tracking import feed_file_ingestions
from georiva.ingestion.models import FileIngestion
from georiva.ingestion.snapshot import build_ingestion_snapshot
from georiva.ingestion.tasks import sweep_unprocessed
from georiva.ingestion.tests.test_partial_ingestion import PipelineFixture
from georiva.ingestion.unprocessed import find_unprocessed, ingest_unprocessed

WEEKS = timedelta(weeks=6)
MAX = FileIngestion.MAX_RETRIES


class RecordTimesFixture(PipelineFixture):
    def setUp(self):
        super().setUp()
        self.weeks_ago = timezone.now() - WEEKS
        self.age()

    def age(self, by=WEEKS):
        moment = timezone.now() - by
        FileIngestion.objects.update(created_at=self.weeks_ago, updated_at=moment)
        return moment

    def seconds_since_updated(self):
        return (timezone.now() - self.row().updated_at).total_seconds()

    def dispatched_by_a_sweep(self):
        """How many files one pass dispatches, none of which a worker takes up yet."""
        with patch("georiva.ingestion.tasks.process_incoming_file") as task:
            sweep_unprocessed()
        return task.delay.call_count


class EveryTransitionMovesItTests(RecordTimesFixture):
    def assert_moves(self, transition):
        self.age()
        self.assertTrue(transition())
        self.assertLess(self.seconds_since_updated(), 60, f"{transition} left the old time")

    def test_each_transition(self):
        at = (self.BUCKET, self.key)
        self.assert_moves(lambda: FileIngestion.acquire(*at, "w"))
        self.assert_moves(lambda: FileIngestion.mark_partial(*at, "lost", items_created=1, assets_created=1))
        self.assert_moves(lambda: FileIngestion.acquire(*at, "w"))
        self.assert_moves(lambda: FileIngestion.fail_if_held_by(*at, "w", "crashed"))
        self.assert_moves(lambda: FileIngestion.reset_for_reingest(*at))
        self.assert_moves(lambda: FileIngestion.mark_refused(*at, "not ours"))
        FileIngestion.reset_for_reingest(*at)
        self.assert_moves(lambda: FileIngestion.mark_cancelled(*at, "w", waiting=True))
        self.assert_moves(lambda: FileIngestion.mark_completed(*at, items_created=1))

    def test_giving_up_on_a_file(self):
        FileIngestion.objects.update(status="processing", retry_count=MAX, locked_at=self.weeks_ago)
        self.assert_moves(FileIngestion.reset_stale_locks)

    def test_a_heartbeat_is_not_a_change(self):
        FileIngestion.acquire(self.BUCKET, self.key, "w")
        moment = self.age(timedelta(hours=1))

        self.assertTrue(FileIngestion.beat(self.BUCKET, self.key, "w"))

        self.assertEqual(self.row().updated_at, moment)


class AFileWaitingInALongQueueTests(RecordTimesFixture):
    def test_a_file_sent_again_a_minute_ago_is_left_to_its_task(self):
        FileIngestion.objects.update(status="completed", completed_at=self.weeks_ago)
        FileIngestion.reset_for_reingest(self.BUCKET, self.key)

        self.assertEqual(self.dispatched_by_a_sweep(), 0)

    def test_a_file_dispatched_again_is_not_dispatched_by_every_sweep_after(self):
        self.assertEqual(self.dispatched_by_a_sweep(), 1)
        self.assertEqual(self.dispatched_by_a_sweep(), 0)

        self.age(FileIngestion.PENDING_TIMEOUT + timedelta(minutes=1))
        self.assertEqual(self.dispatched_by_a_sweep(), 1)

    def test_one_dispatched_from_the_admin_is_not_dispatched_by_the_sweep_too(self):
        with patch("georiva.ingestion.tasks.process_incoming_file"):
            self.assertEqual(ingest_unprocessed(find_unprocessed()), 1)

        self.assertEqual(self.dispatched_by_a_sweep(), 0)

    def test_a_file_whose_worker_died_is_dispatched_by_the_sweep_that_finds_it(self):
        """Its task died with the worker, so there is nothing to wait for."""
        FileIngestion.acquire(self.BUCKET, self.key, "w")
        moment = self.age(FileIngestion.LOCK_TIMEOUT + timedelta(minutes=1))
        FileIngestion.objects.update(locked_at=moment, updated_at=moment)

        self.assertEqual(self.dispatched_by_a_sweep(), 1)
        self.assertEqual(self.dispatched_by_a_sweep(), 0)


class AFileThatFailedForGoodTodayTests(RecordTimesFixture):
    def test_its_record_is_kept_for_a_month_from_the_failure(self):
        FileIngestion.mark_failed(self.BUCKET, self.key, "broken", retry_count=MAX)
        self.origin.delete(self.key)  # a stored file keeps its record whatever its age

        FileIngestion.prune_old_records()
        self.assertTrue(FileIngestion.objects.exists())

        self.age(timedelta(days=31))
        FileIngestion.prune_old_records()
        self.assertFalse(FileIngestion.objects.exists())


class NewestActivityFirstTests(RecordTimesFixture):
    def setUp(self):
        super().setUp()
        self.newer_key = self.key.replace("20260101", "20260102")
        self.store(self.newer_key)
        FileIngestion.mark_completed(self.BUCKET, self.newer_key, items_created=1)
        FileIngestion.mark_completed(self.BUCKET, self.key, items_created=1)

    def test_the_feeds_ingestion_list(self):
        listed = feed_file_ingestions(SimpleNamespace(catalog=self.catalog))

        self.assertEqual([row.file_path for row in listed], [self.key, self.newer_key])

    def test_the_activity_page(self):
        [shown] = async_to_sync(build_ingestion_snapshot)("test-org", terminal_limit=1)

        self.assertEqual(shown["file_path"], self.key)
        self.assertEqual(shown["updated_at"], self.row().updated_at.isoformat())
