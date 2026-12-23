import json

import redis
from django.conf import settings
from django.test import TestCase

from georiva.ingestion.testing import use_own_channel


class IngestionEventsTestCase(TestCase):
    def setUp(self):
        self.r = redis.from_url(settings.REDIS_URL)
        self.pubsub = self.r.pubsub()
        self.pubsub.subscribe(use_own_channel(self))
        for _ in range(20):
            msg = self.pubsub.get_message(timeout=0.1)
            if msg and msg.get("type") == "subscribe":
                break

    def tearDown(self):
        self.pubsub.unsubscribe()
        self.pubsub.close()

    def _drain(self):
        while self.pubsub.get_message(ignore_subscribe_messages=True):
            pass

    def _events(self):
        """Every event published so far."""
        events = []
        while event := self._next_event(timeout=0.3):
            events.append(event)
        return events

    def _next_event(self, timeout=2.0):
        msg = self.pubsub.get_message(ignore_subscribe_messages=True, timeout=timeout)
        if msg is None:
            return None
        return json.loads(msg["data"])


# =============================================================================
# Cycle 1: publish_update() delivers to the channel
# =============================================================================


class PublishEventTests(IngestionEventsTestCase):
    def test_published_event_is_received_on_channel(self):
        from georiva.ingestion.live_updates import publish_update

        publish_update({"type": "test.ping", "value": 42})

        event = self._next_event()
        self.assertIsNotNone(event)
        self.assertEqual(event["type"], "test.ping")
        self.assertEqual(event["value"], 42)


# =============================================================================
# Cycle 2: FileIngestion creation publishes file_ingestion.created
# =============================================================================


class FileIngestionCreatedEventTests(IngestionEventsTestCase):
    def test_creation_publishes_created_event(self):
        from georiva.ingestion.models import FileIngestion

        fi, _ = FileIngestion.register(bucket="incoming", file_path="cat/file.grib2")

        event = self._next_event()
        self.assertIsNotNone(event)
        self.assertEqual(event["type"], "file_ingestion.created")
        self.assertEqual(event["id"], fi.pk)
        self.assertIn("status", event)
        self.assertIn("bucket", event)
        self.assertIn("file_path", event)

    def test_creation_event_is_not_status_changed(self):
        from georiva.ingestion.models import FileIngestion

        FileIngestion.register(bucket="incoming", file_path="cat/file2.grib2")

        event = self._next_event()
        self.assertIsNotNone(event)
        self.assertNotEqual(event["type"], "file_ingestion.status_changed")


# =============================================================================
# Cycle 3: FileIngestion status changes publish file_ingestion.status_changed
# =============================================================================


class FileIngestionStatusEventTests(IngestionEventsTestCase):
    def test_status_change_publishes_event(self):
        from georiva.ingestion.models import FileIngestion

        fi, _ = FileIngestion.register(bucket="incoming", file_path="cat/file3.grib2")
        self._drain()

        fi.status = "processing"
        fi.save(update_fields=["status"])

        event = self._next_event()
        self.assertIsNotNone(event)
        self.assertEqual(event["type"], "file_ingestion.status_changed")
        self.assertEqual(event["id"], fi.pk)
        self.assertEqual(event["status"], "processing")


# =============================================================================
# Cycle 4: FileIngestionJob state changes publish an event
# =============================================================================


class FileIngestionJobStateEventTests(IngestionEventsTestCase):
    def _make_job(self):
        from django.contrib.contenttypes.models import ContentType

        from georiva.ingestion.models import FileIngestionJob

        ct = ContentType.objects.get_for_model(FileIngestionJob, for_concrete_model=False)
        return FileIngestionJob.objects.create(
            user=None,
            content_type=ct,
            file_path="catalog/somefile.grib2",
            bucket="incoming",
        )

    def test_state_change_publishes_event(self):
        job = self._make_job()
        self._drain()

        job.mark_started()

        event = self._next_event()
        self.assertIsNotNone(event)
        self.assertEqual(event["type"], "job.state_changed")
        self.assertEqual(event["id"], job.pk)
        self.assertEqual(event["state"], "started")

    def test_creation_does_not_publish_update(self):
        self._make_job()

        event = self._next_event(timeout=0.5)
        self.assertIsNone(event)


# =============================================================================
# Cycle 5: PublishingProgress._publish() emits a job.progress_updated event
# =============================================================================


class PublishingProgressEventTests(IngestionEventsTestCase):
    def test_increment_publishes_progress_event(self):
        from georiva.ingestion.progress import PublishingProgress

        progress = PublishingProgress(total=100, job_id=42)
        progress.increment(by=10, state="file opened")

        event = self._next_event()
        self.assertIsNotNone(event)
        self.assertEqual(event["type"], "job.progress_updated")
        self.assertEqual(event["job_id"], 42)
        self.assertEqual(event["state"], "file opened")
        self.assertIn("percentage", event)

    def test_no_job_id_does_not_publish(self):
        from georiva.ingestion.progress import PublishingProgress

        progress = PublishingProgress(total=100)
        progress.increment(by=10, state="file opened")

        event = self._next_event(timeout=0.5)
        self.assertIsNone(event)

    def test_a_progress_event_reaches_the_organisation_whose_file_it_is(self):
        from georiva.ingestion.progress import PublishingProgress
        from georiva.ingestion.sse_views import _INGESTION_EVENT_TYPES, should_forward

        progress = PublishingProgress(total=100, job_id=42, file_path="kenya/cat/col/file.nc")
        progress.increment(by=10, state="file opened")

        event = self._next_event()
        self.assertTrue(should_forward(event, _INGESTION_EVENT_TYPES, "kenya"))
        self.assertFalse(should_forward(event, _INGESTION_EVENT_TYPES, "uganda"))


# =============================================================================
# Every transition of a file is published, though each is a bulk UPDATE (#1075)
# =============================================================================


class FileTransitionEventTests(IngestionEventsTestCase):
    PATH = "test-org/cat/col/file.nc"

    def setUp(self):
        super().setUp()
        from georiva.ingestion.models import FileIngestion

        self.fi, _ = FileIngestion.register(bucket="incoming", file_path=self.PATH)
        self._drain()

    def _published(self, transition, *args, **kwargs):
        with self.captureOnCommitCallbacks(execute=True):
            transition(*args, **kwargs)
        return [e for e in self._events() if e["type"] == "file_ingestion.status_changed"]

    def test_locking_a_file_publishes_processing_with_what_a_card_needs(self):
        [event] = self._published(self.fi.acquire, "incoming", self.PATH, "w")

        self.assertEqual((event["id"], event["org"], event["status"]), (self.fi.pk, "test-org", "processing"))
        self.assertEqual((event["bucket"], event["file_path"]), ("incoming", self.PATH))
        self.assertEqual(event["catalog"], "cat")
        self.assertIsNotNone(event["created_at"])

    def test_a_lock_not_taken_publishes_nothing(self):
        self.fi.acquire("incoming", self.PATH, "w")
        self.assertEqual(self._published(self.fi.acquire, "incoming", self.PATH, "other"), [])

    def test_completing_publishes_completed(self):
        [event] = self._published(self.fi.mark_completed, "incoming", self.PATH)
        self.assertEqual(event["status"], "completed")

    def test_failing_publishes_failed_with_its_error(self):
        [event] = self._published(self.fi.mark_failed, "incoming", self.PATH, "grid not regular")
        self.assertEqual((event["status"], event["error"]), ("failed", "grid not regular"))

    def test_a_cancelled_file_is_told_from_one_that_failed(self):
        self.fi.acquire("incoming", self.PATH, "w")
        [event] = self._published(self.fi.mark_cancelled, "incoming", self.PATH, "w")
        self.assertEqual((event["status"], event["cancelled"]), ("failed", True))

        [event] = self._published(self.fi.reset_for_reingest, "incoming", self.PATH)
        self.assertFalse(event["cancelled"])

        [event] = self._published(self.fi.mark_failed, "incoming", self.PATH, "grid not regular")
        self.assertFalse(event["cancelled"])

    def test_a_crash_publishes_failed(self):
        self.fi.acquire("incoming", self.PATH, "w")
        [event] = self._published(self.fi.fail_if_held_by, "incoming", self.PATH, "w", "boom")
        self.assertEqual((event["status"], event["error"]), ("failed", "boom"))

    def test_a_reset_publishes_pending(self):
        self.fi.mark_failed("incoming", self.PATH, "x")
        [event] = self._published(self.fi.reset_for_reingest, "incoming", self.PATH)
        self.assertEqual((event["status"], event["error"]), ("pending", ""))

    def test_a_stale_lock_reset_publishes_pending(self):
        from django.utils import timezone

        self.fi.acquire("incoming", self.PATH, "w")
        type(self.fi).objects.update(locked_at=timezone.now() - self.fi.LOCK_TIMEOUT * 2)
        [event] = self._published(self.fi.reset_stale_locks)
        self.assertEqual(event["status"], "pending")

    def test_giving_up_publishes_failed(self):
        type(self.fi).objects.update(retry_count=self.fi.MAX_RETRIES)
        [event] = self._published(self.fi.fail_exhausted_pending)
        self.assertEqual(event["status"], "failed")


class JobEventDetailTests(IngestionEventsTestCase):
    """What the page needs to follow a job it did not load with, and to say why one ended (#1075)."""

    def setUp(self):
        super().setUp()
        from django.contrib.contenttypes.models import ContentType

        from georiva.ingestion.models import FileIngestion, FileIngestionJob

        self.fi, _ = FileIngestion.register(bucket="incoming", file_path="test-org/cat/col/file.nc")
        self.job = FileIngestionJob.objects.create(
            content_type=ContentType.objects.get_for_model(FileIngestionJob, for_concrete_model=False),
            file_path=self.fi.file_path,
            bucket="incoming",
        )
        self._drain()

    def _job_events(self):
        return [e for e in self._events() if e["type"] == "job.state_changed"]

    def test_a_failed_job_carries_its_error(self):
        self.job.mark_failed("could not read the file")

        [event] = self._job_events()
        self.assertEqual((event["state"], event["error"]), ("failed", "could not read the file"))

    def test_a_cancelled_job_is_said_to_be_cancelled(self):
        self.job.mark_cancelled()

        [event] = self._job_events()
        self.assertEqual((event["state"], event["error"]), ("cancelled", ""))

    def test_a_job_that_takes_the_file_names_it(self):
        """A second job for the same file, skipped because it is locked, never does."""
        self.job.mark_started()
        self.job.file_ingestion = self.fi
        self.job.save(update_fields=["file_ingestion"])

        started, took = self._job_events()
        self.assertIsNone(started["file_ingestion_id"])
        self.assertEqual((took["state"], took["file_ingestion_id"]), ("started", self.fi.pk))
