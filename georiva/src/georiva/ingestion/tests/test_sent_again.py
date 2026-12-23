"""A file sent or fetched again is ingested once, and correctly (#1074, bugs 28, 29, 31).

Every file is a real GeoTIFF holding one value of its own, taken through the consumer or the
real Loader, the whole pipeline and the suite's storage. What is served is read back from the
COG, so a correction that was lost, or an old copy ingested over a newer one, shows.
"""

from datetime import timedelta
from unittest.mock import MagicMock, patch

from django.contrib.auth.models import User
from django.utils import timezone

from georiva.core.models import Item
from georiva.core.storage import BucketType, storage
from georiva.ingestion.models import Delivery, FileIngestion, RunIngestion, RunIngestionClosed
from georiva.ingestion.service import IngestionService
from georiva.ingestion.tasks import process_incoming_file, prune_ingestion_logs, sweep_unprocessed
from georiva.ingestion.tests.test_filename_times import GeoTIFFCatalogFixture, PushFixture, at, geotiff
from georiva.ingestion.unprocessed import find_unprocessed, ingest_unprocessed
from georiva.sources.fetch.base import FetchResult, FileRequest
from georiva.sources.loader import Loader
from georiva.sources.models import DataFeed

MAX = FileIngestion.MAX_RETRIES
RUN = at(2026, 1, 1)


class SentAgainFixture:
    def write(self, bucket, key, content):
        """One write of ``key``, over whatever is there, as S3 does it."""
        bucket.delete(key)
        bucket.save(key, content)

    def sweep(self):
        """One pass of the Sweep; how many ingestions it queued. They are then run."""
        before = len(self.dispatched)
        sweep_unprocessed()
        queued = len(self.dispatched) - before
        self.work()
        return queued

    def value(self):
        """The one value served, whichever single Item holds it."""
        (value,) = self.stored().values()
        return value

    def assertServed(self, value):
        self.assertEqual((self.row().status, self.row().error), ("completed", ""))
        self.assertEqual(self.value(), value)


class AFileSentOverAFailedOneTests(SentAgainFixture, PushFixture):
    """Bug 28."""

    key = "test-org/rain/surface/2025011506.tif"

    def setUp(self):
        super().setUp()
        self.make_feed("YYYYMMDDHH")

    def arrives(self, content, sequencer, *, notified=True):
        self.write(storage.incoming, self.key, content)
        if notified:
            self.notify(self.key, sequencer=sequencer)
            self.work()

    def fail_for_good(self, content=b"a truncated file"):
        self.arrives(content, "1")
        for _ in range(MAX):
            self.sweep()
        self.assertEqual((self.row().status, self.row().retry_count), ("failed", MAX))
        self.assertEqual(self.sweep(), 0)

    def test_a_corrected_file_is_ingested(self):
        self.fail_for_good()

        self.arrives(geotiff(7), "2")

        self.assertServed(7)
        self.assertFalse(storage.incoming.exists(self.key))

    def test_the_sweep_finds_it_when_its_notification_was_lost(self):
        self.fail_for_good()
        self.arrives(geotiff(7), "2", notified=False)

        self.assertEqual(self.sweep(), 1)

        self.assertServed(7)
        self.assertEqual(Delivery.objects.filter(found_by_sweep=True).count(), 1)
        self.assertEqual(self.sweep(), 0)

    def test_its_notification_after_the_sweep_ingested_it_starts_nothing(self):
        self.fail_for_good()
        with patch.object(type(storage.incoming), "version_of", self.version_id):
            self.arrives(geotiff(7), "2", notified=False)
            self.sweep()
            self.assertServed(7)

            self.notify(self.key, sequencer="2", version_id="v2")

        self.assertEqual(self.dispatched, [])
        self.assertServed(7)

    @staticmethod
    def version_id(bucket, path):
        """The write's VersionId, as the versioned bucket names it: v2 is the corrected file."""
        if not bucket.exists(path):
            return None
        return "vid:v2" if bucket.size(path) > 100 else "vid:v1"

    def test_a_repeated_notification_of_the_failed_file_gives_it_no_more_attempts(self):
        self.fail_for_good()

        self.notify(self.key, sequencer="1")
        self.work()

        self.assertEqual((self.row().status, self.row().retry_count), ("failed", MAX))

    def test_a_corrected_file_sent_between_two_attempts_gets_all_of_its_own(self):
        self.arrives(b"a truncated file", "1")
        self.sweep()
        self.assertEqual(self.row().retry_count, 2)

        with patch.object(IngestionService, "_resolve_collections", side_effect=OSError("down")):
            self.arrives(geotiff(7), "2")
        self.assertEqual(self.row().retry_count, 1)

        self.sweep()
        self.assertServed(7)

    def test_a_file_only_partly_ingested_with_no_attempts_left(self):
        FileIngestion.register(BucketType.INCOMING, self.key)
        self.write(storage.incoming, self.key, b"half a file")
        FileIngestion.mark_partial(
            BucketType.INCOMING,
            self.key,
            "Partly ingested",
            items_created=1,
            assets_created=1,
            retry_count=MAX,
            read_version=storage.incoming.version_of(self.key),
        )
        self.assertTrue(self.row().is_partial)

        self.arrives(geotiff(7), "2")

        self.assertServed(7)

    def test_a_file_failed_for_having_no_source(self):
        for notified in (True, False):
            with self.subTest(notified=notified):
                FileIngestion.objects.all().delete()
                Item.objects.all().delete()
                FileIngestion.register(BucketType.INCOMING, self.key)
                FileIngestion.objects.update(updated_at=timezone.now() - timedelta(hours=1))
                self.assertEqual(self.sweep(), 0)
                self.assertEqual((self.row().status, self.row().retry_count), ("failed", MAX))

                self.arrives(geotiff(7), f"n{notified}", notified=notified)
                if not notified:
                    self.assertEqual(self.sweep(), 1)

                self.assertServed(7)

    def test_a_file_an_operator_cancelled_is_not_revived_but_a_new_write_is_ingested(self):
        self.write(storage.incoming, self.key, geotiff(3))
        self.notify(self.key, sequencer="1")
        self.dispatched.clear()
        FileIngestion.mark_cancelled(BucketType.INCOMING, self.key, "nobody", waiting=True)
        self.assertEqual(self.sweep(), 0)

        self.arrives(geotiff(7), "2")

        self.assertServed(7)


class FetchedAgainFixture(SentAgainFixture, GeoTIFFCatalogFixture):
    """A pull feed that plans the same files every time, as a source offering its latest run does."""

    def setUp(self):
        super().setUp()
        type(self.collection).objects.filter(pk=self.collection.pk).update(is_forecast=True)
        self.collection.refresh_from_db()
        self.feed = DataFeed.objects.create(name="Rain", catalog=self.catalog)

    def key(self, step=6):
        return f"test-org/rain/surface/GR--20260101T0000--rain_20260101{step:02d}.tif"

    def fetch(self, files, *, notify=True, each=None):
        """One fetch by the real Loader of {step: value}; each file's notification follows its write.

        ``each(step)`` runs as the file of ``step`` is downloaded."""
        requests = [
            FileRequest(identifier=str(step), filename=f"rain_20260101{step:02d}.tif", reference_time=RUN)
            for step in files
        ]

        def download(request, path):
            step = int(request.identifier)
            if each:
                each(step)
            path.write_bytes(geotiff(files[step]))
            return FetchResult(request=request, success=True, status="complete", bytes_transferred=1)

        source = MagicMock(request_interval=0)
        source.name = "rain"
        source.generate_requests_for_collection.return_value = requests
        source.fetch_strategy.return_value.fetch.side_effect = download
        source.post_process_fetched_file.side_effect = lambda request, path: (path, None)
        loader = Loader(data_source=source, collection=self.collection, data_feed=self.feed)
        with (
            patch.object(loader, "_validate_file", return_value=True),
            self.captureOnCommitCallbacks(execute=True),
        ):
            result = loader.run()
        self.assertEqual((result.files_failed, result.files_fetched), (0, len(files)))
        if notify:
            self.notifications(files)

    def notifications(self, steps):
        for step in steps:
            self.notify(self.key(step), bucket=BucketType.SOURCES)

    def held(self):
        return [key for key in storage.sources.list_keys("test-org") if not key.endswith(".keep")]

    def ingested(self, files):
        """Fetch and ingest ``files`` for the first time."""
        self.fetch(files)
        self.work()
        self.assertEqual(self.stored(), {(RUN, at(2026, 1, 1, step)): value for step, value in files.items()})
        self.assertEqual(self.held(), [])

    def month_later(self):
        long_ago = timezone.now() - timedelta(days=40)
        FileIngestion.objects.update(completed_at=long_ago, updated_at=long_ago)


class AFileFetchedAgainTests(FetchedAgainFixture):
    """Bug 29: ingested again only if it changed; otherwise its copy is deleted."""

    def test_an_unchanged_file_is_not_ingested_and_its_copy_is_deleted(self):
        self.ingested({6: 1})
        completed_at = self.row().completed_at

        self.fetch({6: 1})

        self.assertEqual((self.dispatched, self.held()), ([], []))
        self.assertEqual(self.row().completed_at, completed_at)
        self.assertServed(1)

    def test_a_changed_file_is_ingested(self):
        self.ingested({6: 1})

        self.fetch({6: 2})
        self.assertEqual(len(self.dispatched), 1)
        self.work()

        self.assertServed(2)
        self.assertEqual(self.held(), [])
        self.assertEqual(Item.objects.count(), 1)

    def test_the_fetch_after_a_correction_is_compared_with_the_correction(self):
        self.ingested({6: 1})
        self.fetch({6: 2})
        self.work()

        self.fetch({6: 2})
        self.assertEqual((self.dispatched, self.held()), ([], []))
        self.fetch({6: 1})
        self.work()

        self.assertServed(1)

    def test_a_write_the_loader_did_not_settle_is_settled_by_whoever_notices_it(self):
        """The Loader stopped right after the write. The Sweep, the feed's own check for
        unprocessed files and the notification each settle it alone."""

        def swept():
            return self.sweep()

        def checked():
            return ingest_unprocessed(find_unprocessed("test-org/rain/"))

        def notified():
            self.notifications([6])
            return len(self.dispatched)

        self.ingested({6: 1})
        for value, noticed in enumerate((swept, checked, notified), start=2):
            with self.subTest(noticed.__name__):
                self.write(storage.sources, self.key(), geotiff(value - 1))
                self.assertEqual((noticed(), self.held()), (0, []))
                self.assertServed(value - 1)

                self.write(storage.sources, self.key(), geotiff(value))
                self.assertEqual(noticed(), 1)
                self.work()
                self.assertServed(value)
                self.assertEqual(self.held(), [])
                self.assertEqual(self.sweep(), 0)

    def test_a_notification_after_the_file_was_ingested_starts_nothing(self):
        for ingest in (self.work, self.sweep):
            with self.subTest(ingest.__name__):
                self.write(storage.sources, self.key(), geotiff(1))
                self.sweep() if ingest == self.sweep else (self.notifications([6]), self.work())

                self.notifications([6])

                self.assertEqual(self.dispatched, [])
                self.assertServed(1)
                FileIngestion.objects.all().delete()

    def test_a_file_fetched_while_its_last_copy_is_being_ingested(self):
        """Its notification finds the key taken; the ingestion under way looks again when it ends."""
        for value, queued in ((1, 0), (2, 1)):
            with self.subTest(value=value):
                FileIngestion.objects.all().delete()
                self.fetch({6: 1})
                self.ingest_while(lambda value=value: self.write(storage.sources, self.key(), geotiff(value)))
                self.assertEqual(len(self.dispatched), queued)
                self.work()

                self.assertServed(value)
                self.assertEqual(self.held(), [])

    def ingest_while(self, happens):
        """Run the one queued ingestion; ``happens`` after it read its file, before it ends."""
        real = IngestionService._announce_published

        def announce(service, *args):
            happens()
            self.notifications([6])
            real(service, *args)

        (kwargs,) = self.dispatched
        self.dispatched.clear()
        with patch.object(IngestionService, "_announce_published", announce):
            process_incoming_file.run(**kwargs)

    def test_a_file_whose_data_is_gone_is_ingested_though_unchanged(self):
        type(self.collection).objects.update(retain_past_forecasts=True)
        self.ingested({6: 1})
        Item.objects.all().delete()

        self.fetch({6: 1})
        self.work()

        self.assertServed(1)

    def test_a_reingest_asked_for_while_it_is_compared_keeps_its_file(self):
        self.ingested({6: 1})

        def compare(log, *args):
            FileIngestion.reset_for_reingest(log.bucket, log.file_path)
            return True

        with patch("georiva.ingestion.rewrites._holds_what_was_ingested", side_effect=compare):
            self.fetch({6: 1})

        self.assertEqual(len(self.held()), 1)
        self.work()
        self.assertServed(1)

    def test_a_file_whose_data_retention_removed_is_not(self):
        type(self.collection).objects.update(retain_past_forecasts=False)
        self.ingested({6: 1})
        Item.objects.all().delete()

        self.fetch({6: 1})

        self.assertEqual((self.dispatched, self.held()), ([], []))
        self.assertFalse(Item.objects.exists())

    def test_an_unchanged_file_ingested_before_its_content_was_recorded_is_ingested_once_more(self):
        """Nothing here says what was read then (on S3 its ETag does: see the bucket's own tests),
        so it is not taken for unchanged; from then on it is known."""
        self.ingested({6: 1})
        FileIngestion.objects.update(read_digest="")

        self.fetch({6: 1})
        self.assertEqual(len(self.dispatched), 1)
        self.work()
        self.fetch({6: 1})

        self.assertEqual((self.dispatched, self.held()), ([], []))
        self.assertServed(1)

    def test_one_ingested_before_even_the_write_it_read_was_recorded(self):
        self.ingested({6: 1})
        FileIngestion.objects.update(read_digest="", read_version="")
        self.write(storage.sources, self.key(), geotiff(5))
        # Perhaps what an ingestion of then kept because it lost some of it: not the Sweep's to judge.
        self.assertEqual(self.sweep(), 0)
        self.assertTrue(self.held())
        storage.sources.delete(self.key())

        self.fetch({6: 2})
        self.work()

        self.assertServed(2)

    def test_the_copy_an_archive_is_still_waiting_for_is_kept_until_archived(self):
        type(self.catalog).objects.update(archive_source_files=True)
        self.addCleanup(self.remove_all, storage.archive)
        with patch.object(type(storage), "archive_raw", side_effect=OSError("archive full")):
            self.fetch({6: 1})
            self.work()
        self.assertTrue(self.row().source_unsettled)
        self.write(storage.sources, self.key(), geotiff(1))
        self.notifications([6])
        self.assertEqual((self.dispatched, len(self.held())), ([], 1))

        FileIngestion.objects.update(completed_at=timezone.now() - timedelta(hours=1))
        self.sweep()

        self.assertEqual(self.held(), [])
        self.assertEqual(storage.archive.read_bytes(self.row().archive_path), geotiff(1))


class AFetchedFileThatFailedTests(FetchedAgainFixture):
    """Bug 28 in ``sources``: a file not wholly ingested is taken up whenever it is written again."""

    def test_a_good_copy_of_one_out_of_attempts_is_ingested(self):
        for noticed_by in ("notification", "sweep"):
            with self.subTest(noticed_by):
                FileIngestion.objects.all().delete()
                self.write(storage.sources, self.key(), b"a truncated file")
                for _ in range(MAX + 1):
                    self.sweep()
                self.assertEqual((self.row().status, self.row().retry_count), ("failed", MAX))

                self.write(storage.sources, self.key(), geotiff(7))
                if noticed_by == "notification":
                    self.notifications([6])
                    self.work()
                else:
                    self.assertEqual(self.sweep(), 1)

                self.assertServed(7)

    def test_one_failed_for_having_no_source_is_ingested_once_fetched(self):
        for noticed_by in ("loader", "sweep"):
            with self.subTest(noticed_by):
                FileIngestion.objects.all().delete()
                Item.objects.all().delete()
                FileIngestion.register(BucketType.SOURCES, self.key())
                FileIngestion.objects.update(updated_at=timezone.now() - timedelta(hours=1))
                self.assertEqual(self.sweep(), 0)
                self.assertEqual(self.row().status, "failed")

                if noticed_by == "loader":
                    self.fetch({6: 7})
                    self.work()
                else:
                    self.write(storage.sources, self.key(), geotiff(7))
                    self.assertEqual(self.sweep(), 1)

                self.assertServed(7)


class PrunedRecordsTests(FetchedAgainFixture):
    """Without its record a stored file is new, so a record outlives its file and a feed still fetching it."""

    def test_a_copy_left_in_the_bucket_is_not_ingested_a_month_later(self):
        self.ingested({6: 1})
        self.write(storage.sources, self.key(), geotiff(1))
        self.month_later()

        prune_ingestion_logs()

        self.assertEqual((self.sweep(), self.held()), (0, []))

    def test_a_failed_file_still_stored_gets_no_more_attempts_a_month_later(self):
        self.write(storage.sources, self.key(), b"a truncated file")
        for _ in range(MAX + 1):
            self.sweep()
        self.month_later()

        prune_ingestion_logs()

        self.assertEqual(self.sweep(), 0)
        self.assertEqual(self.row().retry_count, MAX)

    def test_a_file_fetched_at_every_tick_is_still_known_a_month_later(self):
        self.ingested({6: 1})
        self.month_later()
        self.fetch({6: 1})

        prune_ingestion_logs()
        self.fetch({6: 1})

        self.assertEqual((self.dispatched, self.held()), ([], []))

    def test_a_record_nothing_needs_is_pruned(self):
        self.ingested({6: 1})
        self.month_later()

        prune_ingestion_logs()

        self.assertFalse(FileIngestion.objects.exists())


class ARunFetchedAgainTests(FetchedAgainFixture):
    """A run published again under the same names reopens and closes once (ADR 0026)."""

    def setUp(self):
        super().setUp()
        self.ingested({0: 10, 6: 16, 12: 22})
        self.assertRun(revision=0, closings=1)

    def assertRun(self, *, revision, closings):
        run = RunIngestion.objects.get()
        self.assertEqual((run.status, run.closed_by, run.revision), ("closed", "declared_set", revision))
        self.assertEqual(run.file_count, 3)
        self.assertEqual(RunIngestionClosed.objects.count(), closings)

    def ingest_at_the_last(self, *steps):
        """While the last file is downloaded, ``steps`` are notified and ingested."""

        def each(step):
            if step == 12:
                self.notifications(steps)
                self.work()

        return each

    def test_an_unchanged_run_stays_closed(self):
        self.fetch({0: 10, 6: 16, 12: 22})
        self.work()

        self.assertRun(revision=0, closings=1)

    def assertClosesOnceMore(self, values):
        self.fetch(values, each=self.ingest_at_the_last(0, 6))
        self.work()

        self.assertRun(revision=1, closings=2)
        self.assertEqual(sorted(self.stored().values()), sorted(values.values()))

    def test_a_changed_run_with_an_unchanged_file_in_it_closes_once(self):
        self.assertClosesOnceMore({0: 11, 6: 16, 12: 23})

    def test_a_changed_run_whose_last_file_is_unchanged_closes_once(self):
        self.assertClosesOnceMore({0: 11, 6: 17, 12: 22})

    def test_the_fetch_ends_before_its_last_notification_is_heard(self):
        self.fetch({0: 11, 6: 17, 12: 23}, notify=False, each=self.ingest_at_the_last(0, 6))
        self.assertEqual(RunIngestion.objects.get().status, "open")
        self.notifications([12])
        self.work()

        self.assertRun(revision=1, closings=2)


class AnUploadNeverFinishedTests(SentAgainFixture, PushFixture):
    """Bug 31: an operator prepared an upload and closed the tab; the sender then sends that name."""

    key = "test-org/rain/surface/2025011506.tif"

    def setUp(self):
        super().setUp()
        self.make_feed("YYYYMMDDHH")
        self.person = User.objects.create(username="amina")
        self.prepared = Delivery.receive(
            push_feed=self.feed, filename="x.tif", file_path=self.key, sent_by=self.person, awaits_completion=True
        )

    def assertTheSendersIsIngestedAtOnce(self):
        self.write(storage.incoming, self.key, geotiff(7))
        self.notify(self.key, sequencer="1")

        sent = Delivery.objects.get(push_sender__isnull=False)
        self.assertEqual((sent.status, sent.push_sender.label), ("accepted", "sender"))
        self.assertEqual(len(self.dispatched), 1)
        self.work()
        self.assertServed(7)

    def test_while_the_upload_is_waited_for(self):
        self.assertTheSendersIsIngestedAtOnce()

        self.prepared.refresh_from_db()
        self.assertEqual(self.prepared.status, "received")

    def test_once_it_is_no_longer_waited_for(self):
        Delivery.objects.update(received_at=timezone.now() - timedelta(hours=7))

        self.assertTheSendersIsIngestedAtOnce()

    def test_once_it_was_rejected(self):
        self.prepared.mark_rejected("Upload never arrived")

        self.assertTheSendersIsIngestedAtOnce()

    def test_the_persons_own_write_still_waits_for_their_browser(self):
        self.write(storage.incoming, self.key, geotiff(7))
        self.notify(self.key, principal="minioadmin", sequencer="1")

        self.assertEqual(self.dispatched, [])
        self.prepared.refresh_from_db()
        self.assertEqual((self.prepared.status, Delivery.objects.count()), ("accepted", 1))

    def test_the_sweep_leaves_their_browser_time_to_report_a_file_sent_over_a_failed_one(self):
        FileIngestion.register(BucketType.INCOMING, self.key)
        FileIngestion.mark_failed(BucketType.INCOMING, self.key, "broken", retry_count=MAX, read_version="earlier")
        self.write(storage.incoming, self.key, geotiff(7))
        self.notify(self.key, principal="minioadmin", sequencer="1")

        self.assertEqual(self.sweep(), 0)
        Delivery.objects.update(accepted_at=timezone.now() - timedelta(hours=1))
        self.assertEqual(self.sweep(), 1)

        self.assertServed(7)


class AFileSentWhileAnotherIsRefusedTests(SentAgainFixture, PushFixture):
    """Bug 30: a file is moved to quarantine; the corrected one landing meanwhile is not moved with it."""

    key = "test-org/rain/surface/2025011506.tif"

    def test_the_corrected_file_is_kept_and_ingested(self):
        self.make_feed("YYYYMMDDHH")
        self.write(storage.incoming, self.key, b"by nobody we know")
        real = type(storage.quarantine).save

        def save(bucket, path, content):
            if bucket is storage.quarantine:
                self.write(storage.incoming, self.key, geotiff(7))
            return real(bucket, path, content)

        with patch.object(type(storage.quarantine), "save", save):
            self.notify(self.key, principal="minioadmin", sequencer="1")
        self.assertEqual(storage.quarantine.read_bytes(self.key), b"by nobody we know")
        self.assertEqual(self.dispatched, [])

        self.notify(self.key, sequencer="2")
        self.work()

        self.assertServed(7)
