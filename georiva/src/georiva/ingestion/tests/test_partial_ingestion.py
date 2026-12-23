"""A file only partly ingested is failed, kept, retried and counted as such (#1074, bugs 22-26).

The files here are real NetCDF files taken through the whole pipeline into the suite's
storage, and what was written is read back from the COGs: ``t`` holds each step's own lead
hour and ``lat`` each cell's own latitude, so a step or a row in the wrong place shows.
"""

import tempfile
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

import numpy as np
import xarray as xr
from django.contrib.contenttypes.models import ContentType
from django.db import OperationalError
from django.test import TestCase
from django.urls import reverse
from django.utils import timezone

from georiva.core.models import Asset, Catalog, Collection, Item, Unit, Variable
from georiva.core.storage import BucketType, storage
from georiva.core.storage.manager import Bucket
from georiva.core.testing import sign_in_member
from georiva.ingestion import run_closers
from georiva.ingestion.asset_writer import AssetWriter
from georiva.ingestion.handlers.item_handler import ItemHandler
from georiva.ingestion.job_types import FileIngestionJobType
from georiva.ingestion.models import FileIngestion, FileIngestionFinished, FileIngestionJob, RunIngestion
from georiva.ingestion.result import IngestionResult
from georiva.ingestion.service import IngestionService
from georiva.ingestion.tasks import cleanup_archives, process_incoming_file, prune_ingestion_logs, sweep_unprocessed
from georiva.organisations.testing import dial_org, make_organisation

RUN = datetime(2026, 1, 1, tzinfo=UTC)
LATS = np.array([5.0, 3.0, 1.0, -1.0], dtype="float32")
LONS = np.array([30.0, 32.0, 34.0], dtype="float32")
LEADS = (1, 2, 3)
MAX = FileIngestion.MAX_RETRIES


def write_file(path):
    """A run of three steps: ``t`` is the lead hour everywhere, ``lat`` the cell's latitude."""
    shape = (len(LEADS), len(LATS), len(LONS))
    t = np.broadcast_to(np.array(LEADS, dtype="float32")[:, None, None], shape)
    lat = np.broadcast_to(LATS[None, :, None], shape)
    dims = ("time", "lat", "lon")
    times = [np.datetime64((RUN + timedelta(hours=lead)).replace(tzinfo=None), "ns") for lead in LEADS]
    xr.Dataset({"t": (dims, t), "lat_field": (dims, lat)}, coords={"time": times, "lat": LATS, "lon": LONS}).to_netcdf(
        path, engine="netcdf4"
    )


class PipelineFixture(TestCase):
    BUCKET = BucketType.INCOMING

    def setUp(self):
        self.catalog = Catalog.objects.create(
            organisation=make_organisation(), name="WRF", slug="wrf", file_format="netcdf"
        )
        self.collection = self.make_collection("surface", {"t": "t", "lat": "lat_field"})
        self.key = "test-org/wrf/surface/GR--20260101T0000--wrf.nc"
        self.origin = storage.bucket(self.BUCKET)
        self.store()
        for bucket in (self.origin, storage.archive):
            self.addCleanup(self.remove_all, bucket)

    def remove_all(self, bucket):
        for key in bucket.list_keys("test-org"):
            bucket.delete(key)

    def make_collection(self, slug, sources):
        unit, _ = Unit.objects.get_or_create(name="Kelvin", defaults={"symbol": "K"})
        collection = Collection.objects.create(catalog=self.catalog, name=slug, slug=slug, is_forecast=True)
        for variable, source in sources.items():
            Variable.objects.create(
                collection=collection,
                slug=variable,
                name=variable,
                source_unit=unit,
                unit=unit,
                sources=[("primary", {"source_name": source})],
            )
        return collection

    def store(self, key=None):
        key = key or self.key
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "wrf.nc"
            write_file(path)
            self.origin.save(key, path.read_bytes())
        FileIngestion.register(self.BUCKET, key, reference_time=RUN)

    def ingest(self, key=None):
        """One attempt, as the worker makes it; whether the job said it finished."""
        job = FileIngestionJob.objects.create(
            content_type=ContentType.objects.get_for_model(FileIngestionJob, for_concrete_model=False),
            file_path=key or self.key,
            bucket=self.BUCKET,
        )
        with patch("georiva.ingestion.live_updates.publish_update"):
            try:
                process_incoming_file.run(file_path=job.file_path, origin_bucket=self.BUCKET, job_id=job.pk)
            except Exception:
                return False
        return True

    def sweep(self):
        """One pass of the Sweep, running whatever it dispatches; how many attempts that made."""
        with patch("georiva.ingestion.tasks.process_incoming_file") as task:
            task.delay.side_effect = lambda **kwargs: self.ingest(kwargs["file_path"])
            sweep_unprocessed()
        return task.delay.call_count

    def row(self, key=None):
        return FileIngestion.objects.get(file_path=key or self.key)

    def kept(self):
        return self.origin.exists(self.key)

    def later(self, **fields):
        FileIngestion.objects.update(**fields)

    def cells(self):
        """{(variable, lead hour): the COG's cells}, with its bounds checked against the grid."""
        found = {}
        for asset in Asset.objects.select_related("variable", "item"):
            with storage.assets.open_raster(asset.href) as cog:
                self.assertEqual(tuple(cog.bounds), (29.0, -2.0, 35.0, 6.0))
                lead = int((asset.item.time - RUN).total_seconds() // 3600)
                found[(asset.variable.slug, lead)] = cog.read(1)
        return found

    def assert_whole(self, leads=LEADS):
        cells = self.cells()
        self.assertEqual(set(cells), {(v, lead) for v in ("t", "lat") for lead in leads})
        for lead in leads:
            np.testing.assert_array_equal(cells[("t", lead)], np.full((4, 3), lead))
            np.testing.assert_array_equal(cells[("lat", lead)], np.repeat(LATS[:, None], 3, axis=1))


def lose_step(lead, times=None):
    """The database is unreachable while the step ``lead`` gets its Item, in the first ``times`` attempts."""
    real = ItemHandler.get_or_create
    left = [times]

    def get_or_create(self, *, timestamp, **kwargs):
        if timestamp == RUN + timedelta(hours=lead) and left[0] != 0:
            if left[0] is not None:
                left[0] -= 1
            raise OperationalError("server closed the connection unexpectedly")
        return real(self, timestamp=timestamp, **kwargs)

    return patch.object(ItemHandler, "get_or_create", get_or_create)


def lose_variable(slug):
    """Storage refuses every COG of the variable ``slug``."""
    real = AssetWriter.write_cog

    def write_cog(self, data, path, *args, **kwargs):
        if f"/{slug}/" in path:
            raise OSError("no space left on the assets bucket")
        return real(self, data, path, *args, **kwargs)

    return patch.object(AssetWriter, "write_cog", write_cog)


class APartlyIngestedFileTests(PipelineFixture):
    def test_a_whole_file_is_completed_and_its_source_deleted(self):
        self.assertTrue(self.ingest())

        self.assertEqual((self.row().status, self.row().error), ("completed", ""))
        self.assertFalse(self.kept())
        self.assert_whole()

    def test_a_step_lost_to_an_exception_keeps_the_file_and_says_so(self):
        with lose_step(2):
            self.assertFalse(self.ingest())

        row = self.row()
        self.assertTrue(self.kept(), "the only copy of the lost step was deleted")
        self.assertEqual(row.status, "failed")
        self.assertIn("server closed the connection", row.error)
        self.assertIn("Partly ingested", row.error)
        self.assertEqual((row.items_created, row.assets_created), (2, 4))
        self.assert_whole(leads=(1, 3))

    def test_a_variable_that_failed_fails_the_file(self):
        with lose_variable("lat"):
            self.assertFalse(self.ingest())

        row = self.row()
        self.assertTrue(self.kept())
        self.assertEqual(row.status, "failed")
        self.assertIn("no space left on the assets bucket", row.error)
        self.assertEqual(set(self.cells()), {("t", lead) for lead in LEADS})

    def test_a_collection_the_file_does_not_hold_is_told_and_is_not_a_loss(self):
        self.key = "test-org/wrf/GR--20260101T0000--wrf.nc"  # for every collection of the catalog
        self.store()
        self.make_collection("waves", {"swh": "not_in_the_file"})

        self.assertTrue(self.ingest())

        self.assertFalse(self.kept())
        self.assertEqual((self.row().status, self.row().error), ("completed", ""))
        self.assertEqual(self.row().not_held, "waves/swh (not_in_the_file)")
        self.assert_whole()

    def test_the_sweep_completes_it_and_redoing_what_succeeded_changes_nothing(self):
        with lose_step(2, times=1):
            self.ingest()
            before = dict(Item.objects.values_list("time", "pk"))
            assets = set(Asset.objects.values_list("pk", flat=True))
            self.assertEqual(self.sweep(), 1)

        self.assertEqual((self.row().status, self.row().error), ("completed", ""))
        self.assertFalse(self.kept())
        self.assert_whole()
        after = dict(Item.objects.values_list("time", "pk"))
        self.assertEqual({time: after[time] for time in before}, before)
        self.assertLessEqual(assets, set(Asset.objects.values_list("pk", flat=True)))
        self.collection.refresh_from_db()
        self.assertEqual(self.collection.item_count, 3)

    def test_a_retry_that_fails_outright_keeps_what_an_earlier_attempt_wrote(self):
        with lose_step(2):
            self.ingest()
        with patch.object(IngestionService, "_resolve_collections", side_effect=OperationalError("down")):
            self.ingest()

        self.assertTrue(self.row().is_partial)
        self.assertEqual(self.row().items_created, 2)
        self.assert_whole(leads=(1, 3))

    def test_it_is_not_retried_for_ever(self):
        with lose_step(2):
            self.ingest()
            attempts = 1 + sum(self.sweep() for _ in range(MAX + 2))

        self.assertEqual(attempts, MAX)
        self.assertEqual(list(FileIngestion.get_permanently_failed()), [self.row()])
        self.assertTrue(self.kept())

    def test_an_operators_retry_gives_it_its_attempts_back(self):
        with lose_step(2):
            for _ in range(MAX):
                self.ingest()

        FileIngestion.reset_for_reingest(self.BUCKET, self.key)
        self.assertTrue(self.ingest())

        self.assert_whole()

    def test_cancelling_its_retry_shows_it_cancelled(self):
        with lose_step(2):
            self.ingest()
        FileIngestion.acquire(self.BUCKET, self.key, "w")

        FileIngestion.mark_cancelled(self.BUCKET, self.key, "w")

        self.assertTrue(self.row().was_cancelled)
        self.assertFalse(self.row().is_partial)
        self.assertEqual(self.sweep(), 0)


class WhatTheOperatorSeesTests(PipelineFixture):
    def setUp(self):
        super().setUp()
        with lose_step(2):
            self.ingest()

    def test_its_ending_is_recorded_as_partial_among_the_failures(self):
        event = FileIngestionFinished.objects.get()

        self.assertEqual((event.outcome, event.outcome_class, event.items_created), ("partial", "failed", 2))
        self.assertIn("server closed the connection", event.summary())

    def test_the_files_page_and_the_live_events_name_it(self):
        from asgiref.sync import async_to_sync

        from georiva.ingestion.live_updates import file_ingestion_event
        from georiva.ingestion.snapshot import build_ingestion_snapshot

        dial_org(self.client)
        sign_in_member(self.client)
        page = self.client.get(reverse("file_ingestion_detail", args=[self.row().pk]))

        self.assertContains(page, "Partly ingested")
        self.assertTrue(file_ingestion_event("x", self.row())["partial"])
        [shown] = async_to_sync(build_ingestion_snapshot)("test-org")
        self.assertTrue(shown["partial"])

    def test_the_trace_of_an_item_it_did_write_finds_it(self):
        dial_org(self.client)
        sign_in_member(self.client)

        response = self.client.get(reverse("item_trace", args=[Item.objects.first().pk]))

        self.assertEqual(response.status_code, 302)


class ItsModelRunTests(PipelineFixture):
    def run_row(self):
        return RunIngestion.objects.filter(collection=self.collection, reference_time=RUN).first()

    def test_it_opens_its_run_but_has_not_arrived(self):
        with lose_step(2):
            self.ingest()

        run = self.run_row()
        self.assertEqual((run.status, run.file_count), ("open", 0))
        self.assertEqual(run_closers.arrived_paths(self.collection, RUN), set())

    def test_the_attempt_that_completes_it_counts(self):
        with lose_step(2, times=1):
            self.ingest()
            self.sweep()

        self.assertEqual((self.run_row().status, self.run_row().file_count), ("open", 1))

    def test_a_run_short_of_it_for_good_is_closed_by_quiet_alone(self):
        with lose_step(2):
            for _ in range(MAX):
                self.ingest()
        RunIngestion.objects.update(last_file_at=timezone.now() - timedelta(hours=1))

        run_closers.close_quiet_runs()

        self.assertEqual((self.run_row().status, self.run_row().closed_by), ("closed", "quiet_period"))


class RecordedBeforeDeletedTests(PipelineFixture):
    def test_the_ingestion_is_recorded_before_its_source_is_deleted(self):
        seen = []
        real = Bucket.delete_if_version

        def delete(bucket, path, version):
            seen.append(self.row().status)
            return real(bucket, path, version)

        with patch.object(Bucket, "delete_if_version", delete):
            self.ingest()

        self.assertEqual(seen, ["completed"])

    def interrupted(self):
        """The worker is killed once the ingestion is recorded, before its source is deleted."""
        with patch.object(FileIngestionJobType, "_settle_source"):
            self.ingest()
        self.assertEqual(self.row().status, "completed")
        self.assertTrue(self.kept())

    def test_a_source_left_behind_is_deleted_by_the_sweep_and_not_ingested_again(self):
        self.interrupted()
        self.later(completed_at=timezone.now() - timedelta(hours=1))

        self.assertEqual(self.sweep(), 0)

        self.assertFalse(self.kept())
        self.assertEqual(self.row().status, "completed")

    def test_a_run_that_never_heard_of_the_file_hears_from_the_sweep_once(self):
        """The worker is killed between recording the ingestion and recording its arrival in the run."""
        with patch.object(FileIngestion, "_record_run_arrival"):
            self.interrupted()
        self.assertFalse(RunIngestion.objects.exists())
        self.later(completed_at=timezone.now() - timedelta(hours=1))
        Catalog.objects.update(archive_source_files=True)

        with patch.object(type(storage), "archive_raw", side_effect=OSError("archive is full")):
            self.sweep()
            run = RunIngestion.objects.get()
            self.assertEqual((run.status, run.file_count), ("open", 1))
            self.assertEqual(run.last_file_at, self.row().completed_at)
            run.close(RunIngestion.Closer.MANUAL)
            self.sweep()  # its source is still there to settle, and its run knows of it

        run.refresh_from_db()
        self.assertEqual((run.status, run.revision), ("closed", 0))

    def test_the_sweep_leaves_a_source_its_worker_may_still_be_archiving(self):
        self.interrupted()

        self.sweep()

        self.assertTrue(self.kept())

    def test_a_newer_write_under_the_key_is_not_deleted_for_it(self):
        self.interrupted()
        self.origin.delete(self.key)
        self.origin.save(self.key, b"the corrected run, not yet ingested")
        self.later(completed_at=timezone.now() - timedelta(hours=1))

        # The scan would queue it; what is asked here is only that settling the old write spares it.
        with patch("georiva.ingestion.unprocessed.find_unprocessed", return_value=[]):
            self.sweep()

        self.assertTrue(self.kept())
        self.assertFalse(self.row().source_unsettled)

    def test_a_partial_file_completed_before_this_was_fixed_keeps_its_source(self):
        """Its row says Completed though steps are missing: the kept file is the only copy of them."""
        self.interrupted()
        self.later(source_unsettled=False, completed_at=timezone.now() - timedelta(hours=1))

        self.sweep()

        self.assertTrue(self.kept())


class AWaitingFileWithNoSourceTests(PipelineFixture):
    """What the old order left: the source deleted, the row back to pending (bug 24)."""

    def stranded(self, *, ingested):
        if ingested:
            self.ingest()
        self.origin.delete(self.key)
        FileIngestion.objects.update(
            status="pending", completed_at=None, updated_at=timezone.now() - timedelta(hours=2), retry_count=1
        )

    def test_it_is_failed_and_stops_holding_the_catalogs_runs_open(self):
        self.stranded(ingested=False)
        self.assertTrue(run_closers.has_files_in_flight(self.collection))

        self.sweep()

        row = self.row()
        self.assertEqual(row.status, "failed")
        self.assertIn("no longer in", row.error)
        self.assertFalse(run_closers.has_files_in_flight(self.collection))
        self.assertEqual(self.sweep(), 0)

    def test_one_whose_data_is_live_is_partial_and_opens_its_run(self):
        self.stranded(ingested=True)
        RunIngestion.objects.all().delete()

        self.sweep()

        self.assertTrue(self.row().is_partial)
        self.assertEqual((self.row().items_created, self.row().assets_created), (3, 6))
        self.assertEqual(RunIngestion.objects.get().status, "open")

    def test_one_whose_source_is_there_is_dispatched_instead(self):
        self.later(updated_at=timezone.now() - timedelta(hours=2))

        self.assertEqual(self.sweep(), 1)

        self.assertEqual(self.row().status, "completed")

    def test_a_recent_one_is_left_alone(self):
        self.origin.delete(self.key)

        self.sweep()

        self.assertEqual(self.row().status, "pending")

    def test_storage_that_cannot_answer_fails_nothing(self):
        self.stranded(ingested=False)

        with patch.object(Bucket, "exists", side_effect=OSError("unreachable")):
            self.sweep()

        self.assertEqual(self.row().status, "pending")


class ALongIngestionTests(PipelineFixture):
    """An ingestion longer than LOCK_TIMEOUT is running, not crashed (bug 25)."""

    def at_step(self, lead, do):
        """Run ``do`` as the step ``lead`` gets its Item."""
        real = ItemHandler.get_or_create

        def get_or_create(handler, *, timestamp, **kwargs):
            if timestamp == RUN + timedelta(hours=lead):
                do()
            return real(handler, timestamp=timestamp, **kwargs)

        return patch.object(ItemHandler, "get_or_create", get_or_create)

    def test_a_worker_still_at_it_keeps_its_lock(self):
        reset = []

        def started_long_ago():
            self.later(locked_at=timezone.now() - timedelta(hours=1))

        def sweep():
            reset.append(FileIngestion.reset_stale_locks())
            self.assertFalse(FileIngestion.acquire(self.BUCKET, self.key, "another"))
            self.assertFalse(self.row().is_stale)

        with self.at_step(1, started_long_ago), self.at_step(3, sweep):
            self.assertTrue(self.ingest())

        self.assertEqual(reset, [0])
        self.assertEqual((self.row().status, self.row().retry_count), ("completed", 1))

    def test_a_worker_that_went_quiet_loses_it(self):
        FileIngestion.acquire(self.BUCKET, self.key, "w")
        FileIngestion.beat(self.BUCKET, self.key, "w")
        long_ago = timezone.now() - timedelta(hours=1)
        self.later(locked_at=long_ago, heartbeat_at=long_ago)

        self.assertEqual(FileIngestion.reset_stale_locks(), 1)

    def test_a_worker_whose_file_was_taken_over_stops_and_touches_nothing(self):
        def taken_over():
            self.later(locked_by="another")

        with self.at_step(2, taken_over):
            self.assertFalse(self.ingest())

        self.assertEqual((self.row().status, self.row().locked_by), ("processing", "another"))
        self.assertTrue(self.kept())
        self.assertFalse(Item.objects.filter(time=RUN + timedelta(hours=3)).exists())

    def test_a_worker_taken_over_at_the_end_does_not_overwrite_the_others_ending(self):
        for ending in (True, False):
            with self.subTest(success=ending):
                FileIngestion.objects.update(status="pending", retry_count=0, items_created=0, error="")

                def process_file(service, *, _success=ending, **kwargs):
                    FileIngestion.objects.update(status="completed", items_created=3, locked_by="another")
                    result = IngestionResult(self.key, self.BUCKET, "wrf", "surface", _success, timezone.now())
                    result.add_error("x")
                    return result

                with patch.object(IngestionService, "process_file", process_file):
                    self.assertFalse(self.ingest())

                self.assertEqual((self.row().status, self.row().items_created), ("completed", 3))
                self.assertTrue(self.kept())


class AnArchiveThatFailsTests(PipelineFixture):
    """The data is in, but the copy the catalog asked for is not: the only original stays (bug 26)."""

    def setUp(self):
        super().setUp()
        Catalog.objects.update(archive_source_files=True)
        with patch.object(type(storage), "archive_raw", side_effect=OSError("archive is full")):
            self.assertTrue(self.ingest())

    def test_the_source_is_kept_and_the_row_says_why(self):
        row = self.row()

        self.assertTrue(self.kept())
        self.assertEqual((row.status, row.archive_path), ("completed", ""))
        self.assertIn("archive is full", row.error)
        self.assert_whole()

    def test_it_has_arrived_in_its_run(self):
        self.assertEqual(run_closers.arrived_paths(self.collection, RUN), {self.key})

    def test_the_sweep_archives_it_later_without_ingesting_it_again(self):
        self.later(completed_at=timezone.now() - timedelta(hours=1))

        self.assertEqual(self.sweep(), 0)

        row = self.row()
        self.assertFalse(self.kept())
        self.assertTrue(storage.archive.exists(row.archive_path))
        self.assertEqual((row.status, row.error), ("completed", ""))

    def test_its_row_outlives_the_prune_while_its_source_waits(self):
        """Pruned, its kept source would be found as a file never seen and ingested again."""
        self.later(completed_at=timezone.now() - timedelta(days=60))

        cleanup_archives.run()
        prune_ingestion_logs.run()

        self.assertTrue(FileIngestion.objects.filter(file_path=self.key).exists())

    def test_ingesting_it_again_starts_afresh(self):
        FileIngestion.reset_for_reingest(self.BUCKET, self.key)
        self.assertFalse(self.row().source_unsettled)

        self.assertTrue(self.ingest())

        self.assertFalse(self.kept())
        self.assertTrue(storage.archive.exists(self.row().archive_path))
