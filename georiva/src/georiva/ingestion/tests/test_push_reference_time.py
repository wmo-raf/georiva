"""
A file sent to a forecast push feed without a GR-- prefix is read for its run
time, where the feed says the file states it, and refused when it states none
(ADR 0056).

The file is real (a small NetCDF shaped like KMD's WRF daily output) and so is
the NetCDF plugin; storage and the per-timestamp handler are stubbed.
"""

import tempfile
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import MagicMock, patch

from django.contrib.contenttypes.models import ContentType
from django.core.exceptions import ValidationError
from django.test import TestCase

from georiva.core.models import Catalog, Collection, Unit, Variable
from georiva.core.storage import BucketType
from georiva.core.storage.filename import parse_filename
from georiva.formats.testing import RUN, wrf_like
from georiva.ingestion.consumer import _handle_event
from georiva.ingestion.job_types import FileIngestionJobType
from georiva.ingestion.models import (
    Delivery,
    FileIngestion,
    FileIngestionFinished,
    FileIngestionJob,
    PushFeed,
    PushSender,
    RunIngestion,
)
from georiva.ingestion.service import IngestionService
from georiva.organisations.testing import make_organisation

ATTRIBUTE_RUN = datetime(2026, 11, 3, 18, tzinfo=UTC)
VARIABLE_RUN = datetime(2026, 11, 3, 12, tzinfo=UTC)
NAME_RUN = datetime(2026, 11, 4, 12, tzinfo=UTC)
FILENAME = "wrf_daily_20261104T12Z.nc"


class ForecastPushFixture(TestCase):
    file_format = "netcdf"

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.catalog = Catalog.objects.create(
            organisation=make_organisation("kenya"),
            name="WRF",
            slug="wrf",
            file_format=self.file_format,
            clip_mode="none",
        )
        self.collection = Collection.objects.create(catalog=self.catalog, name="Daily", slug="daily")
        unit, _ = Unit.objects.get_or_create(name="Kelvin", symbol="K")
        Variable.objects.create(
            collection=self.collection,
            name="T2",
            slug="t2",
            source_unit=unit,
            unit=unit,
            value_min=0,
            value_max=1,
            is_active=True,
        )
        self.feed = PushFeed.objects.create(
            catalog=self.catalog, name="KMD WRF", valid_time_format="CONTENT", is_forecast=True
        )

    def set_source(self, text):
        PushFeed.objects.filter(pk=self.feed.pk).update(reference_time_source=text)

    def key(self, name=FILENAME):
        return f"kenya/wrf/daily/{name}"

    def ingest(self, name=FILENAME, *, version="v1", **file_kwargs):
        """Register the file, as the consumer does, and run its job. Returns its row."""
        local = wrf_like(Path(self._tmp.name) / "local.nc", **file_kwargs)
        key = self.key(name)
        # As the consumer and the Sweep do: with the GR-- prefix's run time, if any.
        FileIngestion.register(
            bucket=BucketType.INCOMING, file_path=key, reference_time=parse_filename(name)["reference_time"]
        )
        job = FileIngestionJob.objects.create(
            user=None,
            content_type=ContentType.objects.get_for_model(FileIngestionJob, for_concrete_model=False),
            file_path=key,
            bucket=BucketType.INCOMING,
        )
        self.handler = MagicMock()
        self.handler.process_timestamp.side_effect = lambda **kw: (MagicMock(pk=1), [MagicMock(pk=1)], None, [])
        sfm = MagicMock()
        sfm.download_to_temp.return_value.__enter__.return_value = local
        with (
            patch("georiva.ingestion.service.storage") as storage,
            patch("georiva.ingestion.service.IngestionHandler", return_value=self.handler) as handler_class,
            patch.object(IngestionService, "_get_first_variable_name", return_value="t2_mean"),
            patch("georiva.ingestion.service.SourceFileManager", return_value=sfm),
        ):
            storage.bucket.return_value.version_of.return_value = version
            try:
                FileIngestionJobType().run(job, MagicMock())
                self.error = None
            except RuntimeError as e:
                self.error = str(e)
            self.context = handler_class.call_args.args[0] if handler_class.called else None
        return FileIngestion.objects.get(bucket=BucketType.INCOMING, file_path=key)


class TheRunTimeIsReadFromTheFileTests(ForecastPushFixture):
    def test_auto_reads_the_wrf_files_run(self):
        log = self.ingest(attributes={"forecast_reference_time": "2026-11-04T06:00:00Z"})

        self.assertEqual(log.status, FileIngestion.Status.COMPLETED, self.error)
        self.assertEqual(log.reference_time, RUN)
        self.assertEqual(self.context.reference_time, RUN, "the Items are written with it")

    def test_a_gr_prefix_wins_over_everything(self):
        self.set_source("attribute:init")

        log = self.ingest(name=f"GR--20261101T0000--{FILENAME}", attributes={"init": "2026-11-03T18:00:00Z"})

        self.assertEqual(log.reference_time, datetime(2026, 11, 1, tzinfo=UTC))
        self.assertEqual(self.context.reference_time, datetime(2026, 11, 1, tzinfo=UTC))

    def test_the_feeds_source_wins_over_auto(self):
        # Auto would read RUN, from forecast_reference_time; each named place says another time.
        conflicting = {"attributes": {"init": "2026-11-03T18:00:00Z"}, "other_times": {"init_time": VARIABLE_RUN}}
        for source, expected in (
            ("attribute:init", ATTRIBUTE_RUN),
            ("variable:init_time", VARIABLE_RUN),
            ("filename:*_YYYYMMDDTHHZ.nc", NAME_RUN),
        ):
            with self.subTest(source=source):
                FileIngestion.reset_for_reingest(BucketType.INCOMING, self.key())
                self.set_source(source)

                log = self.ingest(**conflicting)

                self.assertEqual(log.reference_time, expected, self.error)

    def test_a_filename_pattern_skips_the_gr_prefix(self):
        self.set_source("filename:*_YYYYMMDDTHHZ.nc")

        log = self.ingest(variable=None)

        self.assertEqual(log.reference_time, NAME_RUN)

    def test_its_run_closes_on_files_per_run(self):
        PushFeed.objects.filter(pk=self.feed.pk).update(files_per_run=2)
        sender = PushSender.objects.create(push_feed=self.feed, label="kmd", access_key="kmd-key")
        names = ("wrf_daily_d01.nc", "wrf_daily_d02.nc")
        for name in names:
            delivery = Delivery.receive(
                push_feed=self.feed, filename=name, file_path=self.key(name), push_sender=sender, write_id=name
            )
            delivery.mark_accepted(file_path=self.key(name), bytes=1)

        self.ingest(names[0])

        run = RunIngestion.objects.get()
        self.assertEqual((run.collection, run.reference_time), (self.collection, RUN))
        self.assertEqual(run.status, RunIngestion.Status.OPEN, "one file of two")

        self.ingest(names[1])

        run.refresh_from_db()
        self.assertEqual(run.status, RunIngestion.Status.CLOSED)
        self.assertEqual(run.closed_by, RunIngestion.Closer.DECLARED_SET)


class AForecastFileStatingNoRunIsRefusedTests(ForecastPushFixture):
    def assert_refused(self, log, *phrases):
        self.assertEqual(log.status, FileIngestion.Status.FAILED)
        finished = FileIngestionFinished.objects.filter(file_ingestion_id=log.pk).latest("occurred_at")
        self.assertEqual(finished.outcome, FileIngestionFinished.Outcome.REFUSED)
        for phrase in phrases:
            self.assertIn(phrase, log.error)
        self.handler.process_timestamp.assert_not_called()

    def test_nothing_found_names_what_was_tried(self):
        log = self.ingest(variable=None)

        self.assert_refused(log, "No model run time found", "GR--YYYYMMDDTHHMM--", "SIMULATION_START_DATE")
        self.assertIsNone(log.reference_time)

    def test_a_named_source_never_falls_back_to_auto(self):
        self.set_source("attribute:init")

        log = self.ingest()  # the variable says RUN, but the feed said "init"

        self.assert_refused(log, "the attribute “init”")

    def test_a_pattern_the_name_does_not_match(self):
        self.set_source("filename:run_YYYYMMDDHH.nc")

        self.assert_refused(self.ingest(), "“run_YYYYMMDDHH.nc”")

    def test_two_run_times_are_refused(self):
        log = self.ingest(variable=[RUN, NAME_RUN])

        self.assert_refused(log, "2 different run times")

    def test_the_sweep_does_not_retry_it_but_a_retry_does(self):
        log = self.ingest(variable=None)

        self.assertNotIn(log, FileIngestion.get_retryable())
        self.assertFalse(FileIngestion.acquire(log.bucket, log.file_path, "sweep"))

        # The operator fixes the feed and retries the file.
        self.set_source("filename:*_YYYYMMDDTHHZ.nc")
        FileIngestion.reset_for_reingest(log.bucket, log.file_path)
        log = self.ingest(variable=None)

        self.assertEqual(log.status, FileIngestion.Status.COMPLETED, self.error)
        self.assertEqual(log.reference_time, NAME_RUN)

    def test_a_setting_stored_past_the_feeds_check_is_refused(self):
        self.set_source("global:init")

        self.assert_refused(self.ingest(), "the feed's run time setting cannot be read")

    def test_a_refusal_clears_a_run_time_an_earlier_write_gave(self):
        self.ingest()
        FileIngestion.reset_for_reingest(BucketType.INCOMING, self.key())

        log = self.ingest(variable=None)

        self.assert_refused(log)
        self.assertIsNone(log.reference_time)


class ACorrectedFileSentAgainIsIngestedTests(ForecastPushFixture):
    """A refused key is the Sweep's to leave alone, not a sender's resend (ADR 0056)."""

    def setUp(self):
        super().setUp()
        PushSender.objects.create(push_feed=self.feed, label="kmd", access_key="AKKMD")
        patcher = patch("georiva.ingestion.quarantine.storage")
        patcher.start()
        self.addCleanup(patcher.stop)
        self.arrive("w1")
        self.refused = self.ingest(variable=None)
        self.assertEqual(self.refused.status, FileIngestion.Status.FAILED)

    def arrive(self, write):
        """A Bucket notification for one write of the key by the sender; returns the task it may queue."""
        ev = {
            "s3": {
                "bucket": {"name": "georiva-incoming"},
                "object": {"key": self.key(), "size": 42, "sequencer": write, "eTag": write},
            },
            "userIdentity": {"principalId": "AKKMD"},
        }
        with (
            patch("georiva.ingestion.consumer._resolve_origin", return_value=BucketType.INCOMING),
            patch("georiva.ingestion.consumer.process_incoming_file") as task,
        ):
            _handle_event(ev)
        return task

    def sweep(self, stored_version):
        from georiva.ingestion.tasks import sweep_unprocessed

        def bucket_for(bucket_type):
            bucket = MagicMock()
            bucket.list_files.return_value = [{"path": self.key()}] if bucket_type == BucketType.INCOMING else []
            bucket.version_of.return_value = stored_version
            return bucket

        with (
            patch("georiva.ingestion.unprocessed.storage") as storage,
            patch("georiva.ingestion.tasks.process_incoming_file") as task,
        ):
            storage.bucket.side_effect = bucket_for
            task.run = MagicMock()
            sweep_unprocessed(sync=True)
        return task.run

    def test_its_notification_ingests_it(self):
        task = self.arrive("w2")

        task.delay.assert_called_once()
        self.assertEqual(FileIngestion.objects.get(pk=self.refused.pk).status, FileIngestion.Status.PENDING)
        log = self.ingest()
        self.assertEqual((log.status, log.reference_time), (FileIngestion.Status.COMPLETED, RUN))

    def test_a_repeated_notification_of_the_refused_write_does_not(self):
        self.arrive("w1")

        self.assertEqual(FileIngestion.objects.get(pk=self.refused.pk).status, FileIngestion.Status.FAILED)

    def test_the_sweep_finds_it_when_its_notification_was_lost(self):
        self.sweep("v1").assert_not_called()

        dispatched = self.sweep("v2")

        dispatched.assert_called_once()
        self.assertEqual(dispatched.call_args.kwargs["file_path"], self.key())


class ANonForecastFeedIsUnchangedTests(ForecastPushFixture):
    def test_no_run_time_is_looked_for(self):
        PushFeed.objects.filter(pk=self.feed.pk).update(is_forecast=False)

        with patch("georiva.formats.netcdf.NetCDFFormatPlugin.get_reference_time") as read:
            log = self.ingest()

        read.assert_not_called()
        self.assertEqual(log.status, FileIngestion.Status.COMPLETED, self.error)
        self.assertIsNone(log.reference_time)


class TheFeedChecksItsSourceTests(ForecastPushFixture):
    def clean(self, text, file_format="netcdf"):
        Catalog.objects.filter(pk=self.catalog.pk).update(file_format=file_format)
        feed = PushFeed.objects.get(pk=self.feed.pk)
        feed.reference_time_source = text
        feed.clean()
        return feed.reference_time_source

    def test_a_valid_source_is_kept_tidy(self):
        self.assertEqual(self.clean(" variable: forecast_reference_time "), "variable:forecast_reference_time")

    def test_a_bad_source_is_refused(self):
        with self.assertRaises(ValidationError) as raised:
            self.clean("filename:*_YYYYMMDD.nc")
        self.assertIn("reference_time_source", raised.exception.message_dict)

    def test_a_grib_file_has_no_attributes(self):
        with self.assertRaisesRegex(ValidationError, "GRIB file has no attribute"):
            self.clean("attribute:init", file_format="grib2")
        self.assertEqual(self.clean("variable:time", file_format="grib2"), "variable:time")

    def test_a_geotiff_states_a_run_in_its_name_only(self):
        with self.assertRaises(ValidationError):
            self.clean("variable:run", file_format="geotiff")
        self.assertEqual(self.clean("filename:*_YYYYMMDDHH.tif", file_format="geotiff"), "filename:*_YYYYMMDDHH.tif")
