"""A GeoTIFF's valid time, from its name to the Item and the COG it is stored in (#1074, bugs 1-5).

Every file here is a real GeoTIFF sent to a push feed (or fetched by a pull feed), admitted by
the consumer and taken through the whole pipeline into the suite's storage. Each holds a value
of its own, read back from the COG, so a file stored at another's time shows.
"""

from datetime import UTC, datetime
from unittest.mock import patch

import numpy as np
from django.contrib.auth import get_user_model
from django.contrib.contenttypes.models import ContentType
from django.core.files.uploadedfile import SimpleUploadedFile
from django.test import TestCase
from django.urls import reverse
from rasterio.io import MemoryFile
from rasterio.transform import from_bounds

from georiva.core.models import Asset, Catalog, Collection, Unit, Variable
from georiva.core.storage import BucketType, get_bucket_config, storage
from georiva.ingestion.consumer import _handle_event
from georiva.ingestion.models import Delivery, FileIngestion, FileIngestionJob, PushFeed, PushSender
from georiva.ingestion.tasks import process_incoming_file, sweep_unprocessed
from georiva.ingestion.unprocessed import reingest_records
from georiva.organisations.testing import dial_org, make_organisation

BOUNDS = (30.0, -2.0, 36.0, 2.0)


def at(*args):
    return datetime(*args, tzinfo=UTC)


def geotiff(value) -> bytes:
    """A small north-up field holding ``value`` in every cell."""
    data = np.full((4, 6), value, dtype="float32")
    with MemoryFile() as memory:
        with memory.open(
            driver="GTiff",
            height=4,
            width=6,
            count=1,
            dtype="float32",
            crs="EPSG:4326",
            transform=from_bounds(*BOUNDS, 6, 4),
        ) as dst:
            dst.write(data, 1)
        return memory.read()


class GeoTIFFCatalogFixture(TestCase):
    def setUp(self):
        self.catalog = Catalog.objects.create(
            organisation=make_organisation(), name="Rain", slug="rain", file_format="geotiff"
        )
        self.collection = Collection.objects.create(catalog=self.catalog, name="Rain", slug="surface")
        unit, _ = Unit.objects.get_or_create(name="Kelvin", defaults={"symbol": "K"})
        self.variable = Variable.objects.create(
            collection=self.collection,
            slug="t",
            name="t",
            source_unit=unit,
            unit=unit,
            sources=[("primary", {"source_name": "band_1"})],
        )
        for bucket in (storage.incoming, storage.sources, storage.quarantine):
            self.addCleanup(self.remove_all, bucket)
        self.enterContext(patch("georiva.ingestion.live_updates.publish_update"))
        self.dispatched = []
        self.enterContext(
            patch.object(process_incoming_file, "delay", side_effect=lambda **kwargs: self.dispatched.append(kwargs))
        )

    def remove_all(self, bucket):
        for key in bucket.list_keys("test-org"):
            bucket.delete(key)

    def notify(self, key, bucket=BucketType.INCOMING, principal="AKSENDER"):
        """The bucket's notification of a write, as the consumer hears it."""
        _handle_event(
            {
                "s3": {"bucket": {"name": get_bucket_config()[bucket]["name"]}, "object": {"key": key}},
                "userIdentity": {"principalId": principal},
            }
        )

    def work(self):
        """Run every ingestion queued so far, as the worker would."""
        while self.dispatched:
            kwargs = self.dispatched.pop(0)
            job = FileIngestionJob.objects.filter(pk=kwargs.get("job_id")).first()
            if job is None:  # as the task does for a file nobody uploaded
                job = FileIngestionJob.objects.create(
                    content_type=ContentType.objects.get_for_model(FileIngestionJob, for_concrete_model=False),
                    file_path=kwargs["file_path"],
                    bucket=kwargs["origin_bucket"],
                )
                kwargs["job_id"] = job.pk
            job.clear_cache()  # rolled-back tests reuse job ids, and a job's state is cached by id
            try:
                process_incoming_file.run(**kwargs)
            except Exception:  # noqa: S110 - a failed file is judged by its row
                pass

    def stored(self):
        """{(run, valid time): the one value its COG holds}."""
        found = {}
        for asset in Asset.objects.select_related("item"):
            with storage.assets.open_raster(asset.href) as cog:
                self.assertEqual(tuple(cog.bounds), BOUNDS)
                values = np.unique(cog.read(1))
            self.assertEqual(len(values), 1)
            found[(asset.item.reference_time, asset.item.time)] = float(values[0])
        return found

    def row(self):
        return FileIngestion.objects.get()


class PushFixture(GeoTIFFCatalogFixture):
    def make_feed(self, valid_time_format, **fields):
        self.feed = PushFeed.objects.create(
            catalog=self.catalog, name="Rain", valid_time_format=valid_time_format, **fields
        )
        PushSender.objects.create(push_feed=self.feed, label="sender", access_key="AKSENDER")
        return self.feed

    def send(self, name, value):
        """A machine sender's file: written, notified, and ingested when admitted."""
        key = f"test-org/rain/surface/{name}"
        storage.incoming.save(key, geotiff(value))
        self.notify(key)
        self.work()


class TheFeedsFormatTests(PushFixture):
    """Bug 1: the time ingestion stores is the one the feed's format reads."""

    def test_hourly_files_each_land_at_their_own_hour(self):
        self.make_feed("YYYYMMDDHH")
        for hour in (0, 6, 23):
            self.send(f"20250115{hour:02d}.tif", 100 + hour)

        self.assertEqual(self.stored(), {(None, at(2025, 1, 15, hour)): 100 + hour for hour in (0, 6, 23)})

    def test_minutes_are_kept(self):
        self.make_feed("YYYYMMDDHHMM")
        self.send("202501150600.tif", 1)
        self.send("202501150630.tif", 2)

        self.assertEqual(self.stored(), {(None, at(2025, 1, 15, 6)): 1, (None, at(2025, 1, 15, 6, 30)): 2})

    def test_the_steps_of_a_run_each_land_at_their_own_valid_time(self):
        self.make_feed("YYYYMMDD", is_forecast=True)
        for day in (15, 16, 17):
            self.send(f"GR--20250115T0600--202501{day}.tif", day)

        run = at(2025, 1, 15, 6)
        self.assertEqual(self.stored(), {(run, at(2025, 1, day)): day for day in (15, 16, 17)})

    def test_a_format_the_plugin_would_not_guess(self):
        self.make_feed("YYYYMMDD")
        for fmt, name in (("DDMMYYYY", "20122025.tif"), ("DDMMYY", "201225.tif"), ("YYMMDD", "251220.tif")):
            with self.subTest(fmt):
                PushFeed.objects.update(valid_time_format=fmt)
                self.send(name, 7)
                self.assertEqual(self.stored(), {(None, at(2025, 12, 20)): 7})
                self.assertEqual(self.row().status, FileIngestion.Status.COMPLETED)
            Asset.objects.all().delete()
            FileIngestion.objects.all().delete()

    def test_a_file_the_format_cannot_read_is_refused_by_ingestion_too(self):
        """The upload page starts an ingestion without waiting for the consumer's check."""
        self.make_feed("YYYYMMDDHH")
        key = "test-org/rain/surface/20250115.tif"
        storage.incoming.save(key, geotiff(1))
        FileIngestion.register(BucketType.INCOMING, key)
        self.dispatched.append({"file_path": key, "origin_bucket": BucketType.INCOMING})
        self.work()

        self.assertEqual(self.stored(), {})
        self.assertIn("YYYYMMDDHH", self.row().error)
        self.assertTrue(storage.incoming.exists(key))
        self.assertIsNotNone(self.row().refused_at())


class AWronglyWrittenTimeTests(PushFixture):
    """Bug 5: a name that is not the format is refused, never read as another time."""

    def test_a_time_missing_its_minutes_is_quarantined(self):
        self.make_feed("YYYYMMDDHHMM")
        self.send("2025122512.tif", 1)

        self.assertEqual(Delivery.objects.get().status, Delivery.Status.REJECTED)
        self.assertEqual(self.stored(), {})


class ATypedDateTests(PushFixture):
    """Bug 2: the date an operator types on the Upload page is the one the file is stored at."""

    def setUp(self):
        super().setUp()
        self.user = get_user_model().objects.create_superuser("ops", "o@x.com", "pw")
        dial_org(self.client)
        self.client.force_login(self.user)

    def upload(self, *files):
        """``(name, typed time, value)`` each, sent together from the Upload page."""
        response = self.client.post(
            reverse("push_feed_submit", args=[self.feed.pk]),
            {
                "variable_ids": [self.variable.pk] * len(files),
                "times": [typed for _name, typed, _value in files],
                "files": [SimpleUploadedFile(name, geotiff(value)) for name, _typed, value in files],
            },
        )
        self.assertEqual(response.status_code, 200, response.content)
        return list(Delivery.objects.order_by("pk").values_list("file_path", flat=True))

    def test_a_file_whose_name_says_nothing_is_stored_at_the_typed_date(self):
        self.make_feed("YYYYMMDD")
        [key] = self.upload(("scene.tif", "2025-03-02T06:30", 5))
        # The notification of the write arrives while the ingestion is queued.
        self.notify(key, principal="minioadmin")
        self.work()

        self.assertEqual(Delivery.objects.get().status, Delivery.Status.ACCEPTED)
        self.assertEqual(self.stored(), {(None, at(2025, 3, 2, 6, 30)): 5})

    def test_two_files_of_one_name_keep_their_own_times(self):
        self.make_feed("YYYYMMDD")
        self.upload(("scene.tif", "2025-03-02T06:00", 6), ("scene.tif", "2025-03-02T18:00", 18))
        self.work()

        self.assertEqual(self.stored(), {(None, at(2025, 3, 2, 6)): 6, (None, at(2025, 3, 2, 18)): 18})

    def test_correcting_the_date_read_from_the_name_is_honoured(self):
        self.make_feed("YYYYMMDD")
        self.upload(("20250302.tif", "2025-03-05T00:00", 5))
        self.work()

        self.assertEqual(self.stored(), {(None, at(2025, 3, 5)): 5})

    def test_a_name_that_agrees_is_left_as_it_is(self):
        self.make_feed("YYYYMMDD")
        [key] = self.upload(("20250302.tif", "2025-03-02T00:00", 5))
        self.assertEqual(key, "test-org/rain/surface/t/2025/03/02/20250302.tif")

    def test_a_dated_file_can_be_sent_again_with_another_date(self):
        self.make_feed("YYYYMMDD")
        [key] = self.upload(("VT--20250302T0630--scene.tif", "2025-03-04T00:00", 5))
        self.assertEqual(key.rsplit("/", 1)[1], "VT--20250304T0000--scene.tif")

    def test_the_sweep_ingests_it_at_the_typed_date(self):
        """Nothing but the stored file is left: no queued job, no record of it."""
        self.make_feed("YYYYMMDD")
        self.upload(("scene.tif", "2025-03-02T06:30", 5))
        self.dispatched.clear()
        FileIngestion.objects.all().delete()
        Delivery.objects.all().delete()

        sweep_unprocessed()
        self.work()

        self.assertEqual(self.stored(), {(None, at(2025, 3, 2, 6, 30)): 5})

    def test_a_failed_attempt_and_a_reingest_keep_the_typed_date(self):
        self.make_feed("YYYYMMDD")
        self.upload(("scene.tif", "2025-03-02T06:30", 5))
        with patch("georiva.ingestion.asset_writer.AssetWriter.write_cog", side_effect=OSError("disk")):
            self.work()
        self.assertEqual(self.row().status, FileIngestion.Status.FAILED)
        self.assertEqual(self.stored(), {})

        reingest_records([self.row()])
        self.assertEqual(len(self.dispatched), 1)
        self.work()

        self.assertEqual(self.stored(), {(None, at(2025, 3, 2, 6, 30)): 5})


class TheFileFormatStepTests(PushFixture):
    """Bug 4: a GeoTIFF states no time inside it, so its feed is never set to read one there."""

    def setUp(self):
        super().setUp()
        dial_org(self.client)
        self.client.force_login(get_user_model().objects.create_superuser("ops", "o@x.com", "pw"))

    def step(self, feed, posted=None):
        url = reverse("push_feed_file_format", args=[feed.pk])
        return self.client.post(url, posted) if posted else self.client.get(url)

    def offered(self, feed):
        return [value for value, _label in self.step(feed).context["form"].fields["valid_time_format"].choices]

    def test_from_file_content_is_neither_offered_nor_accepted(self):
        feed = self.make_feed("YYYYMMDD")
        self.assertNotIn("CONTENT", self.offered(feed))

        response = self.step(feed, {"valid_time_format": "CONTENT"})

        self.assertIn("valid_time_format", response.context["form"].errors)
        feed.refresh_from_db()
        self.assertEqual(feed.valid_time_format, "YYYYMMDD")

    def test_a_feed_already_set_so_must_have_its_format_chosen(self):
        feed = self.make_feed("CONTENT")
        self.assertEqual(self.offered(feed)[0], "")

    def test_a_feed_already_set_so_says_why_its_files_are_refused(self):
        self.make_feed("CONTENT")
        self.send("20250115.tif", 1)
        self.assertIn("File format step", Delivery.objects.get().reason)

    def test_a_netcdf_feed_still_reads_its_files_content(self):
        catalog = Catalog.objects.create(
            organisation=self.catalog.organisation, name="WRF", slug="wrf", file_format="netcdf"
        )
        feed = PushFeed.objects.create(catalog=catalog, name="WRF", valid_time_format="CONTENT")
        self.assertIn("CONTENT", self.offered(feed))
        self.assertRedirects(self.step(feed, {"valid_time_format": "CONTENT"}), self.step(feed).request["PATH_INFO"])


class FilesOfNoPushFeedTests(GeoTIFFCatalogFixture):
    """A pull feed's files are named by its plugin, and read by the format plugin's own patterns."""

    def fetch(self, name, value):
        key = f"test-org/rain/surface/{name}"
        storage.sources.save(key, geotiff(value))
        self.notify(key, bucket=BucketType.SOURCES)
        self.work()

    def test_chirps_names(self):
        self.fetch("chirps_dekadal_precip_2020-01-11T00:00:00.tif", 11)
        self.fetch("chirps_dekadal_precip_2020-01-21T00:00:00.tif", 21)
        self.assertEqual(self.stored(), {(None, at(2020, 1, 11)): 11, (None, at(2020, 1, 21)): 21})

    def test_a_runs_files_are_stored_at_their_valid_times(self):
        for hour in (6, 12):
            self.fetch(f"GR--20250115T0600--rain_20250116{hour:02d}.tif", hour)
        run = at(2025, 1, 15, 6)
        self.assertEqual(self.stored(), {(run, at(2025, 1, 16, 6)): 6, (run, at(2025, 1, 16, 12)): 12})

    def test_a_run_date_is_not_taken_for_a_valid_time(self):
        self.fetch("GR--20250115T0600--rain.tif", 1)
        self.assertEqual(self.stored(), {})
        self.assertIn("No timestamps found", self.row().error)
