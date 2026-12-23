"""A file is ingested again for data that is gone, and only for that (#1074).

One file is not one Item. Several files may fill one Item (a source that sends a file per
variable), whose ``source_file`` names only the last of them; and a file may rightly write
nothing (a running total's step 0). Neither has lost anything, and either one taken for lost
would be ingested again at every Sweep and every fetch, for ever.

The run is one of today, so forecast retention keeps all of it: a past run would hide these.
Values are read back from the COGs: ``t`` holds its lead hour, ``rain`` a hundred times it.
"""

import tempfile
from datetime import timedelta
from io import StringIO
from pathlib import Path
from unittest.mock import MagicMock, patch

import numpy as np
import xarray as xr
from django.core.management import call_command
from django.utils import timezone

from georiva.core.models import Asset, Catalog, Item, Variable
from georiva.core.storage import BucketType, storage
from georiva.ingestion.handlers.asset_handler import AssetHandler
from georiva.ingestion.models import FileIngestion, RunIngestion, WrittenVariable
from georiva.ingestion.tests.test_filename_times import GeoTIFFCatalogFixture
from georiva.ingestion.tests.test_sent_again import SentAgainFixture
from georiva.ingestion.unprocessed import find_unprocessed
from georiva.sources.fetch.base import FetchResult, FileRequest
from georiva.sources.loader import Loader
from georiva.sources.models import DataFeed

RUN = timezone.now().replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)
LATS = np.array([5.0, 3.0, 1.0, -1.0], dtype="float32")
LONS = np.array([30.0, 32.0, 34.0], dtype="float32")
SCALE = {"t": 1, "rain": 100}


def at(lead):
    return RUN + timedelta(hours=lead)


def netcdf(*names, leads, plus=0):
    """A file of the fields ``names`` at ``leads``, each cell its lead hour times the field's own scale."""
    shape = (len(leads), len(LATS), len(LONS))
    steps = np.array(leads, dtype="float32")[:, None, None]
    times = [np.datetime64((RUN + timedelta(hours=lead)).replace(tzinfo=None), "ns") for lead in leads]
    fields = {name: (("time", "lat", "lon"), np.broadcast_to(steps * SCALE[name] + plus, shape)) for name in names}
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "f.nc"
        xr.Dataset(fields, coords={"time": times, "lat": LATS, "lon": LONS}).to_netcdf(path, engine="netcdf4")
        return path.read_bytes()


class OneFilePerVariableFixture(SentAgainFixture, GeoTIFFCatalogFixture):
    """A pull feed whose source sends ``t`` and the running total ``rain`` in files of their own."""

    def setUp(self):
        super().setUp()
        Catalog.objects.update(file_format="netcdf")
        self.catalog.refresh_from_db()
        type(self.collection).objects.update(is_forecast=True)
        self.collection.refresh_from_db()
        Variable.objects.update(sources=[("primary", {"source_name": "t"})])
        Variable.objects.create(
            collection=self.collection,
            slug="rain",
            name="rain",
            source_unit=self.variable.source_unit,
            unit=self.variable.unit,
            sources=[("primary", {"source_name": "rain"})],
            time_statistic="sum",
            statistic_window="run_start",
        )
        self.feed = DataFeed.objects.create(name="CDS", catalog=self.catalog)
        self.addCleanup(self.remove_all, storage.archive)

    def key(self, name):
        return f"test-org/rain/surface/GR--{RUN:%Y%m%dT%H%M}--{name}.nc"

    def fetch(self, files):
        """One fetch by the real Loader of {name: content}, each file's notification after it; what was downloaded."""
        downloaded = []

        def download(request, path):
            downloaded.append(request.identifier)
            path.write_bytes(files[request.identifier])
            return FetchResult(request=request, success=True, status="complete", bytes_transferred=1)

        source = MagicMock(request_interval=0)
        source.name = "cds"
        source.generate_requests_for_collection.return_value = [
            FileRequest(identifier=name, filename=f"{name}.nc", reference_time=RUN) for name in files
        ]
        source.fetch_strategy.return_value.fetch.side_effect = download
        source.post_process_fetched_file.side_effect = lambda request, path: (path, None)
        loader = Loader(data_source=source, collection=self.collection, data_feed=self.feed)
        with self.captureOnCommitCallbacks(execute=True):
            loader.run()
        for name in downloaded:
            self.notify(self.key(name), bucket=BucketType.SOURCES)
        return downloaded

    def rounds(self, files, times=3):
        """How many ingestions each of ``times`` more fetches of the same files causes."""
        made = []
        for _ in range(times):
            self.fetch(files)
            made.append(len(self.dispatched))
            self.work()
        return made

    def refuse_archives(self):
        """From here the catalog wants its files archived and the archive takes none, so sources stay."""
        Catalog.objects.update(archive_source_files=True)
        self.enterContext(patch.object(type(storage), "archive_raw", side_effect=OSError("archive full")))

    def sweeps(self, times=6):
        return [self.sweep() for _ in range(times)]

    def held(self):
        return {Path(key).stem.split("--")[-1] for key in storage.sources.list_keys("test-org") if key.endswith(".nc")}

    def served(self):
        """{(variable, lead hour): the one value its COG holds}."""
        found = {}
        for asset in Asset.objects.select_related("variable", "item"):
            with storage.assets.open_raster(asset.href) as cog:
                self.assertEqual(tuple(cog.bounds), (29.0, -2.0, 35.0, 6.0))
                (value,) = np.unique(cog.read(1))
            self.assertEqual(asset.item.reference_time, RUN)
            found[(asset.variable.slug, int((asset.item.time - RUN).total_seconds() // 3600))] = float(value)
        return found

    def statuses(self):
        return set(FileIngestion.objects.values_list("status", flat=True))


class TwoFilesInOneItemTests(OneFilePerVariableFixture):
    WHOLE = {("t", 6): 6, ("rain", 6): 600}

    def setUp(self):
        super().setUp()
        self.files = {"a": netcdf("t", leads=[6]), "b": netcdf("rain", leads=[6])}

    def ingest(self):
        self.fetch(self.files)
        self.work()
        self.assertEqual((self.served(), Item.objects.count(), self.statuses()), (self.WHOLE, 1, {"completed"}))

    def test_the_sweep_leaves_them_while_the_archive_refuses_their_sources(self):
        self.refuse_archives()
        self.ingest()
        self.assertEqual(self.held(), {"a", "b"})

        self.assertEqual(self.sweeps(), [0] * 6)

    def test_fetched_again_unchanged_neither_is_ingested(self):
        self.ingest()

        self.assertEqual(self.rounds(self.files), [0, 0, 0])
        self.assertEqual(self.held(), set())
        run = RunIngestion.objects.get()
        self.assertEqual((run.status, run.revision), ("closed", 0))

    def test_the_one_whose_assets_are_gone_is_ingested_again_and_the_other_is_not(self):
        self.refuse_archives()
        self.ingest()
        Asset.objects.filter(variable__slug="t").delete()

        self.assertEqual(self.sweeps(3), [1, 0, 0])

        self.assertEqual(self.served(), self.WHOLE)

    def test_the_last_writer_whose_assets_are_gone_is_ingested_again(self):
        """The Item names it and lives on, but holds nothing of it."""
        self.ingest()
        Asset.objects.filter(variable__slug="rain").delete()

        self.assertEqual(self.rounds(self.files), [1, 0, 0])

        self.assertEqual(self.served(), self.WHOLE)

    def test_the_sweep_ingests_both_again_when_their_item_is_gone(self):
        self.refuse_archives()
        self.ingest()
        Item.objects.all().delete()

        self.assertEqual(self.sweeps(3), [2, 0, 0])

        self.assertEqual(self.served(), self.WHOLE)

    def test_fetched_again_both_are_ingested_when_their_item_is_gone(self):
        self.ingest()
        Item.objects.all().delete()

        self.assertEqual(self.rounds(self.files), [2, 0, 0])

        self.assertEqual(self.served(), self.WHOLE)

    def test_an_admin_deleting_the_item_brings_both_back(self):
        """Even when each has other data left, which alone says that neither is lost (ADR 0053)."""
        from georiva.core.item_deletion import delete, items_of

        self.files = {"a": netcdf("t", leads=[6, 12]), "b": netcdf("rain", leads=[6, 12])}
        whole = {("t", 6): 6, ("rain", 6): 600, ("t", 12): 12, ("rain", 12): 1200}
        self.refuse_archives()
        self.fetch(self.files)
        self.work()
        self.assertEqual(self.served(), whole)

        delete(self.collection, items_of(self.collection, item_ids=[Item.objects.earliest("time").pk]))

        self.assertEqual(self.sweeps(3), [2, 0, 0])
        self.assertEqual(self.served(), whole)

    def test_files_ingested_before_what_they_wrote_was_recorded(self):
        self.refuse_archives()
        self.ingest()
        for log in FileIngestion.objects.all():
            log.written.all().delete()

        self.assertEqual(self.sweeps(3), [0, 0, 0])
        Item.objects.all().delete()
        self.assertEqual(self.sweeps(3), [2, 0, 0])

        self.assertEqual(self.served(), self.WHOLE)


class FilesAtInterleavedTimesTests(OneFilePerVariableFixture):
    """Two files of one variable, whose times lie between each other's."""

    WHOLE = {("t", 6): 6, ("t", 12): 12, ("t", 18): 18, ("t", 24): 24}

    def setUp(self):
        super().setUp()
        self.files = {"a": netcdf("t", leads=[6, 18]), "b": netcdf("t", leads=[12, 24])}

    def ingest(self):
        self.refuse_archives()
        self.fetch(self.files)
        self.work()
        self.assertEqual((self.served(), self.statuses()), (self.WHOLE, {"completed"}))

    def test_the_one_whose_items_are_gone_is_ingested_again_and_the_other_is_not(self):
        self.ingest()
        Item.objects.filter(time__in=[at(6), at(18)]).delete()

        self.assertEqual(self.sweeps(3), [1, 0, 0])

        self.assertEqual(self.served(), self.WHOLE)

    def log(self, name):
        return FileIngestion.objects.get(file_path=self.key(name))

    def leads(self, name):
        """The lead hours at which the file's data is in the catalog."""
        times = self.log(name).live_items().values_list("time", flat=True)
        return sorted(int((time - RUN).total_seconds() // 3600) for time in times)

    def test_each_file_has_the_times_it_wrote(self):
        self.ingest()

        self.assertEqual((self.leads("a"), self.leads("b")), ([6, 18], [12, 24]))

    def test_each_variable_is_looked_for_at_its_own_times(self):
        """``t`` at 6 and ``rain`` at 12 from one file, the other way round from the other."""
        self.files = {"a": netcdf("t", "rain", leads=[6, 12]), "b": netcdf("t", "rain", leads=[6, 12])}
        self.WHOLE = {("t", 6): 6, ("rain", 6): 600, ("t", 12): 12, ("rain", 12): 1200}
        self.ingest()
        t, rain = self.variable.pk, Variable.objects.get(slug="rain").pk
        self.log("a").record_written({t: {at(6)}, rain: {at(12)}}, whole=True)
        self.log("b").record_written({t: {at(12)}, rain: {at(6)}}, whole=True)

        Asset.objects.filter(variable=t, item__time=at(6)).delete()
        Asset.objects.filter(variable=rain, item__time=at(12)).delete()

        self.assertEqual((self.log("a").lost_its_data, self.log("b").lost_its_data), (True, False))

    def test_one_overwritten_by_a_later_file_has_not_lost_its_data(self):
        self.ingest()
        self.fetch({"c": netcdf("t", leads=[6, 18], plus=1)})
        self.work()

        self.assertEqual(self.sweeps(3), [0, 0, 0])
        self.assertEqual(self.served(), {**self.WHOLE, ("t", 6): 7, ("t", 18): 19})
        self.assertEqual((self.leads("a"), self.leads("c")), ([6, 18], [6, 18]))

    def test_one_that_now_holds_fewer_times_is_judged_by_those(self):
        self.fetch(self.files)
        self.work()
        fewer = {"a": netcdf("t", leads=[6], plus=1)}
        self.fetch(fewer)
        self.work()
        self.assertEqual(self.leads("a"), [6])

        Item.objects.filter(time=at(6)).delete()

        self.assertEqual(self.rounds(fewer), [1, 0, 0])
        self.assertEqual(self.served(), {**self.WHOLE, ("t", 6): 7})

    def test_an_admin_deleting_an_item_brings_back_only_the_file_that_wrote_it(self):
        from georiva.core.item_deletion import delete, items_of

        self.ingest()

        delete(self.collection, items_of(self.collection, item_ids=[Item.objects.get(time=at(12)).pk]))

        self.assertEqual((self.log("a").force_reingest, self.log("b").force_reingest), (False, True))
        self.assertEqual(self.sweeps(3), [1, 0, 0])
        self.assertEqual(self.served(), self.WHOLE)

    def test_files_ingested_before_their_times_were_recorded_are_judged_by_their_range(self):
        self.ingest()
        WrittenVariable.objects.update(times=None)
        self.assertEqual(self.sweeps(3), [0, 0, 0])

        Item.objects.filter(time__in=[at(6), at(18)]).delete()
        self.assertEqual(self.sweeps(3), [0, 0, 0])

        Item.objects.all().delete()
        self.assertEqual(self.sweeps(3), [2, 0, 0])
        self.assertEqual(self.served(), self.WHOLE)

    def test_an_attempt_that_wrote_part_of_such_a_file_adds_to_its_range(self):
        self.ingest()
        WrittenVariable.objects.update(times=None)

        self.log("a").record_written({self.variable.pk: {at(18)}}, whole=False)

        Item.objects.filter(time__in=[at(18)]).delete()
        self.assertEqual(self.leads("a"), [6, 12])  # any time of its range may be its own
        self.log("a").record_written({self.variable.pk: {at(24)}}, whole=False)
        self.assertEqual(self.leads("a"), [6, 12, 24])

        self.log("a").record_written({self.variable.pk: {at(6)}}, whole=True)
        self.assertEqual(self.leads("a"), [6])

    def test_what_each_attempt_at_a_partly_ingested_file_wrote_is_its_data(self):
        """Another file has filled the same Items since, so none of them names it."""
        self.refuse_archives()
        with self.losing(at(18)):
            self.fetch({"a": self.files["a"]})
            self.work()
        with self.losing(at(6)):
            self.assertEqual(self.sweep(), 1)
        self.assertEqual(self.log("a").status, "failed")
        self.fetch({"c": netcdf("rain", leads=[6, 18])})
        self.work()

        self.assertEqual(self.leads("a"), [6, 18])
        self.assertEqual(self.leads("c"), [6, 18])

    def losing(self, moment):
        """Writing any variable fails at ``moment``."""
        write = AssetHandler.process_variable

        def unless_then(handler, *, timestamp, **kwargs):
            if timestamp == moment:
                raise OSError("no space")
            return write(handler, timestamp=timestamp, **kwargs)

        return patch.object(AssetHandler, "process_variable", unless_then)


class AFileWithNothingToWriteTests(OneFilePerVariableFixture):
    """The running total's step 0, sent alone: there is no such step (ADR 0051)."""

    def setUp(self):
        super().setUp()
        self.files = {"start": netcdf("rain", leads=[0]), "b": netcdf("rain", leads=[6])}

    def ingest(self):
        self.fetch(self.files)
        self.work()
        self.assertEqual((self.served(), self.statuses()), ({("rain", 6): 600}, {"completed"}))
        self.assertRunClosedOnce()

    def assertRunClosedOnce(self):
        run = RunIngestion.objects.get()
        self.assertEqual((run.status, run.revision, run.file_count), ("closed", 0, 2))

    def test_the_sweep_leaves_it_while_the_archive_refuses_its_source(self):
        self.refuse_archives()
        self.ingest()

        self.assertEqual(self.sweeps(), [0] * 6)
        self.assertRunClosedOnce()

    def test_fetched_again_unchanged_it_is_not_ingested(self):
        self.ingest()

        self.assertEqual(self.rounds(self.files), [0, 0, 0])
        self.assertEqual(self.held(), set())
        self.assertRunClosedOnce()

    def test_a_correction_that_does_hold_a_step_is_ingested(self):
        self.ingest()

        self.fetch({**self.files, "start": netcdf("rain", leads=[3])})
        self.work()

        self.assertEqual(self.served(), {("rain", 3): 300, ("rain", 6): 600})


class WhatTheScanCostsTests(OneFilePerVariableFixture):
    def test_one_query_for_each_completed_file_still_stored(self):
        """Their records are read together, and only a completed file is asked whether its data is there."""
        self.refuse_archives()
        self.fetch({"t": netcdf("t", leads=[6])})
        self.work()
        ingested = FileIngestion.objects.get()
        for n in range(20):
            key = self.key(f"copy{n}")
            storage.sources.save(key, b"stored")
            copy = FileIngestion.objects.create(
                bucket=BucketType.SOURCES,
                file_path=key,
                status=FileIngestion.Status.COMPLETED,
                items_created=1,
                reference_time=RUN,
                valid_time_start=ingested.valid_time_start,
                valid_time_end=ingested.valid_time_end,
            )
            copy.record_written({self.variable.pk: {at(6)}}, whole=True)

        with self.assertNumQueries(2 + 21):  # the records, what they wrote, and each file
            self.assertEqual(find_unprocessed(), [])


class CleaningUpOrphansTests(OneFilePerVariableFixture):
    def test_a_record_whose_data_another_file_shares_is_no_orphan(self):
        self.fetch({"a": netcdf("t", leads=[6]), "b": netcdf("rain", leads=[6]), "start": netcdf("rain", leads=[0])})
        self.work()
        Asset.objects.filter(variable__slug="rain").delete()

        call_command("cleanup_ingestion_orphans", stdout=StringIO())

        left = {Path(path).stem.split("--")[-1] for path in FileIngestion.objects.values_list("file_path", flat=True)}
        self.assertEqual(left, {"a", "start"})
