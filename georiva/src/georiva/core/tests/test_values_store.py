"""Reading a Store asset through the values module (ADR 0046 §10, §12; ADR 0044 §9, §11).

A Store asset's href is a whole Icechunk repository; which field it means is
its item's reference time and valid time and an array's path in the store.
These tests build a small forecast-shaped repository on local disk and read it
through a session, as a batch reads a harvested store.

The one thing stood in for is where a store's address is opened: an Upstream
store is reached over HTTP, and here the address leads to the repository on
disk instead. Nothing reaches a network.
"""

import os
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from unittest import mock

import icechunk
import numpy as np
import xarray as xr
import zarr
from affine import Affine
from django.test import SimpleTestCase, TestCase

from georiva.core import values
from georiva.core.models import Asset, Variable
from georiva.core.models.variable import VectorComponents
from georiva.harvest import upstream
from georiva.harvest.models import HarvestFeed
from georiva.harvest.testing import LocalStore, StoreArray, StoreVariable, StoreVector
from georiva.harvest.upstream import read_store_arrays
from georiva.organisations.testing import make_organisation

STORE = "https://dynamical-noaa-gfs.s3.us-west-2.amazonaws.com/noaa-gfs-forecast-virtual/v0.1.0.icechunk"
ARRAY = "temperature_2m"

RUNS = [datetime(2026, 3, 22, 12, tzinfo=UTC), datetime(2026, 3, 23, 0, tzinfo=UTC)]
LEADS = [timedelta(hours=0), timedelta(hours=6), timedelta(hours=12)]
#: Cell centres on a 10° grid: 0…80°E, 20°S…20°N. Latitudes are written south
#: first, as many stores keep them; a read is north-up all the same.
LATITUDES = [-15.0, -5.0, 5.0, 15.0]
LONGITUDES = [5.0, 15.0, 25.0, 35.0, 45.0, 55.0, 65.0, 75.0]
NORTH_UP = Affine(10.0, 0.0, 0.0, 0.0, -10.0, 20.0)


def expected(run: int, step: int, *, edition: float = 0.0) -> np.ndarray:
    """The field of one run and step, row 0 north: every cell a different value."""
    return (1000.0 * edition + 100.0 * run + 10.0 * step + np.arange(32.0).reshape(4, 8)).astype(np.float32)


class ReadsALocalStore:
    """A forecast store on local disk, opened at :data:`STORE` — built by the shared helper."""

    build = True

    def setUp(self):
        super().setUp()
        self.store = LocalStore(
            self, href=STORE, runs=RUNS, leads=LEADS, arrays=[StoreArray(ARRAY, values=expected)], build=self.build
        )

    def at(self, run: int, step: int, *, places=None) -> values.StoreSlice:
        return self.store.at(ARRAY, run, step, places=places)


class AStoresAddressTests(SimpleTestCase):
    """How a store's address is reached: plain HTTP only where the caller says it may be (ADR 0042 §9)."""

    def test_a_plain_http_address_is_refused_unless_plain_http_is_allowed(self):
        from georiva.core.values.store import StoreAddressRefused, repository_storage

        with mock.patch.object(icechunk, "http_storage") as opened:
            with self.assertRaises(StoreAddressRefused):
                repository_storage("http://stores.example.org/gfs.icechunk")
            with self.assertRaises(StoreAddressRefused):
                repository_storage("HTTP://stores.example.org/gfs.icechunk")
        opened.assert_not_called()

    def test_a_plain_http_address_is_opened_over_plain_http_where_allowed(self):
        from georiva.core.values.store import repository_storage

        with mock.patch.object(icechunk, "http_storage") as opened:
            repository_storage("http://stores.example.org/gfs.icechunk", allow_http=True)
        self.assertEqual(opened.call_args.kwargs["opts"]["allow_http"], "true")

    def test_an_https_address_never_allows_plain_http(self):
        from georiva.core.values.store import repository_storage

        with mock.patch.object(icechunk, "http_storage") as opened:
            repository_storage(STORE, allow_http=True)
        self.assertNotIn("allow_http", opened.call_args.kwargs["opts"])

    def test_an_address_published_with_a_closing_slash_is_opened_without_it(self):
        # dynamical.org publishes some stores' addresses so (#825); Icechunk finds no repository there.
        from georiva.core.values.store import repository_storage

        with mock.patch.object(icechunk, "http_storage") as opened:
            repository_storage(f"{STORE}/")
        self.assertEqual(opened.call_args.args, (STORE.rstrip("/"),))


class StoreReadTests(ReadsALocalStore, SimpleTestCase):
    def test_a_whole_field_is_read_north_up_float32_and_placed_by_the_stores_own_grid(self):
        with values.session() as s:
            field = s.field(self.at(1, 2))

        self.assertEqual(field.data.dtype, np.float32)
        np.testing.assert_array_equal(field.data, expected(1, 2))
        self.assertEqual(field.transform, NORTH_UP)
        self.assertEqual(field.crs, "EPSG:4326")

    def test_a_window_is_the_cells_under_a_wgs84_box(self):
        with values.session() as s:
            part = s.window(self.at(0, 1), (10.0, -10.0, 30.0, 10.0))

        np.testing.assert_array_equal(part.data, expected(0, 1)[1:3, 1:3])
        self.assertEqual(part.bounds, (10.0, -10.0, 30.0, 10.0))

    def test_a_point_series_reads_each_step_in_the_order_given(self):
        steps = [self.at(1, 2), self.at(1, 0), self.at(1, 1)]

        with values.session() as s:
            series = s.point_series(steps, 25.0, 5.0)  # north-up row 1, column 2

        self.assertEqual(series, [float(expected(1, step)[1, 2]) for step in (2, 0, 1)])

    def test_a_store_is_opened_once_per_session_however_many_fields_are_read(self):
        with mock.patch.object(upstream, "open_repository", wraps=upstream.open_repository) as opening:
            with values.session() as s:
                s.field(self.at(0, 0))
                s.window(self.at(0, 0), (0.0, 0.0, 40.0, 20.0))
                s.point_series([self.at(run, step) for run in range(2) for step in range(3)], 5.0, -15.0)
                self.assertEqual(s.open_stores, 1)

        self.assertEqual(opening.call_count, 1)

    def test_a_long_session_holds_only_its_most_recent_fields(self):
        # A batch over a whole forecast (a Forti build reads hundreds of global
        # fields through one session) must not hold every field it decoded.
        every = [self.at(run, step) for run in range(2) for step in range(3)]
        with mock.patch.object(values.store, "HELD_FIELDS", 2), values.session() as s:
            for wanted in every:
                s.window(wanted, (0.0, 0.0, 40.0, 20.0))
                self.assertLessEqual(s.held_fields, 2)
            later = s.field(every[0])

        np.testing.assert_array_equal(later.data, expected(0, 0))

    def test_a_series_holds_none_of_the_fields_it_reads(self):
        # Each is a whole map, read for one value of it and not again.
        area = {"type": "Polygon", "coordinates": [[[0, 0], [40, 0], [40, 20], [0, 20], [0, 0]]]}
        steps = [self.at(run, step) for run in range(2) for step in range(3)]
        with values.session() as s:
            s.point_series(steps, 25.0, 5.0)
            self.assertEqual(s.held_fields, 0)
            s.area_series(steps, area, "max")
            self.assertEqual(s.held_fields, 0)

    def test_a_series_reads_a_field_already_held_without_decoding_it_again(self):
        decode = values.store._OpenStore.field
        with mock.patch.object(values.store._OpenStore, "field", autospec=True, wraps=decode) as decoding:
            with values.session() as s:
                s.field(self.at(0, 1))
                s.point_series([self.at(0, 1)], 5.0, -15.0)

        self.assertEqual(decoding.call_count, 1)

    def test_a_held_field_is_float32_whatever_the_store_keeps(self):
        # The local store's arrays are float64, as AIFS's are: held so, each
        # field would cost twice what the values a session returns need.
        with values.session() as s:
            s.field(self.at(0, 0))
            self.assertEqual(s.held_field_bytes, 4 * len(LATITUDES) * len(LONGITUDES))

    def test_a_field_read_again_soon_is_decoded_once(self):
        decode = values.store._OpenStore.field
        with mock.patch.object(values.store._OpenStore, "field", autospec=True, wraps=decode) as decoding:
            with values.session() as s:
                s.point(self.at(0, 1), 5.0, -15.0)
                s.window(self.at(0, 1), (0.0, 0.0, 40.0, 20.0))
                s.field(self.at(0, 1))

        self.assertEqual(decoding.call_count, 1)

    def test_each_session_opens_the_store_again(self):
        with mock.patch.object(upstream, "open_repository", wraps=upstream.open_repository) as opening:
            values.field(self.at(0, 0))
            values.field(self.at(0, 0))

        self.assertEqual(opening.call_count, 2)

    def test_a_commit_during_a_session_is_not_seen_by_it_and_is_seen_by_the_next(self):
        def rewrite(store):
            zarr.open_array(store, path=ARRAY, mode="r+")[1, 1] = np.flipud(expected(1, 1, edition=1))

        with values.session() as s:
            s.field(self.at(1, 0))  # the store is open, at the snapshot before the commit
            self.store.commit(rewrite)
            during = s.field(self.at(1, 1))

        np.testing.assert_array_equal(during.data, expected(1, 1))
        np.testing.assert_array_equal(values.field(self.at(1, 1)).data, expected(1, 1, edition=1))

    def test_nothing_stays_open_after_the_session_ends(self):
        with values.session() as s:
            s.field(self.at(0, 0))

        self.assertEqual(s.open_stores, 0)
        with self.assertRaises(values.SessionClosed):
            s.field(self.at(0, 0))

    def test_a_session_counts_the_bytes_its_store_reads_fetched_and_how_many_reads(self):
        with values.session() as s:
            self.assertEqual(s.fetched, values.Fetched(bytes=0, reads=0))
            s.field(self.at(0, 0))
            first = s.fetched
            s.point(self.at(0, 0), 5.0, -15.0)  # held: decoded once, fetched once
            held = s.fetched
            s.field(self.at(1, 2))
            more = s.fetched

        self.assertGreater(first.reads, 0)
        self.assertGreater(first.bytes, 0)
        self.assertEqual(held, first)
        self.assertGreater(more.bytes, first.bytes)
        self.assertGreater(more.reads, first.reads)

    def test_each_session_counts_only_its_own_reads(self):
        values.field(self.at(0, 0))
        with values.session() as s:
            self.assertEqual(s.fetched.bytes, 0)

    def test_a_step_the_store_does_not_hold_is_an_error_not_a_field_of_gaps(self):
        def allocate_a_run_ahead(store):
            zarr.open_array(store, path=ARRAY, mode="r+").resize((3, 3, 4, 8))
            init_time = zarr.open_array(store, path="init_time", mode="r+")
            init_time.resize((3,))
            init_time[2] = int((RUNS[1] + timedelta(hours=12)).timestamp())

        self.store.commit(allocate_a_run_ahead)
        run = RUNS[1] + timedelta(hours=12)

        with self.assertRaises(values.StepNotHeld):
            values.field(values.StoreSlice(STORE, ARRAY, run, run))


#: A field as whole numbers of a hundredth of a degree from 273.15 K, its first cell missing — how xarray
#: writes a packed array — and what each cell means.
PACKED = {"scale_factor": 0.01, "add_offset": 273.15, "_FillValue": -32768}


def stored_numbers(*cells, dtype="i2", rest=1500) -> np.ndarray:
    """A field as its array stores it, north-up: `cells` along its first row, `rest` everywhere else."""
    numbers = np.full((4, 8), rest, dtype=dtype)
    numbers[0, : len(cells)] = cells
    return numbers


class PackedStoreTests(ReadsALocalStore, SimpleTestCase):
    """An array's CF attributes say what its stored numbers mean: which are missing, and how the rest are packed."""

    def write(self, numbers, attributes, *, name="packed"):
        def build(store):
            array = zarr.create_array(
                store,
                name=name,
                shape=(2, 3, 4, 8),
                chunks=(1, 1, 4, 8),
                dtype=numbers.dtype,
                dimension_names=["init_time", "lead_time", "latitude", "longitude"],
                attributes=attributes,
            )
            array[0, 0] = np.flipud(numbers)  # south first, as the store keeps its latitudes

        self.store.commit(build)

    def read(self, name="packed"):
        with values.session() as s:
            return s.field(self.store.at(name, 0, 0)).data

    def first_row(self, numbers, attributes):
        self.write(numbers, attributes)
        return self.read()[0, :4].tolist()

    def test_a_packed_field_is_read_as_its_real_values_and_its_missing_cells_as_gaps(self):
        self.write(stored_numbers(-32768, 1500, 0), PACKED)

        data = self.read()

        self.assertEqual(data.dtype, np.float32)
        np.testing.assert_allclose(data[0, :3], [np.nan, 288.15, 273.15], rtol=1e-6)
        with values.session() as s:
            self.assertAlmostEqual(s.point(self.store.at("packed", 0, 0), 25.0, -5.0), 288.15, places=4)
            self.assertTrue(np.isnan(s.point(self.store.at("packed", 0, 0), 5.0, 15.0)))

    def test_it_reads_as_xarray_reads_the_same_store(self):
        self.write(stored_numbers(-32768, 1500, -7), PACKED)

        with xr.open_zarr(self.store.repository.readonly_session("main").store, consolidated=False) as ds:
            truth = np.flipud(ds["packed"].values[0, 0])

        np.testing.assert_allclose(self.read(), truth, rtol=1e-6)

    def test_a_fill_value_and_a_missing_value_both_mark_missing_cells(self):
        row = self.first_row(stored_numbers(-32768, -1, 10, 20), {**PACKED, "missing_value": -1})

        np.testing.assert_allclose(row, [np.nan, np.nan, 273.25, 273.35], rtol=1e-6)

    def test_a_field_of_real_numbers_has_its_missing_cells_as_gaps_too(self):
        # A fraction float32 cannot hold exactly still matches the cells written with it.
        row = self.first_row(
            stored_numbers(-9999.9, 1e20, 280.5, rest=281, dtype="f4"), {"_FillValue": -9999.9, "missing_value": [1e20]}
        )

        np.testing.assert_array_equal(row, [np.nan, np.nan, 280.5, 281.0])

    def test_a_fill_value_as_xarray_writes_one_for_real_numbers_is_understood(self):
        import base64
        import struct

        encoded = base64.b64encode(struct.pack("<d", -9999.0)).decode()

        row = self.first_row(stored_numbers(-9999.0, 280.5, rest=281, dtype="f4"), {"_FillValue": encoded})

        np.testing.assert_array_equal(row, [np.nan, 280.5, 281.0, 281.0])

    def test_a_missing_value_that_is_no_number_marks_nothing(self):
        row = self.first_row(stored_numbers(1, 2, 3, 4), {"missing_value": "none"})

        self.assertEqual(row, [1.0, 2.0, 3.0, 4.0])

    def test_whole_numbers_said_to_be_unsigned_are_read_so(self):
        # A NetCDF that has no unsigned type says so beside the numbers: -2 is 65534.
        row = self.first_row(
            stored_numbers(-1, -2, 10, 20), {"_Unsigned": "true", "_FillValue": -1, "scale_factor": 0.5}
        )

        self.assertEqual(row[1:], [32767.0, 5.0, 10.0])
        self.assertTrue(np.isnan(row[0]))

    def test_a_field_whose_packing_is_no_number_is_refused_not_read_raw(self):
        self.write(stored_numbers(1), {"scale_factor": "a tenth"})

        with self.assertRaisesRegex(values.StoreUnreadable, "packed"):
            self.read()

    def test_packed_latitudes_and_longitudes_place_a_map_by_their_real_values(self):
        def pack(scale):
            def build(store):
                for name, real in (("latitude", self.store.latitudes), ("longitude", self.store.longitudes)):
                    zarr.create_array(
                        store,
                        name=name,
                        shape=(len(real),),
                        dtype="i4",
                        dimension_names=[name],
                        attributes={"scale_factor": scale, "add_offset": 1.0, "units": "degrees"},
                        overwrite=True,
                    )[:] = np.round((np.array(real) - 1) / scale)

            return build

        # Read raw, the first would be placed at twice its degrees and the second off the globe.
        for scale in (0.5, 0.01):
            with self.subTest(scale):
                self.store.commit(pack(scale))
                array = self.store.arrays[0].path

                np.testing.assert_allclose(values.field(self.store.at(array, 0, 0)).bounds, (0, -20, 80, 20))
                self.assertEqual(read_store_arrays(self.store.storage)[array].why_misplaced, "")

    def test_a_vector_is_computed_from_the_real_values_of_its_parts(self):
        self.write(stored_numbers(-32768, rest=30), {"scale_factor": 0.1, "_FillValue": -32768}, name="u")
        self.write(stored_numbers(0, 0, rest=-60), {"scale_factor": 0.1, "add_offset": 10.0}, name="v")
        vector = VectorComponents("u", "v", Variable.TransformType.VECTOR_MAGNITUDE)

        with values.session() as s:
            speed = s.field(replace(self.store.at("", 0, 0), vector=vector)).data

        # u = 3 and v = 4 but in the first row's second cell, where v = 10; u is missing in its first.
        np.testing.assert_allclose(speed[0, :3], [np.nan, np.hypot(3, 10), 5.0], rtol=1e-6)


class ShardedStoreTests(ReadsALocalStore, SimpleTestCase):
    """A store may keep several maps in one file, a shard (#1077)."""

    def write(self, shards):
        def build(store):
            array = zarr.create_array(
                store,
                name="sharded",
                shape=(2, 3, 4, 8),
                chunks=(1, 1, 4, 8),
                shards=shards,
                dtype="f4",
                dimension_names=["init_time", "lead_time", "latitude", "longitude"],
            )
            array[1] = np.stack([np.flipud(expected(1, step)) for step in range(3)])

        self.store.commit(build)

    def test_a_shard_of_several_steps_is_a_misdescribed_store_not_a_step_not_held(self):
        self.write(shards=(1, 3, 4, 8))

        with values.session() as s:
            for step in range(3):
                with self.assertRaisesRegex(values.StoreUnreadable, "one map per time step") as raised:
                    s.field(self.store.at("sharded", 1, step))
                self.assertNotIsInstance(raised.exception, values.StepNotHeld)

    def test_a_shard_of_one_step_is_read(self):
        self.write(shards=(1, 1, 4, 8))

        with values.session() as s:
            np.testing.assert_array_equal(s.field(self.store.at("sharded", 1, 2)).data, expected(1, 2))


class OnlyPinnedPlacesAreFollowedTests(ReadsALocalStore, SimpleTestCase):
    """A virtual store keeps a step's data in its producer's files, and its own
    configuration says where those are and how to reach them (ADR 0044 §11)."""

    build = False  # its configuration names the producer's place before anything is written

    def setUp(self):
        super().setUp()
        folder = self.store.folder
        self.data_prefix = f"file://{folder}/producer/"
        os.makedirs(os.path.join(folder, "producer"))
        raw = os.path.join(folder, "producer", "field.bin")
        np.flipud(expected(0, 2)).astype("f8").tofile(raw)
        self.store.config.set_virtual_chunk_container(
            icechunk.VirtualChunkContainer(self.data_prefix, icechunk.local_filesystem_store(self.data_prefix[7:]))
        )

        def build(store):
            self.store.write_forecast(store)
            store.set_virtual_ref(f"{ARRAY}/c/0/2/0/0", f"file://{raw}", offset=0, length=256)

        self.store.commit(build)

    def test_data_in_a_place_the_feed_did_not_pin_fails_to_read_and_the_error_names_it(self):
        with self.assertRaises(values.StoreDataNotPinned) as refused:
            values.field(self.at(0, 2, places={"s3://noaa-gfs-bdp-pds/": "us-east-1"}))

        self.assertTrue(refused.exception.place.startswith(self.data_prefix), refused.exception.place)
        self.assertIn(self.data_prefix, str(refused.exception))

    def test_with_nothing_pinned_the_stores_own_places_are_not_followed(self):
        with self.assertRaises(values.StoreDataNotPinned):
            values.field(self.at(0, 2))

    def test_the_fields_kept_in_the_store_itself_still_read(self):
        np.testing.assert_array_equal(values.field(self.at(0, 1)).data, expected(0, 1))


class StoreAssetRowTests(ReadsALocalStore, TestCase):
    """A Store asset row is read as the field its item and array name, with its feed's pins."""

    PINS = {"s3://noaa-gfs-bdp-pds/": "us-east-1"}

    def setUp(self):
        super().setUp()
        harvested = self.store.harvest(
            make_organisation(),
            variables={ARRAY: StoreVariable("temperature-2m", name="T2m", source_unit="K")},
            pins=self.PINS,
        )
        self.feed = harvested.feed
        self.asset = Asset.objects.get(item__time=RUNS[1] + LEADS[1], item__reference_time=RUNS[1])

    def test_the_rows_field_is_read_following_only_its_feeds_pins(self):
        with mock.patch.object(upstream, "open_repository", wraps=upstream.open_repository) as opening:
            field = values.field(Asset.objects.get(pk=self.asset.pk))

        np.testing.assert_array_equal(field.data, expected(1, 1))
        self.assertEqual(opening.call_args.args[1], self.PINS)

    def test_the_row_is_opened_without_plain_http_unless_its_feed_allows_it(self):
        values.field(Asset.objects.get(pk=self.asset.pk))
        self.assertFalse(self.store.opened_allowing_http)

        HarvestFeed.objects.filter(pk=self.feed.pk).update(allow_http=True)
        values.field(Asset.objects.get(pk=self.asset.pk))
        self.assertTrue(self.store.opened_allowing_http)

    def test_a_row_whose_feed_is_gone_follows_its_data_nowhere(self):
        # Provenance outlives its feed, and then names one that is not there.
        Asset.objects.filter(pk=self.asset.pk).update(harvested_by_id=self.feed.pk + 1000)

        with mock.patch.object(upstream, "open_repository", wraps=upstream.open_repository) as opening:
            values.field(Asset.objects.get(pk=self.asset.pk))

        self.assertEqual(opening.call_args.args[1], {})


#: A wind field's eastward and northward parts, every cell its own pair (ADR 0048).
U, V = "wind_u_10m", "wind_v_10m"


def eastward(run: int, step: int) -> np.ndarray:
    return np.full((4, 8), 3.0 + run, dtype=np.float32)


def northward(run: int, step: int) -> np.ndarray:
    return np.full((4, 8), 4.0 + step, dtype=np.float32)


class VectorStoreAssetTests(TestCase):
    """A vector Variable over a store's u and v is computed when it is read (ADR 0048)."""

    def setUp(self):
        super().setUp()
        self.store = LocalStore(
            self,
            href=STORE,
            runs=RUNS,
            leads=LEADS,
            arrays=[StoreArray(U, values=eastward), StoreArray(V, values=northward)],
        )
        self.harvested = self.store.harvest(
            make_organisation(),
            variables={
                U: StoreVariable("wind-u-10m", source_unit="m/s"),
                V: StoreVariable("wind-v-10m", source_unit="m/s"),
            },
            vectors=[
                StoreVector("wind-speed-10m", U, V, Variable.TransformType.VECTOR_MAGNITUDE, source_unit="m/s"),
                StoreVector("wind-direction-10m", U, V, Variable.TransformType.VECTOR_DIRECTION, source_unit="°"),
            ],
        )

    def asset(self, slug: str, run: int = 0, step: int = 0) -> Asset:
        # With its item and Variable, as a series' rows are read: its reads run in threads of their own.
        return Asset.objects.select_related("item", "variable").get(
            variable__slug=slug, item__reference_time=RUNS[run], item__time=RUNS[run] + LEADS[step]
        )

    def test_speed_is_the_length_of_u_and_v_at_every_cell(self):
        # u = 3, v = 4 at run 0, step 0: a 3-4-5 triangle.
        field = values.field(self.asset("wind-speed-10m"))

        np.testing.assert_allclose(field.data, np.full((4, 8), 5.0))
        self.assertEqual(field.data.dtype, np.float32)
        self.assertEqual(field.transform, NORTH_UP)

    def test_direction_is_the_bearing_the_wind_blows_from(self):
        # u = 3, v = 4 blows towards the north-north-east, so from about 216.87°.
        point = values.point(self.asset("wind-direction-10m"), 25.0, 0.0)

        self.assertAlmostEqual(point, 216.8699, places=3)

    def test_each_step_combines_its_own_u_and_v(self):
        # Run 1, step 2: u = 4, v = 6.
        with values.session() as s:
            series = s.point_series([self.asset("wind-speed-10m", run, step) for run, step in [(0, 0), (1, 2)]], 5, 5)
            self.assertEqual(s.held_fields, 0)  # nor the u and v it combined

        np.testing.assert_allclose(series, [5.0, np.hypot(4.0, 6.0)], rtol=1e-6)

    def test_speed_converts_to_the_unit_asked_for_like_any_value(self):
        point = values.point(self.asset("wind-speed-10m"), 25.0, 0.0, in_unit="km/h")

        self.assertAlmostEqual(point, 18.0, places=4)

    def test_both_parts_are_read_from_one_opening_of_the_store(self):
        with mock.patch.object(upstream, "open_repository", wraps=upstream.open_repository) as opening:
            with values.session() as s:
                s.field(self.asset("wind-speed-10m"))
                s.field(self.asset("wind-direction-10m"))
                s.field(self.asset("wind-u-10m"))

        self.assertEqual(opening.call_count, 1)


#: The statistics a forecast of them keeps, one map of each per step (#830).
STATISTICS = ["mean", "p10", "p90"]


def by_statistic(run: int, step: int, at: dict) -> np.ndarray:
    """Each statistic's field its own: 1000 apart."""
    return expected(run, step, edition=at["statistic"])


class StoreSelectionTests(TestCase):
    """An array with an extra axis is read at the value its Store asset names of it (#830)."""

    def setUp(self):
        super().setUp()
        # The p90 of run 1 has not arrived at its last step.
        held = lambda run, step, at: not (run == 1 and step == 2 and at["statistic"] == 2)  # noqa: E731
        self.store = LocalStore(
            self,
            href=STORE,
            runs=RUNS,
            leads=LEADS,
            axes={"statistic": STATISTICS},
            arrays=[
                StoreArray(ARRAY, values=by_statistic, held=held, extra=("statistic",)),
                StoreArray(U, values=lambda r, s, at: eastward(r, s) * (at["statistic"] + 1), extra=("statistic",)),
                StoreArray(V, values=lambda r, s, at: northward(r, s) * (at["statistic"] + 1), extra=("statistic",)),
            ],
        )

    def at(self, value, run=1, step=1):
        return replace(self.store.at(ARRAY, run, step), selection=(("statistic", value),))

    def test_each_value_reads_its_own_field(self):
        with values.session() as s:
            np.testing.assert_array_equal(s.field(self.at("p90")).data, expected(1, 1, edition=2))
            np.testing.assert_array_equal(s.field(self.at("mean")).data, expected(1, 1, edition=0))

    def test_a_value_the_store_does_not_have_is_a_misdescribed_store_not_a_step_not_held(self):
        with values.session() as s, self.assertRaisesRegex(values.StoreUnreadable, "p95") as refused:
            s.field(self.at("p95"))
        self.assertNotIsInstance(refused.exception, values.StepNotHeld)

    def test_an_extra_axis_read_at_no_value_is_refused(self):
        with values.session() as s, self.assertRaisesRegex(values.StoreUnreadable, "statistic"):
            s.field(self.store.at(ARRAY, 1, 1))

    def test_a_value_not_held_at_a_step_is_that_step_not_held(self):
        with values.session() as s, self.assertRaises(values.StepNotHeld):
            s.field(self.at("p90", step=2))

    def test_harvested_rows_are_read_at_their_selection_and_a_vector_at_its_parts(self):
        organisation = make_organisation()
        self.store.harvest(
            organisation,
            variables={
                f'{ARRAY}{{"statistic":"p90"}}': StoreVariable("t2m-p90", selection={"statistic": "p90"}),
                f'{U}{{"statistic":"p10"}}': StoreVariable("u-p10", source_unit="m/s", selection={"statistic": "p10"}),
                f'{V}{{"statistic":"p10"}}': StoreVariable("v-p10", source_unit="m/s", selection={"statistic": "p10"}),
            },
            vectors=[
                StoreVector(
                    "speed-p10",
                    f'{U}{{"statistic":"p10"}}',
                    f'{V}{{"statistic":"p10"}}',
                    Variable.TransformType.VECTOR_MAGNITUDE,
                    source_unit="m/s",
                )
            ],
        )
        rows = Asset.objects.select_related("item", "variable").filter(item__reference_time=RUNS[0], item__time=RUNS[0])

        np.testing.assert_array_equal(values.field(rows.get(variable__slug="t2m-p90")).data, expected(0, 0, edition=2))
        # u = 3 × 2, v = 4 × 2 at p10: twice a 3-4-5 triangle.
        np.testing.assert_allclose(values.field(rows.get(variable__slug="speed-p10")).data, np.full((4, 8), 10.0))
