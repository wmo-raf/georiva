"""
The Upstream survey: what the Harvest Feed Wizard learns about an Upstream
before a feed exists (ADR 0042 §2, §9).

It reads through the Upstream catalog client and writes nothing: these are
`SimpleTestCase`s, which a database query would fail. The only fake is the
Upstream, and nothing reaches a network.
"""

from dataclasses import replace
from datetime import UTC, datetime

from django.test import SimpleTestCase

from georiva.harvest import background_survey
from georiva.harvest.survey import (
    Access,
    Format,
    Placement,
    Shape,
    StoreAxes,
    StoreShape,
    reason_for,
    survey_catalog,
    survey_collection,
)
from georiva.harvest.testing import FakeUpstream
from georiva.harvest.upstream import (
    STORE_TIMEOUT,
    AssetProbe,
    CubeArray,
    CubeDimension,
    StoreChunking,
    StoreFormat,
    UpstreamAsset,
    UpstreamCollection,
    UpstreamCube,
    UpstreamStatistics,
    UpstreamTimedOut,
    UpstreamUnreachable,
)

CATALOG = "https://stac.upstream.example/api"
OWN = "https://stac.upstream.example/chirps"
COG = "image/tiff; application=geotiff; profile=cloud-optimized"
BUCKET = "deafrica-input-datasets"
BUCKET_HOST = "deafrica-input-datasets.s3.af-south-1.amazonaws.com"
BROKEN = "upstream catalog did not answer JSON for …/collections"


def day(n: int) -> datetime:
    return datetime(2026, 3, n, tzinfo=UTC)


class SurveyMixin:
    def setUp(self):
        super().setUp()
        self.upstream = FakeUpstream("chirps", title="CHIRPS monthly rainfall")
        self.upstream.regions[BUCKET] = "af-south-1"

    def survey(self):
        return survey_collection(self.upstream, CATALOG, "chirps")

    def add_days(self, href_of, days=(1, 2, 3), key="rainfall", **asset):
        for n in days:
            self.upstream.add_item(day(n), {key: UpstreamAsset(href=href_of(n), media_type=COG, **asset)})


class CatalogSurveyTests(SurveyMixin, SimpleTestCase):
    def test_the_upstreams_collections_are_offered_with_their_titles(self):
        self.upstream.collections.append(UpstreamCollection(id="era5", title="ERA5"))

        found = survey_catalog(self.upstream)

        self.assertTrue(found.has_api)
        offered = [(c.id, c.title) for c in found.collections]
        self.assertEqual(offered, [("chirps", "CHIRPS monthly rainfall"), ("era5", "ERA5")])
        self.assertTrue(found.described)

    def test_a_catalog_whose_collections_do_not_answer_offers_its_roots_children(self):
        # Digital Earth Africa: an error page for /collections, and a root that links each one.
        self.upstream.collections_unreachable = BROKEN

        found = survey_catalog(self.upstream)

        self.assertEqual([c.id for c in found.collections], ["chirps"])
        self.assertFalse(found.described, "ids only: there are no titles or extents to show")

    def test_a_catalog_with_no_api_offers_the_collections_its_root_links_to(self):
        # stac.dynamical.org/catalog.json: plain files, and 43 collections a link away each.
        self.upstream.is_api = False
        self.upstream.collections.append(UpstreamCollection(id="noaa-gfs-forecast", title="NOAA GFS forecast"))

        found = survey_catalog(self.upstream)

        self.assertFalse(found.has_api)
        offered = [(c.id, c.title) for c in found.collections]
        self.assertEqual(offered, [("chirps", "CHIRPS monthly rainfall"), ("noaa-gfs-forecast", "NOAA GFS forecast")])
        self.assertTrue(found.described)

    def test_a_catalog_with_no_api_that_will_not_describe_its_collections_offers_them_by_id(self):
        self.upstream.is_api = False
        self.upstream.collections_unreachable = BROKEN

        found = survey_catalog(self.upstream)

        self.assertEqual([c.id for c in found.collections], ["chirps"])
        self.assertFalse(found.described)

    def test_a_catalog_with_no_api_and_no_collections_offers_nothing_and_says_so(self):
        self.upstream.is_api = False
        self.upstream.collections = []

        found = survey_catalog(self.upstream)

        self.assertFalse(found.has_api)
        self.assertEqual(found.collections, [])

    def test_an_address_that_is_one_collections_own_document_offers_that_collection(self):
        # stac.dynamical.org/noaa-gfs-forecast/collection.json: plain files, and the address is the collection.
        self.upstream.is_api = False
        self.upstream.is_collection_document = True

        found = survey_catalog(self.upstream)

        self.assertFalse(found.has_api)
        self.assertEqual([c.id for c in found.collections], ["chirps"])

    def test_a_catalog_that_cannot_be_read_at_all_is_unreachable(self):
        self.upstream.unreachable = "upstream catalog answered 401 for https://stac.upstream.example/api"

        with self.assertRaisesMessage(UpstreamUnreachable, "401"):
            survey_catalog(self.upstream)


class ShapeTests(SurveyMixin, SimpleTestCase):
    def test_one_cog_per_time_step_can_be_harvested(self):
        self.add_days(lambda n: f"{OWN}/{n}.tif")

        found = self.survey()

        self.assertEqual(found.shape, Shape.ONE_COG_PER_TIME)
        self.assertTrue(found.harvestable)
        self.assertEqual(found.reason, "")

    def test_many_items_at_one_time_are_tiled_scenes_and_cannot(self):
        self.upstream.add_item(day(1), {"red": UpstreamAsset(href=f"{OWN}/a.tif", media_type=COG)}, id="tile-a")
        self.upstream.add_item(day(1), {"red": UpstreamAsset(href=f"{OWN}/b.tif", media_type=COG)}, id="tile-b")

        found = self.survey()

        self.assertEqual((found.shape, found.harvestable), (Shape.TILED, False))
        self.assertIn("several", found.reason)
        self.assertEqual(self.upstream.probed, [], "a shape that cannot be harvested costs no raster read")

    def test_items_that_each_cover_a_different_place_are_scenes_whatever_their_times(self):
        # A scene collection gives every scene its own instant, so no two items share a time.
        for n in (1, 2, 3):
            scene = {"red": UpstreamAsset(href=f"{OWN}/{n}.tif", media_type=COG)}
            self.upstream.add_item(day(n), scene, bbox=[30.0 + n, -5.0, 31.0 + n, -4.0])

        found = self.survey()

        self.assertEqual((found.shape, found.harvestable), (Shape.TILED, False))

    def test_extents_that_differ_by_a_rounding_are_the_same_place(self):
        for n in (1, 2):
            self.upstream.add_item(
                day(n),
                {"rainfall": UpstreamAsset(href=f"{OWN}/{n}.tif", media_type=COG)},
                bbox=[-20.0, -40.000001192092896 * (1 + n * 1e-9), 55.0, 40.0],
            )

        self.assertTrue(self.survey().harvestable)

    def test_items_that_each_keep_a_store_for_each_variable_cannot_and_say_so(self):
        # Planetary Computer's `era5-pds`: one item a month, one store per variable, and a
        # collection whose only file is a NetCDF of static fields beside a cube that gives no chunking.
        self.upstream.collections = [
            UpstreamCollection(
                id="chirps",
                assets={
                    "era5-static-var": UpstreamAsset(href=f"{OWN}/era5_static.nc", media_type="application/netcdf")
                },
                cube=UpstreamCube(
                    dimensions={"time": CubeDimension("time", kind="temporal")},
                    arrays={"surface_air_pressure": CubeArray("surface_air_pressure", ("time", "lat", "lon"))},
                ),
            )
        ]
        for n in (1, 2):
            self.upstream.add_item(
                day(n),
                {
                    variable: UpstreamAsset(
                        href=f"abfs://era5/ERA5/2020/0{n}/{variable}.zarr", media_type="application/vnd+zarr"
                    )
                    for variable in ("surface_air_pressure", "sea_surface_temperature")
                },
            )

        found = self.survey()

        self.assertEqual((found.shape, found.harvestable), (Shape.STORE_PER_ITEM_PER_VARIABLE, False))
        self.assertIn("keeps a store of its own for each variable", found.reason)
        self.assertIn("one store per collection", found.reason)
        self.assertNotIn("divided up", found.reason, "the collection is not blamed for what STAC does not ask")
        self.assertEqual(found.axes, StoreAxes(placement=Placement.PER_ITEM_PER_VARIABLE), "judged on placement alone")

    def test_items_that_are_each_a_whole_store_cannot_and_say_so(self):
        # Earth Data Hub's `era5`: each item a dataset of its own, its store's asset untyped.
        for n, name in ((1, "era5-land"), (2, "era5-land-daily")):
            self.upstream.add_item(
                day(n),
                {
                    "data": f"https://data.upstream.example/era5/{name}-v0.zarr",
                    "thumbnail": UpstreamAsset(href=f"{OWN}/{name}.png", media_type="image/png"),
                },
            )

        found = self.survey()

        self.assertEqual((found.shape, found.harvestable), (Shape.STORE_PER_ITEM, False))
        self.assertIn("Each item of this collection is a dataset with a store of its own", found.reason)

    def test_one_store_an_item_publishes_at_two_addresses_is_one_store(self):
        for n in (1, 2):
            self.upstream.add_item(
                day(n),
                {
                    "data": f"https://data.upstream.example/era5/month-{n}.zarr",
                    "data-s3": f"s3://era5/month-{n}.zarr",
                },
            )

        self.assertEqual(self.survey().shape, Shape.STORE_PER_ITEM)

    def test_a_netcdf_file_on_the_items_is_a_file_not_a_store(self):
        netcdf = UpstreamAsset(href=f"{OWN}/2020-12.nc", media_type="application/x-netcdf")
        self.upstream.add_item(day(1), {"precip": netcdf})

        self.assertEqual(self.survey().shape, Shape.NO_RASTERS)

    def test_a_store_on_the_collection_itself_cannot(self):
        self.upstream.collections = [
            UpstreamCollection(
                id="chirps",
                assets={"zarr": UpstreamAsset(href=f"{OWN}/chirps.zarr", media_type="application/vnd+zarr")},
            )
        ]

        found = self.survey()

        self.assertEqual((found.shape, found.harvestable), (Shape.STORE, False))

    def test_files_that_cannot_be_read_without_an_account_cannot(self):
        self.add_days(lambda n: f"{OWN}/{n}.tif")
        self.upstream.unreadable = "HTTP response code: 403"

        found = self.survey()

        self.assertEqual((found.shape, found.harvestable), (Shape.NEEDS_ACCOUNT, False))
        self.assertIn("403", found.reason)

    def test_files_at_an_address_only_an_account_opens_cannot(self):
        self.add_days(lambda n: f"abfs://container/chirps/{n}.tif")

        found = self.survey()

        self.assertEqual((found.shape, found.harvestable), (Shape.NEEDS_ACCOUNT, False))
        self.assertEqual(self.upstream.probed, [])

    def test_a_catalog_with_no_api_cannot(self):
        self.upstream.is_api = False

        found = self.survey()

        self.assertEqual((found.shape, found.harvestable), (Shape.NO_API, False))

    def test_a_collection_of_plain_item_files_in_a_catalog_with_no_api_still_cannot(self):
        # The items are there to be had; without an API they cannot be asked for by time.
        self.upstream.is_api = False
        self.add_days(lambda n: f"{OWN}/{n}.tif")

        found = self.survey()

        self.assertEqual((found.shape, found.accepted), (Shape.NO_API, False))
        self.assertIn("cannot be searched by time", found.reason)
        self.assertEqual(self.upstream.windows_asked, [], "its items are never listed")
        self.assertEqual((self.upstream.probed, self.upstream.stores_opened), ([], []))

    def test_a_store_in_a_catalog_with_no_api_is_called_a_store(self):
        # Both are true of it; "one data store" is the one that tells an operator what they have.
        self.upstream.is_api = False
        self.upstream.collections = [
            UpstreamCollection(
                id="chirps",
                assets={
                    "icechunk": UpstreamAsset(
                        href="https://dynamical-noaa-gfs.s3.us-west-2.amazonaws.com/noaa-gfs-forecast/v0.2.7.icechunk",
                        media_type="application/x-icechunk",
                    )
                },
            )
        ]

        found = self.survey()

        self.assertEqual((found.shape, found.harvestable), (Shape.STORE, False))
        self.assertIn("data store", found.reason)
        self.assertEqual(self.upstream.stores_opened, [], "a store that describes no cube is not opened")

    def test_a_collection_with_no_items_cannot(self):
        found = self.survey()

        self.assertEqual((found.shape, found.harvestable), (Shape.EMPTY, False))

    def test_items_with_no_raster_asset_cannot(self):
        self.upstream.add_item(day(1), {"thumbnail": UpstreamAsset(href=f"{OWN}/1.png", media_type="image/png")})

        found = self.survey()

        self.assertEqual((found.shape, found.harvestable), (Shape.NO_RASTERS, False))

    def test_items_with_no_time_cannot(self):
        self.upstream.add_item(None, {"rainfall": UpstreamAsset(href=f"{OWN}/1.tif", media_type=COG)}, id="a")

        found = self.survey()

        self.assertEqual((found.shape, found.harvestable), (Shape.UNTIMED, False))

    def test_every_shape_that_cannot_be_harvested_says_why_in_plain_words(self):
        self.upstream.is_api = False
        reason = self.survey().reason

        self.assertTrue(reason)
        for jargon in ("STAC", "S3", "COG", "API"):
            self.assertNotIn(jargon, reason)

    def test_a_collection_the_upstream_cannot_describe_is_surveyed_from_its_items(self):
        self.upstream.collections_unreachable = BROKEN
        self.add_days(lambda n: f"{OWN}/{n}.tif")

        self.assertTrue(self.survey().harvestable)

    def test_a_collection_that_does_not_answer_gets_no_verdict(self):
        # What the catalog says of it is all a survey has to go on here: with no answer there is nothing to judge.
        self.upstream.collections_unreachable = BROKEN
        for is_api in (True, False):
            self.upstream.is_api = is_api
            with self.subTest(is_api=is_api), self.assertRaises(UpstreamUnreachable):
                self.survey()

    def test_only_a_sample_of_a_long_listing_is_read(self):
        for n in range(1, 29):
            self.upstream.add_item(day(n), {"rainfall": UpstreamAsset(href=f"{OWN}/{n}.tif", media_type=COG)})

        found = self.survey()

        self.assertLess(found.items_sampled, 28)
        self.assertEqual(len(self.upstream.probed), 1, "one Sample item per asset key")


STORE = "https://dynamical-noaa-gfs.s3.us-west-2.amazonaws.com/noaa-gfs-forecast-virtual/v0.1.0.icechunk"
STORE_S3 = "s3://dynamical-noaa-gfs/noaa-gfs-forecast-virtual/v0.1.0.icechunk/"
STORE_HOST = "dynamical-noaa-gfs.s3.us-west-2.amazonaws.com"
GRIB_BUCKET = "s3://noaa-gfs-bdp-pds/"
FORECAST = {"init_time": None, "lead_time": 209, "latitude": 721, "longitude": 1440}
RUN_STEP_GRID = ("init_time", "lead_time", "latitude", "longitude")
#: What the store carries beside its fields: coordinates, and what it says of each run.
BESIDE = {
    "init_time": (("init_time",), (1024,)),
    "valid_time": (("init_time", "lead_time"), (1024, 209)),
    "expected_forecast_length": (("init_time",), (1024,)),
    "spatial_ref": ((), ()),
}
#: The words that are the store's makers', never an operator's.
STORE_JARGON = ("Zarr", "zarr", "Icechunk", "icechunk", "chunk", "codec")


class StoreSurveyTests(SurveyMixin, SimpleTestCase):
    """An Upstream store: one collection, one cube, no items (ADR 0044 §1, §5, §12)."""

    def setUp(self):
        super().setUp()
        self.upstream.is_api = False

    def map_shaped(self, **kwargs):
        """GFS as dynamical.org's virtual store publishes it: one whole field a chunk."""
        arrays = {
            "temperature_2m": (RUN_STEP_GRID, (1, 1, 721, 1440)),
            "wind_u_10m": (RUN_STEP_GRID, (1, 1, 721, 1440)),
            **BESIDE,
        }
        self.upstream.become_store(STORE, FORECAST, kwargs.pop("arrays", arrays), **kwargs)

    def series_shaped(self):
        """The same model rewritten for a place over time: 105 steps over a 30° square."""
        arrays = {"temperature_2m": (RUN_STEP_GRID, (1, 105, 121, 121)), **BESIDE}
        self.upstream.become_store(STORE, FORECAST, arrays)

    def assert_plain(self, reason, *, but=()):
        for jargon in (*STORE_JARGON, "STAC", "S3", "COG", "API"):
            self.assertNotIn(jargon, reason if not but else reason.replace(but, ""))

    # Waiting on it.

    def test_a_store_that_does_not_answer_in_time_is_a_wait_to_try_again_not_a_verdict(self):
        self.map_shaped()
        self.upstream.store_times_out = True

        with self.assertRaises(UpstreamTimedOut) as raised:
            self.survey()

        self.assertEqual(
            str(raised.exception), f"the provider's data store did not answer within {STORE_TIMEOUT} seconds"
        )
        self.assert_plain(str(raised.exception))

    def test_a_store_that_does_not_answer_in_time_carries_what_was_under_way_for_whoever_supports_the_operator(self):
        self.map_shaped()
        self.upstream.store_times_out = True
        self.upstream.store_detail = f"Gave up after 170 s at {STORE}, while it was sending its table of contents."

        with self.assertRaises(UpstreamTimedOut) as raised:
            self.survey()

        self.assertEqual(raised.exception.details["address"], STORE)
        self.assertIn("sending its table of contents", raised.exception.details["error"])

    def test_a_store_is_given_up_on_before_the_wizard_gives_up_waiting_for_the_survey(self):
        # The catalog and the collection are read first, within the same wait (#825).
        self.assertLess(STORE_TIMEOUT + 30, background_survey.GIVE_UP_SECONDS)

    def test_it_says_what_it_is_waiting_on_before_it_waits(self):
        self.map_shaped(chunk_locations=("s3://noaa-gfs-bdp-pds/",))
        self.upstream.regions["noaa-gfs-bdp-pds"] = "us-east-1"
        said = []

        def progress(text):
            said.append((text, len(self.upstream.stores_opened)))

        survey_collection(self.upstream, CATALOG, "chirps", progress=progress)

        opening = [opened for text, opened in said if "data store" in text]
        self.assertTrue(opening, said)
        self.assertEqual(opening[0], 0, "said before the store is opened, not after")
        for text, _opened in said:
            self.assert_plain(text)

    # Accepted.

    def test_a_map_shaped_store_whose_codecs_decode_is_accepted(self):
        self.map_shaped()

        found = self.survey()

        self.assertEqual(found.shape, Shape.MAP_STORE)
        self.assertTrue(found.accepted)
        self.assertEqual(found.reason, "")
        self.assertEqual(self.upstream.stores_opened, [STORE])
        self.assertEqual((found.store.href, found.store.fields), (STORE, 2))

    def test_an_accepted_store_reports_the_value_it_found_on_each_axis(self):
        self.map_shaped()

        found = self.survey()

        self.assertEqual(
            found.axes, StoreAxes(Placement.PER_COLLECTION, StoreShape.MAP, Format.ICECHUNK, Access.ANONYMOUS)
        )
        self.assertIsNone(found.axes.refused)

    def test_a_store_refused_on_several_axes_is_refused_on_the_first_in_order(self):
        # Packed in a way we cannot unpack, and kept somewhere we do not read: its format comes before its access.
        self.map_shaped(codecs={"temperature_2m": ("acme_wavelet",)}, chunk_locations=(GRIB_BUCKET, "az://forecasts/"))

        found = self.survey()

        self.assertEqual(found.shape, Shape.UNDECODABLE_STORE)
        self.assertEqual((found.axes.format, found.axes.access), (Format.UNDECODABLE, Access.KEPT_ELSEWHERE))
        self.assertEqual(found.axes.refused, ("format", Format.UNDECODABLE))

    def test_a_feed_can_be_set_up_from_an_accepted_store(self):
        self.map_shaped()

        self.assertTrue(self.survey().harvestable)

    # Which of its arrays can become Variables (ADR 0044 §8).

    def test_plain_fields_are_offered_with_what_the_collection_says_of_them(self):
        said = {"title": "2 metre temperature", "unit": "degree_Celsius", "description": "Air temperature."}
        self.map_shaped(
            arrays={
                "temperature_2m": (RUN_STEP_GRID, (1, 1, 721, 1440), said),
                "wind_u_10m": (RUN_STEP_GRID, (1, 1, 721, 1440)),
                **BESIDE,
            }
        )

        store = self.survey().store

        self.assertEqual([array.path for array in store.offered], ["temperature_2m", "wind_u_10m"])
        first = store.offered[0]
        self.assertEqual(
            (first.title, first.unit, first.description), ("2 metre temperature", "degree_Celsius", "Air temperature.")
        )
        self.assertEqual(first.axes, ["run", "step", "y", "x"])
        self.assertTrue(store.has_runs)

    def test_a_stores_coordinates_are_not_listed_as_fields(self):
        self.map_shaped()

        self.assertEqual({array.path for array in self.survey().store.arrays}, {"temperature_2m", "wind_u_10m"})

    def test_an_array_with_anything_beyond_time_and_the_grid_is_listed_with_its_reason_and_not_offered(self):
        dimensions = {
            **FORECAST,
            "pressure_level": 13,
            "ensemble_member": 31,
            "statistic": 4,
            "tile": 6,
            "x": CubeDimension("x", kind="spatial", axis="x", size=1799, reference_system="EPSG:3857"),
            "y": CubeDimension("y", kind="spatial", axis="y", size=1059, reference_system="EPSG:3857"),
        }

        def beyond(name, size):
            return (("init_time", "lead_time", name, "latitude", "longitude"), (1, 1, size, 721, 1440))

        self.upstream.become_store(
            STORE,
            dimensions,
            {
                "temperature_2m": (RUN_STEP_GRID, (1, 1, 721, 1440)),
                "pressure_level/temperature": beyond("pressure_level", 1),
                "temperature_2m_members": beyond("ensemble_member", 1),
                "temperature_2m_spread": beyond("statistic", 1),
                "temperature_2m_tiles": beyond("tile", 1),
                "temperature_2m_projected": (("init_time", "lead_time", "y", "x"), (1, 1, 1059, 1799)),
                "orography": (("latitude", "longitude"), (721, 1440)),
            },
        )

        store = self.survey().store
        reasons = {array.path: array.reason for array in store.arrays}

        self.assertEqual([array.path for array in store.offered], ["temperature_2m"])
        self.assertEqual(reasons["pressure_level/temperature"], "It has levels.")
        self.assertEqual(reasons["temperature_2m_members"], "It has ensemble members.")
        self.assertIn("statistics", reasons["temperature_2m_spread"])
        self.assertIn("“tile”", reasons["temperature_2m_tiles"])
        self.assertEqual(reasons["temperature_2m_projected"], "It is on a projected grid.")
        self.assertEqual(reasons["orography"], "It has no time steps.")
        for reason in reasons.values():
            self.assert_plain(reason)
        self.assertTrue(all(array.axes == [] for array in store.arrays if not array.offered))

    def test_an_array_whose_extra_axes_have_known_values_is_offered_with_them(self):
        # As dynamical.org describes them: statistics listed, members by extent and size,
        # levels by an extent their size does not divide evenly (#830).
        dimensions = {
            **FORECAST,
            "statistic": CubeDimension("statistic", kind="other", size=3, values=("mean", "p10", "p90"), unit="1"),
            "ensemble_member": CubeDimension("ensemble_member", kind="other", size=51, values=tuple(range(51))),
            "pressure_level": CubeDimension("pressure_level", kind="other", size=14, unit="hPa"),
        }

        def beyond(*names, chunk=1):
            spans = tuple(chunk for _name in names)
            return (("init_time", *names, "lead_time", "latitude", "longitude"), (1, *spans, 1, 721, 1440))

        self.upstream.become_store(
            STORE,
            dimensions,
            {
                "temperature_2m": beyond("statistic"),
                "temperature_2m_members": beyond("ensemble_member"),
                "pressure_level/temperature": beyond("ensemble_member", "pressure_level"),
                "temperature_2m_lumped": beyond("statistic", chunk=3),
            },
        )

        store = self.survey().store
        found = {array.path: array for array in store.arrays}

        self.assertEqual(found["temperature_2m"].axes, ["run", "statistic", "step", "y", "x"])
        self.assertEqual(
            found["temperature_2m"].selectable, [{"name": "statistic", "values": ["mean", "p10", "p90"], "unit": ""}]
        )
        self.assertEqual(found["temperature_2m_members"].selectable[0]["values"], list(range(51)))
        self.assertTrue(store.has_runs)
        self.assertEqual(found["pressure_level/temperature"].reason, "It has levels.")
        self.assertFalse(found["temperature_2m_lumped"].offered)
        self.assert_plain(found["temperature_2m_lumped"].reason)
        self.assertIn("statistic", found["temperature_2m_lumped"].reason)

    def test_a_grid_named_x_and_y_measured_in_degrees_is_latitude_and_longitude(self):
        # As dynamical.org describes Google's WeatherNext 3: no reference system, units in degrees (#830).
        self.upstream.become_store(
            STORE,
            {
                "init_time": None,
                "lead_time": 48,
                "x": CubeDimension("x", kind="spatial", axis="x", size=3600, unit="degree_east"),
                "y": CubeDimension("y", kind="spatial", axis="y", size=1801, unit="degree_north"),
            },
            {"temperature_2m": (("init_time", "lead_time", "y", "x"), (1, 1, 1801, 3600))},
        )

        self.assertEqual(self.survey().store.offered[0].axes, ["run", "step", "y", "x"])

    def test_an_analysis_stores_fields_have_one_time_and_no_runs(self):
        self.upstream.become_store(
            STORE,
            {"time": None, "latitude": 2000, "longitude": 7200},
            {"precipitation": (("time", "latitude", "longitude"), (1, 2000, 7200))},
        )

        store = self.survey().store

        self.assertEqual(store.offered[0].axes, ["time", "y", "x"])
        self.assertFalse(store.has_runs)

    def test_which_axis_is_the_run_is_read_from_what_the_collection_says_not_from_their_order(self):
        dimensions = {
            "step": CubeDimension("step", kind="other", size=61),
            "issued": CubeDimension("issued", kind="temporal"),
            "latitude": 721,
            "longitude": 1440,
        }
        self.upstream.become_store(
            STORE, dimensions, {"t2m": (("step", "issued", "latitude", "longitude"), (1, 1, 721, 1440))}
        )

        self.assertEqual(self.survey().store.offered[0].axes, ["step", "run", "y", "x"])

    def test_a_fields_of_plain_time_steps_beside_a_forecasts_is_not_offered(self):
        self.upstream.become_store(
            STORE,
            {**FORECAST, "time": None},
            {
                "temperature_2m": (RUN_STEP_GRID, (1, 1, 721, 1440)),
                "analysis": (("time", "latitude", "longitude"), (1, 721, 1440)),
            },
        )

        store = self.survey().store

        self.assertEqual([array.path for array in store.offered], ["temperature_2m"])
        self.assertIn("not part of the forecast", store.arrays[1].reason)

    def test_a_store_none_of_whose_fields_can_be_shown_is_refused_with_why(self):
        self.upstream.become_store(
            STORE,
            {**FORECAST, "pressure_level": 13},
            {
                "temperature": (
                    ("init_time", "lead_time", "pressure_level", "latitude", "longitude"),
                    (1, 1, 1, 721, 1440),
                )
            },
        )

        found = self.survey()

        self.assertEqual(found.shape, Shape.UNMAPPABLE_STORE)
        self.assertFalse(found.harvestable)
        self.assertIn("It has levels.", found.reason)
        self.assert_plain(found.reason)

    # Where its data lives (ADR 0044 §11).

    def test_a_google_bucket_is_a_place_its_data_may_live_as_an_amazon_one_is(self):
        self.upstream.regions["ecmwf-forecasts"] = "eu-central-1"
        self.map_shaped(chunk_locations=("s3://ecmwf-forecasts/", "gs://ecmwf-open-data/"))

        found = self.survey()

        self.assertEqual(found.shape, Shape.MAP_STORE)
        self.assertEqual(found.store.chunk_locations, ["gs://ecmwf-open-data/", "s3://ecmwf-forecasts/"])
        self.assertEqual(found.store.chunk_regions, {"s3://ecmwf-forecasts/": "eu-central-1"})
        self.assertEqual(self.upstream.regions_asked, ["ecmwf-forecasts"], "only an Amazon bucket has a region to ask")

    def test_a_web_address_is_a_place_its_data_may_live_with_no_region_to_ask(self):
        # dynamical.org's WeatherNext stores keep their data on a web host of their own (#828).
        self.map_shaped(chunk_locations=("https://wn.dynamical.org/chunks/",))

        found = self.survey()

        self.assertEqual(found.shape, Shape.MAP_STORE)
        self.assertEqual(found.axes.access, Access.ANONYMOUS)
        self.assertEqual(found.store.chunk_locations, ["https://wn.dynamical.org/chunks/"])
        self.assertEqual(found.store.chunk_regions, {})
        self.assertEqual(self.upstream.regions_asked, [])

    def test_a_place_declared_without_its_closing_slash_is_the_same_place(self):
        self.upstream.regions["noaa-gfs-bdp-pds"] = "us-east-1"
        self.map_shaped(chunk_locations=("s3://noaa-gfs-bdp-pds",))

        found = self.survey()

        self.assertEqual(found.shape, Shape.MAP_STORE)
        self.assertEqual(found.store.chunk_locations, [GRIB_BUCKET])
        self.assertEqual(found.store.chunk_regions, {GRIB_BUCKET: "us-east-1"})

    def test_a_region_that_is_not_a_regions_name_is_not_taken_from_whatever_answered(self):
        self.upstream.regions["noaa-gfs-bdp-pds"] = "us-east-1.evil.example"
        self.map_shaped(chunk_locations=(GRIB_BUCKET,))

        self.assertEqual(self.survey().store.chunk_regions, {})

    def test_a_store_declaring_any_other_kind_of_place_is_refused_the_kind_named_and_its_data_never_read(self):
        kinds = {
            "az://forecasts/": "Microsoft Azure storage",
            "http://data.example/grib/": "a plain web address",
            "https://data.example:8443/grib/": "a web address spelled in a way GeoRiva does not follow",
            "file:///srv/grib/": "a folder on the provider's own computer",
            "ftp://data.example/": "a kind of storage GeoRiva does not know",
        }
        for declared, kind in kinds.items():
            with self.subTest(declared=declared):
                self.map_shaped(chunk_locations=(GRIB_BUCKET, declared))

                found = self.survey()

                self.assertEqual(found.shape, Shape.STORE_KEPT_ELSEWHERE)
                self.assertFalse(found.harvestable)
                self.assertIn(kind, found.reason)
                self.assertIn(declared, found.reason)
                self.assertEqual(self.upstream.samples_asked, [], "only the store's own description was read")
                self.assert_plain(found.reason, but=declared)

    def test_a_place_served_at_an_address_of_its_own_is_refused_too(self):
        self.map_shaped(chunk_locations=(GRIB_BUCKET,), chunk_endpoints=(GRIB_BUCKET,))

        found = self.survey()

        self.assertEqual(found.shape, Shape.STORE_KEPT_ELSEWHERE)
        self.assertIn("at an address of its own", found.reason)

    def test_a_store_naming_the_grib_codec_core_carries_is_accepted(self):
        # The check is against what is installed here, and gribberish is in core's lock.
        self.map_shaped(codecs={name: ("scale_offset", "gribberish") for name in ("temperature_2m", "wind_u_10m")})

        found = self.survey()

        self.assertEqual(found.shape, Shape.MAP_STORE)
        self.assertEqual(found.store.codecs, ["scale_offset", "gribberish", "bytes", "zstd"])

    def test_an_analysis_store_with_one_time_is_map_shaped_too(self):
        self.upstream.become_store(
            STORE,
            {"time": None, "latitude": 721, "longitude": 1440},
            {"precipitation": (("time", "latitude", "longitude"), (1, 721, 1440))},
        )

        self.assertEqual(self.survey().shape, Shape.MAP_STORE)

    def test_a_store_behind_an_api_is_surveyed_as_a_store_too(self):
        self.upstream.is_api = True
        self.map_shaped()

        self.assertEqual(self.survey().shape, Shape.MAP_STORE)

    def test_the_https_address_is_the_one_opened_where_the_store_is_published_twice(self):
        self.map_shaped(s3_href=STORE_S3)

        found = self.survey()

        self.assertEqual(self.upstream.stores_opened, [STORE])
        self.assertEqual(found.store.href, STORE)
        self.assertEqual(self.upstream.regions_asked, [], "the s3 twin is never asked about")

    def test_where_the_store_lives_is_reported_as_a_place_that_was_read(self):
        self.map_shaped()

        (location,) = self.survey().locations

        self.assertEqual((location.host, location.readable, location.problem), (STORE_HOST, True, ""))

    def test_the_places_a_virtual_store_says_its_data_lives_in_are_carried(self):
        self.map_shaped(chunk_locations=(GRIB_BUCKET,))

        self.assertEqual(self.survey().store.chunk_locations, [GRIB_BUCKET])

    def test_surveying_a_store_lists_no_items_and_opens_no_file(self):
        self.map_shaped()

        self.survey()

        self.assertEqual((self.upstream.windows_asked, self.upstream.probed), ([], []))

    # Refused: its shape.

    def test_a_series_shaped_store_is_refused_with_its_reason(self):
        self.series_shaped()

        found = self.survey()

        self.assertEqual((found.shape, found.accepted, found.harvestable), (Shape.SERIES_STORE, False, False))
        self.assertIn("charting one place over time", found.reason)
        self.assertIn("not for drawing maps", found.reason)
        self.assertIn("cannot use it yet", found.reason)
        self.assert_plain(found.reason)

    def test_a_store_whose_collection_gives_no_chunking_has_its_shape_read_from_the_store(self):
        for chunks, shape in (((1, 1, 721, 1440), Shape.MAP_STORE), ((1, 105, 121, 121), Shape.SERIES_STORE)):
            with self.subTest(chunks=chunks):
                self.upstream.become_store(
                    STORE, FORECAST, {"temperature_2m": (RUN_STEP_GRID, chunks), **BESIDE}, published_chunks=False
                )

                found = self.survey()

                self.assertEqual(found.shape, shape)
                self.assertNotIn("divided up", found.reason)

    def test_the_store_is_believed_over_what_its_collection_says(self):
        self.upstream.become_store(
            STORE,
            FORECAST,
            {"temperature_2m": (RUN_STEP_GRID, (1, 105, 121, 121))},
            published={"temperature_2m": (1, 1, 721, 1440)},
        )

        self.assertEqual(self.survey().shape, Shape.SERIES_STORE)

    def shard(self, path, shards):
        """The store keeps several pieces of the array at `path` in each file, which spans `shards` of its steps."""
        chunking = self.upstream.store_chunking[STORE]
        chunking[path] = replace(chunking[path], shards=shards)

    def test_a_store_that_keeps_several_time_steps_in_one_file_is_refused_with_why(self):
        # One map a piece, four steps a file: whether a step has arrived cannot be told from outside the file (#1077).
        self.map_shaped(arrays={"temperature_2m": (RUN_STEP_GRID, (1, 1, 721, 1440)), **BESIDE})
        self.shard("temperature_2m", (1, 4, 721, 1440))

        found = self.survey()

        self.assertFalse(found.harvestable)
        self.assertIn("several time steps in one file", found.reason)
        self.assert_plain(found.reason)

    def test_only_the_arrays_kept_so_are_not_offered(self):
        self.map_shaped()
        self.shard("wind_u_10m", (1, 4, 721, 1440))
        self.shard("temperature_2m", (1, 1, 721, 1440))  # one step a file: read as if it were not packed so

        store = self.survey().store

        self.assertEqual([array.path for array in store.offered], ["temperature_2m"])
        self.assertEqual(
            next(array.reason for array in store.arrays if array.path == "wind_u_10m"),
            "It keeps several time steps in one file, which GeoRiva cannot read yet.",
        )

    def test_a_store_whose_maps_cross_the_180_line_is_refused_with_why(self):
        self.map_shaped()
        why = "its map crosses the 180° line"
        self.upstream.why_misplaced = {"temperature_2m": why, "wind_u_10m": why}

        found = self.survey()

        self.assertFalse(found.accepted)
        self.assertEqual(found.shape, Shape.UNMAPPABLE_STORE)
        self.assertIn("Its map crosses the 180° line.", found.reason)

    def test_only_the_arrays_on_such_a_grid_are_not_offered(self):
        self.map_shaped()
        self.upstream.why_misplaced = {"wind_u_10m": "its map crosses the 180° line"}

        found = self.survey()

        self.assertTrue(found.accepted)
        self.assertEqual(
            {array.path: array.reason for array in found.store.arrays},
            {"temperature_2m": "", "wind_u_10m": "Its map crosses the 180° line."},
        )

    def test_an_array_that_keeps_several_values_of_an_extra_axis_in_one_file_is_not_offered(self):
        self.upstream.become_store(
            STORE,
            {**FORECAST, "ensemble_member": CubeDimension("ensemble_member", kind="other", size=2, values=(0, 1))},
            {
                "temperature_2m": (
                    ("init_time", "ensemble_member", "lead_time", "latitude", "longitude"),
                    (1, 1, 1, 721, 1440),
                )
            },
        )
        self.shard("temperature_2m", (1, 2, 1, 721, 1440))

        self.assertIn("several ensemble member values in one file", self.survey().reason)

    def test_a_series_shaped_store_is_judged_from_its_own_description_and_none_of_its_data_is_read(self):
        self.series_shaped()

        self.survey()

        self.assertEqual(self.upstream.stores_opened, [STORE])
        self.assertEqual(self.upstream.samples_asked, [])

    def test_many_times_in_one_piece_is_series_shaped_whatever_the_ground_it_covers(self):
        self.upstream.become_store(
            STORE,
            {"time": None, "latitude": 2000, "longitude": 7200},
            {"precipitation": (("time", "latitude", "longitude"), (365, 60, 60))},
        )

        self.assertEqual(self.survey().shape, Shape.SERIES_STORE)

    def test_one_series_shaped_field_makes_the_store_series_shaped(self):
        self.map_shaped(
            arrays={
                "temperature_2m": (RUN_STEP_GRID, (1, 1, 721, 1440)),
                "precipitation_surface": (RUN_STEP_GRID, (1, 105, 121, 121)),
            }
        )

        self.assertEqual(self.survey().shape, Shape.SERIES_STORE)

    def test_a_step_dimension_is_known_by_its_name_where_the_collection_does_not_call_it_temporal(self):
        dimensions = {**FORECAST, "lead_time": CubeDimension("lead_time", kind="other", size=209)}
        self.upstream.become_store(STORE, dimensions, {"temperature_2m": (RUN_STEP_GRID, (1, 105, 121, 121))})

        self.assertEqual(self.survey().shape, Shape.SERIES_STORE)

    def test_arrays_that_are_not_fields_do_not_decide_the_shape(self):
        # `valid_time` holds every step of every run in one piece, and is no field.
        self.map_shaped()

        self.assertEqual(self.survey().shape, Shape.MAP_STORE)

    # Refused: what kind of store it is.

    def test_a_plain_zarr_store_is_refused_for_what_kind_of_store_it_is(self):
        self.map_shaped(store_format=StoreFormat.ZARR)

        found = self.survey()

        self.assertEqual((found.shape, found.harvestable), (Shape.PLAIN_ZARR_STORE, False))
        self.assertIn("a kind of data store GeoRiva cannot read yet", found.reason)
        self.assert_plain(found.reason)
        self.assertEqual(self.upstream.samples_asked, [])

    def test_a_series_shaped_plain_zarr_store_is_refused_for_its_shape_first(self):
        self.upstream.become_store(
            STORE, FORECAST, {"temperature_2m": (RUN_STEP_GRID, (1, 105, 121, 121))}, store_format=StoreFormat.ZARR
        )

        self.assertEqual(self.survey().shape, Shape.SERIES_STORE)

    # Refused: what it is packed with.

    def test_a_store_naming_an_unknown_codec_is_refused_and_the_codec_is_named(self):
        self.map_shaped(codecs={"wind_u_10m": ("bytes", "acme_wavelet")})

        found = self.survey()

        self.assertEqual((found.shape, found.accepted), (Shape.UNDECODABLE_STORE, False))
        self.assertIn("“acme_wavelet”", found.reason)
        self.assertNotIn("bytes", found.reason, "only what cannot be decoded is named")
        self.assert_plain(found.reason, but="acme_wavelet")

    def test_every_codec_that_cannot_be_decoded_is_named_once(self):
        self.map_shaped(codecs={"temperature_2m": ("acme_wavelet",), "wind_u_10m": ("acme_wavelet", "other_codec")})

        reason = self.survey().reason

        self.assertEqual(reason.count("acme_wavelet"), 1)
        self.assertIn("“other_codec”", reason)

    def test_an_array_that_is_no_field_still_has_to_decode(self):
        self.map_shaped(codecs={"valid_time": ("acme_wavelet",)})

        self.assertEqual(self.survey().shape, Shape.UNDECODABLE_STORE)

    # Refused: it cannot be read, or cannot be told.

    def test_a_store_that_does_not_open_is_refused_as_any_upstream_that_needs_an_account(self):
        self.map_shaped()
        self.upstream.store_unreadable = "it did not open for a reader with no account"

        found = self.survey()

        self.assertEqual((found.shape, found.accepted), (Shape.NEEDS_ACCOUNT, False))
        self.assertIn("may need an account", found.reason)
        self.assertIn("it did not open", found.reason)
        (location,) = found.locations
        self.assertFalse(location.readable)
        self.assertEqual(found.proposed_locations, [])

    def test_a_store_that_does_not_open_is_judged_from_what_its_collection_says_and_says_why(self):
        self.series_shaped()
        self.upstream.store_unreadable = "it did not open for a reader with no account"

        found = self.survey()

        self.assertEqual(found.shape, Shape.SERIES_STORE, "the shape before the access")
        self.assertIn("not for drawing maps", found.reason)
        self.assertIn("from the collection's description", found.reason)
        self.assertIn("it did not open for a reader with no account", found.reason)
        self.assert_plain(found.reason)

    def test_a_map_shaped_store_that_does_not_open_is_refused_for_the_access_and_its_shape_is_named(self):
        self.map_shaped()
        self.upstream.store_unreadable = "it did not open for a reader with no account"

        found = self.survey()

        self.assertEqual(found.shape, Shape.NEEDS_ACCOUNT)
        self.assertIn("it did not open for a reader with no account", found.reason)
        self.assertIn("description says it is laid out for drawing maps", found.reason)
        self.assert_plain(found.reason)

    def test_a_store_at_a_place_never_opened_is_judged_from_what_its_collection_says(self):
        self.upstream.addresses[STORE_HOST] = ["10.0.0.7"]
        self.series_shaped()

        found = self.survey()

        self.assertEqual(found.shape, Shape.SERIES_STORE)
        self.assertIn("from the collection's description", found.reason)
        self.assertEqual(self.upstream.stores_opened, [])

    def test_a_series_shaped_store_that_does_not_answer_in_time_is_refused_for_what_its_collection_says(self):
        self.series_shaped()
        self.upstream.store_times_out = True

        found = self.survey()

        self.assertEqual(found.shape, Shape.SERIES_STORE, "nothing a second try could change")
        self.assertIn("did not answer", found.reason)

    def test_an_array_the_store_does_not_hold_is_not_judged(self):
        # The collection describes an array kept somewhere else, and says nothing of how it is divided up.
        self.map_shaped(
            arrays={"temperature_2m": (RUN_STEP_GRID, (1, 1, 721, 1440)), "elsewhere": (RUN_STEP_GRID, None)}
        )
        del self.upstream.stores[STORE]["elsewhere"]

        self.assertEqual(self.survey().shape, Shape.MAP_STORE)

    def test_a_store_that_names_its_dimensions_otherwise_is_read_in_the_collections_order(self):
        self.series_shaped()
        self.upstream.store_chunking[STORE]["temperature_2m"] = StoreChunking(
            ("init_time", "lead_time", "lat", "lon"), (1024, 209, 721, 1440), (1, 1, 721, 1440)
        )

        self.assertEqual(self.survey().shape, Shape.MAP_STORE, "the store's chunking, under the collection's names")

    def test_an_array_with_an_axis_its_collection_leaves_out_of_it_is_refused_with_why(self):
        """A harvest goes by the axes the collection gives an array, so it could never read this one (#1077)."""
        members = CubeDimension("ensemble_member", kind="other", size=3, values=(0, 1, 2))
        whole = (RUN_STEP_GRID, (1, 1, 721, 1440))
        self.upstream.become_store(
            STORE, {**FORECAST, "ensemble_member": members}, {"temperature_2m": whole, "wind_u_10m": whole}
        )
        self.upstream.store_chunking[STORE]["temperature_2m"] = StoreChunking(
            ("init_time", "lead_time", "ensemble_member", "latitude", "longitude"),
            (1024, 209, 3, 721, 1440),
            (1, 1, 1, 721, 1440),
        )

        store = self.survey().store

        self.assertEqual(
            {array.path: array.reason for array in store.arrays},
            {
                "temperature_2m": "Its collection and the store disagree on what it is divided by (“ensemble_member”).",
                "wind_u_10m": "",
            },
        )

    def test_an_array_the_store_names_no_axes_of_is_refused_with_why(self):
        """A harvest places its maps by those names, so it could never read this one (#1077)."""
        whole = (RUN_STEP_GRID, (1, 1, 721, 1440))
        self.upstream.become_store(STORE, FORECAST, {"temperature_2m": whole, "wind_u_10m": whole})
        self.upstream.store_chunking[STORE]["temperature_2m"] = StoreChunking(
            (), (1024, 209, 721, 1440), (1, 1, 721, 1440)
        )

        store = self.survey().store

        self.assertEqual(
            {array.path: array.reason for array in store.arrays},
            {
                "temperature_2m": "The store does not name what it is divided by, so GeoRiva cannot place its maps.",
                "wind_u_10m": "",
            },
        )

    def test_a_store_whose_collection_gives_its_arrays_no_axes_is_refused_with_why(self):
        self.map_shaped(arrays={"temperature_2m": ((), None)})
        self.upstream.store_chunking[STORE]["temperature_2m"] = StoreChunking(
            RUN_STEP_GRID, (1024, 209, 721, 1440), (1, 1, 721, 1440)
        )

        found = self.survey()

        self.assertEqual(found.shape, Shape.UNMAPPABLE_STORE)
        self.assertIn("disagree on what it is divided by", found.reason)

    def test_a_store_that_does_not_open_and_whose_collection_gives_no_chunking_is_refused_for_the_access_alone(self):
        self.upstream.become_store(
            STORE, FORECAST, {"temperature_2m": (RUN_STEP_GRID, (1, 1, 721, 1440))}, published_chunks=False
        )
        self.upstream.store_unreadable = "it did not open for a reader with no account"

        found = self.survey()

        self.assertEqual(found.shape, Shape.NEEDS_ACCOUNT)
        self.assertIn("it did not open for a reader with no account", found.reason)
        self.assertNotIn("divided up", found.reason, "the collection is not blamed for what STAC does not ask")

    def test_a_store_that_does_not_open_carries_what_its_library_said_beside_the_plain_reason(self):
        self.map_shaped()
        self.upstream.store_unreadable = "it did not open for a reader with no account"
        self.upstream.store_detail = "RepositoryNotFoundError: the repository doesn't exist"

        found = self.survey()

        self.assertEqual(found.details["address"], STORE)
        self.assertEqual(found.details["error"], "RepositoryNotFoundError: the repository doesn't exist")
        self.assertNotIn("repository", found.reason, "the headline stays in an operator's words")

    def test_a_refused_store_says_what_was_found_on_each_axis(self):
        self.series_shaped()

        found = self.survey()

        self.assertEqual(
            found.details["found"], "placement: per-collection · shape: series · format: icechunk · access: anonymous"
        )

    def test_fields_on_cells_that_are_no_grid_of_rows_and_columns_are_refused_for_that(self):
        # DWD ICON-EU on its own icosahedral mesh: one `cell` dimension, no latitude or longitude one.
        self.upstream.become_store(
            STORE,
            {"init_time": None, "lead_time": 93, "cell": 768608},
            {"cloud_cover_high": (("init_time", "lead_time", "cell"), (1, 1, 768608))},
        )

        found = self.survey()

        self.assertEqual(found.shape, Shape.UNGRIDDED_STORE)
        self.assertIn("not on a grid of rows and columns", found.reason)
        self.assertNotIn("the collection does not", found.reason, "nothing the collection left out")
        self.assert_plain(found.reason)

    def test_a_store_at_a_private_address_is_refused_and_never_opened(self):
        self.upstream.addresses[STORE_HOST] = ["10.0.0.7"]
        self.map_shaped()

        found = self.survey()

        self.assertEqual(found.shape, Shape.NEEDS_ACCOUNT)
        self.assertEqual(self.upstream.stores_opened, [])

    def test_a_store_published_over_plain_http_is_never_opened(self):
        self.upstream.become_store(
            STORE.replace("https://", "http://"), FORECAST, {"temperature_2m": (RUN_STEP_GRID, (1, 1, 721, 1440))}
        )

        self.assertEqual(self.survey().shape, Shape.NEEDS_ACCOUNT)
        self.assertEqual(self.upstream.stores_opened, [])

    def test_a_store_published_only_by_s3_is_opened_at_the_public_host_of_its_bucket(self):
        self.upstream.regions["dynamical-noaa-gfs"] = "us-west-2"
        self.upstream.become_store(STORE_S3, FORECAST, {"temperature_2m": (RUN_STEP_GRID, (1, 1, 721, 1440))})
        self.upstream.stores[f"{STORE}/"] = self.upstream.stores.pop(STORE_S3)

        found = self.survey()

        self.assertEqual(self.upstream.stores_opened, [f"{STORE}/"])
        self.assertEqual(found.shape, Shape.MAP_STORE)

    def test_a_store_whose_layout_nothing_gives_is_unreadable_and_says_what_is_missing(self):
        cases = {
            "how “temperature_2m” is divided up": (FORECAST, {"temperature_2m": (RUN_STEP_GRID, None)}),
            "how “wind_u_10m” is divided up": (
                FORECAST,
                {"temperature_2m": (RUN_STEP_GRID, (1, 1, 721, 1440)), "wind_u_10m": (RUN_STEP_GRID, (1, 721, 1440))},
            ),
            "lists no fields on its grid": (FORECAST, dict(BESIDE)),
        }
        for missing, (dimensions, arrays) in cases.items():
            with self.subTest(missing=missing):
                self.upstream.stores_opened = []
                self.upstream.become_store(STORE, dimensions, arrays)

                found = self.survey()

                self.assertEqual((found.shape, found.accepted), (Shape.UNREADABLE_STORE, False))
                self.assertIn(missing, found.reason)
                self.assert_plain(found.reason)
                self.assertEqual(self.upstream.samples_asked, [])

    def test_the_size_of_a_grid_the_collection_does_not_give_is_read_from_the_store(self):
        self.upstream.become_store(
            STORE, {**FORECAST, "latitude": None}, {"temperature_2m": (RUN_STEP_GRID, (1, 1, 721, 1440))}
        )

        self.assertEqual(self.survey().shape, Shape.MAP_STORE)

    def test_fields_cut_into_tiles_within_one_step_are_neither_shape(self):
        self.upstream.become_store(STORE, FORECAST, {"temperature_2m": (RUN_STEP_GRID, (1, 1, 256, 256))})

        found = self.survey()

        self.assertEqual(found.shape, Shape.UNREADABLE_STORE)
        self.assertIn("small tiles", found.reason)

    def test_a_store_that_describes_no_cube_is_refused_as_before(self):
        self.map_shaped(described=False)

        found = self.survey()

        self.assertEqual((found.shape, found.accepted), (Shape.STORE, False))
        self.assertEqual(self.upstream.stores_opened, [])

    def test_no_reason_given_for_a_store_uses_its_makers_words(self):
        for shape in (
            Shape.STORE,
            Shape.STORE_PER_ITEM,
            Shape.STORE_PER_ITEM_PER_VARIABLE,
            Shape.SERIES_STORE,
            Shape.PLAIN_ZARR_STORE,
            Shape.UNDECODABLE_STORE,
            Shape.UNREADABLE_STORE,
        ):
            with self.subTest(shape=shape):
                self.assertTrue(reason_for(shape))
                self.assert_plain(reason_for(shape))


class SurveyProgressTests(SurveyMixin, SimpleTestCase):
    def test_no_waiting_message_ends_in_a_full_stop_the_page_follows_it_with_an_ellipsis(self):
        from georiva.harvest import survey

        said = [value for name, value in vars(survey).items() if name.isupper() and isinstance(value, str)]
        waiting = [text for text in said if text[:1].isupper() and " " in text]
        self.assertTrue(waiting)
        for text in waiting:
            self.assertFalse(text.endswith("."), text)

    def test_a_collection_of_images_says_it_is_looking_at_entries_then_files(self):
        self.add_days(lambda n: f"{OWN}/2026-03-{n:02d}.tif")
        said = []

        survey_collection(self.upstream, CATALOG, "chirps", progress=said.append)

        self.assertGreaterEqual(len(said), 2)
        self.assertTrue(any("entries" in text for text in said), said)
        self.assertTrue(any("files" in text for text in said), said)


class AssetTests(SurveyMixin, SimpleTestCase):
    def test_raster_asset_keys_are_reported_with_what_the_upstream_says_of_them(self):
        self.upstream.add_item(
            day(1),
            {
                "rainfall": UpstreamAsset(
                    href=f"{OWN}/1.tif", media_type=COG, title="Monthly rainfall", unit="mm", nodata=-9999.0
                ),
                "count": UpstreamAsset(href=f"{OWN}/1-count.tiff"),
                "thumbnail": UpstreamAsset(href=f"{OWN}/1.png", media_type="image/png"),
            },
        )

        found = self.survey()

        self.assertEqual([a.key for a in found.assets], ["rainfall", "count"])
        rainfall = found.assets[0]
        self.assertEqual((rainfall.title, rainfall.unit, rainfall.nodata), ("Monthly rainfall", "mm", -9999.0))

    def test_a_key_only_some_items_carry_is_still_found(self):
        self.upstream.add_item(day(1), {"rainfall": UpstreamAsset(href=f"{OWN}/1.tif", media_type=COG)})
        self.upstream.add_item(day(2), {"anomaly": UpstreamAsset(href=f"{OWN}/2.tif", media_type=COG)})

        self.assertEqual(sorted(a.key for a in self.survey().assets), ["anomaly", "rainfall"])

    def test_the_value_range_is_lifted_from_upstream_statistics_without_reading_pixels(self):
        self.add_days(lambda n: f"{OWN}/{n}.tif", statistics=UpstreamStatistics(minimum=0.0, maximum=412.5))

        asset = self.survey().assets[0]

        self.assertEqual((asset.value_min, asset.value_max, asset.range_source), (0.0, 412.5, "upstream"))
        self.assertEqual(self.upstream.probed, [(f"{OWN}/1.tif", False)], "opened, and no pixel asked for")

    def test_with_no_upstream_statistics_the_range_is_estimated_and_says_so(self):
        self.add_days(lambda n: f"{OWN}/{n}.tif")
        self.upstream.probes[f"{OWN}/1.tif"] = AssetProbe(
            readable=True, tiled=True, overviews=True, crs="EPSG:4326", value_min=0.0, value_max=287.0
        )

        asset = self.survey().assets[0]

        self.assertEqual((asset.value_min, asset.value_max, asset.range_source), (0.0, 287.0, "estimated"))
        self.assertEqual(self.upstream.probed, [(f"{OWN}/1.tif", True)])
        self.assertEqual(asset.crs, "EPSG:4326")

    def test_half_a_range_upstream_is_no_range(self):
        self.add_days(lambda n: f"{OWN}/{n}.tif", statistics=UpstreamStatistics(minimum=0.0))

        self.assertEqual(self.survey().assets[0].range_source, "estimated")

    def test_a_geotiff_with_no_overviews_is_flagged(self):
        self.add_days(lambda n: f"{OWN}/{n}.tif")
        self.upstream.probes[f"{OWN}/1.tif"] = AssetProbe(readable=True, tiled=False, overviews=False)

        found = self.survey()

        asset = found.assets[0]
        self.assertTrue(found.harvestable, "it can be indexed; the operator is told what it will cost")
        self.assertFalse(asset.cloud_optimized)
        self.assertEqual(asset.range_source, "")
        self.assertIn("slow", asset.warning)

    def test_one_unreadable_asset_does_not_condemn_the_others(self):
        self.upstream.add_item(
            day(1),
            {
                "rainfall": UpstreamAsset(href=f"{OWN}/1.tif", media_type=COG),
                "anomaly": UpstreamAsset(href=f"{OWN}/1-anom.tif", media_type=COG),
            },
        )
        self.upstream.probes[f"{OWN}/1-anom.tif"] = AssetProbe(readable=False, problem="HTTP response code: 404")

        found = self.survey()

        self.assertTrue(found.harvestable)
        readable = {a.key: a.readable for a in found.assets}
        self.assertEqual(readable, {"rainfall": True, "anomaly": False})


class MisplacedFileTests(SurveyMixin, SimpleTestCase):
    """A file on a grid that places west of Greenwich, or past 180, would be missed on (#1077)."""

    WHY = "its map crosses the 180° line without going all the way round the globe"

    def misplace(self, href):
        self.upstream.probes[href] = AssetProbe(readable=True, tiled=True, overviews=True, why_misplaced=self.WHY)

    def test_a_collection_of_such_files_is_refused_with_why(self):
        self.add_days(lambda n: "https://data.upstream.example/pacific.tif")
        self.misplace("https://data.upstream.example/pacific.tif")

        found = self.survey()

        self.assertFalse(found.accepted)
        self.assertEqual(found.shape, Shape.UNPLACED_RASTERS)
        self.assertIn(self.WHY, found.reason)
        self.assertNotIn("account", found.reason)
        self.assertTrue(found.reached_by_reading)

    def test_one_such_file_does_not_condemn_the_others(self):
        self.add_days(lambda n: "https://data.upstream.example/rain.tif")
        self.add_days(lambda n: "https://data.upstream.example/pacific.tif", days=(4, 5), key="sst")
        self.misplace("https://data.upstream.example/pacific.tif")

        found = self.survey()

        self.assertTrue(found.accepted)
        self.assertEqual({a.key: (a.readable, a.problem) for a in found.assets}["sst"], (False, self.WHY))


class FileLocationTests(SurveyMixin, SimpleTestCase):
    def test_files_on_the_catalogs_own_host_need_no_confirmation(self):
        self.add_days(lambda n: f"{OWN}/{n}.tif")

        found = self.survey()

        self.assertEqual([(loc.host, loc.own) for loc in found.locations], [("stac.upstream.example", True)])
        self.assertEqual(found.proposed_locations, [])

    def test_another_https_host_is_proposed(self):
        self.add_days(lambda n: f"https://data.elsewhere.example/chirps/{n}.tif")

        found = self.survey()

        (location,) = found.proposed_locations
        self.assertEqual((location.host, location.bucket, location.readable), ("data.elsewhere.example", "", True))

    def test_an_s3_bucket_is_proposed_as_the_public_host_its_region_gives_it(self):
        self.add_days(lambda n: f"s3://{BUCKET}/rainfall_chirps_monthly/{n}.tif")

        found = self.survey()

        (location,) = found.proposed_locations
        self.assertEqual((location.bucket, location.host, location.readable), (BUCKET, BUCKET_HOST, True))
        # What was opened is the address a harvest would store, not the one the catalog spelled.
        self.assertEqual(self.upstream.probed, [(f"https://{BUCKET_HOST}/rainfall_chirps_monthly/1.tif", True)])
        self.assertTrue(found.harvestable)

    def test_a_bucket_that_refuses_anonymous_reads_needs_an_account(self):
        self.add_days(lambda n: f"s3://{BUCKET}/rainfall_chirps_monthly/{n}.tif")
        self.upstream.unreadable = "HTTP response code: 403"

        found = self.survey()

        self.assertEqual(found.shape, Shape.NEEDS_ACCOUNT)
        self.assertEqual(found.proposed_locations, [])
        (location,) = found.locations
        self.assertFalse(location.readable)
        self.assertIn("403", location.problem)

    def test_a_bucket_whose_region_cannot_be_found_is_not_proposed(self):
        self.add_days(lambda n: f"s3://somewhere-unknown/{n}.tif")

        found = self.survey()

        self.assertEqual(found.proposed_locations, [])
        self.assertEqual(self.upstream.probed, [])
        self.assertEqual(found.shape, Shape.NEEDS_ACCOUNT)

    def test_a_host_that_resolves_to_a_private_address_is_never_proposed_or_opened(self):
        self.upstream.addresses["data.internal.example"] = ["10.0.0.7"]
        self.upstream.addresses[BUCKET_HOST] = ["169.254.169.254"]
        for href in ("https://data.internal.example/1.tif", f"s3://{BUCKET}/1.tif", "https://127.0.0.1/1.tif"):
            with self.subTest(href=href):
                self.upstream.items, self.upstream.probed = [], []
                self.upstream.add_item(day(1), {"rainfall": UpstreamAsset(href=href, media_type=COG)})

                found = self.survey()

                self.assertEqual(found.proposed_locations, [])
                self.assertEqual(self.upstream.probed, [])
                self.assertFalse(found.harvestable)

    #: Addresses refused for how they are spelled, on a host whose other files are fine (#1077).
    MISSPELLED = (
        "https://data.elsewhere.example/quick look.tif",
        "https://user:secret@data.elsewhere.example/look.tif",
        "https://data.elsewhere.example:99999/look.tif",
        "https://data.elsewhere.example/" + "x" * 500 + ".tif",
    )

    def test_one_misspelled_address_is_refused_alone_whichever_file_is_listed_first(self):
        good = "https://data.elsewhere.example/rain.tif"
        for bad in self.MISSPELLED:
            for order in (("look", "rain"), ("rain", "look")):
                with self.subTest(bad=bad[:60], order=order):
                    self.upstream.items, self.upstream.probed, self.upstream.hosts_resolved = [], [], []
                    hrefs = {"look": bad, "rain": good}
                    self.upstream.add_item(
                        day(1), {key: UpstreamAsset(href=hrefs[key], media_type=COG) for key in order}
                    )

                    found = self.survey()

                    self.assertTrue(found.harvestable)
                    readable = {asset.key: asset.readable for asset in found.assets}
                    self.assertEqual(readable, {"look": False, "rain": True})
                    # The refused address is never opened, though its host is one that may be.
                    self.assertEqual([href for href, _ in self.upstream.probed], [good])
                    (location,) = found.proposed_locations
                    self.assertEqual((location.host, location.problem), ("data.elsewhere.example", ""))
                    self.assertEqual(self.upstream.hosts_resolved, ["data.elsewhere.example"])

    def test_an_s3_address_naming_no_file_does_not_refuse_the_rest_of_its_bucket(self):
        self.upstream.add_item(
            day(1),
            {
                "look": UpstreamAsset(href=f"s3://{BUCKET}", media_type=COG),
                "rain": UpstreamAsset(href=f"s3://{BUCKET}/1.tif", media_type=COG),
            },
        )

        found = self.survey()

        self.assertEqual([href for href, _ in self.upstream.probed], [f"https://{BUCKET_HOST}/1.tif"])
        self.assertEqual([loc.host for loc in found.proposed_locations], [BUCKET_HOST])
        self.assertEqual(self.upstream.regions_asked, [BUCKET])

    def test_a_private_host_is_never_opened_however_many_of_its_files_are_listed(self):
        self.upstream.addresses["data.internal.example"] = ["10.0.0.7"]
        hrefs = {"a": "https://data.internal.example/a b.tif", "b": "https://data.internal.example/b.tif"}
        self.upstream.add_item(day(1), {k: UpstreamAsset(href=href, media_type=COG) for k, href in hrefs.items()})

        found = self.survey()

        self.assertEqual((found.shape, found.proposed_locations), (Shape.NEEDS_ACCOUNT, []))
        self.assertEqual(self.upstream.probed, [])
        self.assertIn("private", {asset.key: asset.problem for asset in found.assets}["b"])

    def test_a_plain_http_host_is_not_proposed(self):
        self.add_days(lambda n: f"http://data.elsewhere.example/{n}.tif")

        found = self.survey()

        self.assertEqual(found.proposed_locations, [])
        self.assertEqual(self.upstream.probed, [])

    def test_a_bucket_name_that_could_steer_the_address_is_never_asked_about(self):
        for bucket in ("evil.example.com/x", "a..b", "UPPER", "x@169.254.169.254", "dotted.bucket.name"):
            with self.subTest(bucket=bucket):
                self.upstream.items, self.upstream.regions_asked = [], []
                self.upstream.add_item(day(1), {"rainfall": UpstreamAsset(href=f"s3://{bucket}/1.tif", media_type=COG)})

                found = self.survey()

                self.assertEqual(found.proposed_locations, [])
                self.assertEqual(self.upstream.regions_asked, [])

    def test_a_region_that_is_not_one_is_not_built_into_a_host(self):
        self.upstream.regions[BUCKET] = "af-south-1.evil.example/"
        self.add_days(lambda n: f"s3://{BUCKET}/{n}.tif")

        found = self.survey()

        self.assertEqual(found.proposed_locations, [])
        self.assertEqual(self.upstream.probed, [])

    def test_each_place_is_reported_once_however_many_assets_live_there(self):
        self.upstream.add_item(
            day(1),
            {
                "rainfall": UpstreamAsset(href=f"s3://{BUCKET}/1.tif", media_type=COG),
                "anomaly": UpstreamAsset(href=f"s3://{BUCKET}/1-anom.tif", media_type=COG),
                "count": UpstreamAsset(href="https://data.elsewhere.example/1-count.tif", media_type=COG),
            },
        )

        found = self.survey()

        self.assertEqual({loc.host for loc in found.proposed_locations}, {BUCKET_HOST, "data.elsewhere.example"})
        self.assertEqual(len(found.locations), 2)
        self.assertEqual(self.upstream.regions_asked, [BUCKET])

    def test_what_a_confirmed_survey_pins_on_a_feed(self):
        self.upstream.add_item(
            day(1),
            {
                "rainfall": UpstreamAsset(href=f"s3://{BUCKET}/1.tif", media_type=COG),
                "count": UpstreamAsset(href="https://data.elsewhere.example/1-count.tif", media_type=COG),
                "own": UpstreamAsset(href=f"{OWN}/1.tif", media_type=COG),
            },
        )

        found = self.survey()

        self.assertEqual(found.pins(found.proposed_locations), ({BUCKET: BUCKET_HOST}, ["data.elsewhere.example"]))
        self.assertEqual(found.pins([]), ({}, []))
