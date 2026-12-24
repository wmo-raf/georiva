"""GeoRiva's ``load_collection``, an openEO graph run to a result, and its digest (ADR 0066 §2, §11, §16).

Three daily fields of a published collection, held in Kelvin and served in °C,
are loaded and averaged over ``t``. Every value is read through ``georiva.core.values``.
"""

import tempfile
from pathlib import Path
from unittest import mock

import numpy as np
from django.test import SimpleTestCase

from georiva.core import values
from georiva.core.models import Asset, Catalog, Collection, Variable
from georiva.organisations.testing import make_organisation
from georiva.processing.workflows import load, run
from georiva.processing.workflows.processes import Group, ProcessRegistry, process

from .workflow_data import (
    DAYS,
    HEIGHT,
    MEAN_DEGC,
    RANGE,
    WIDTH,
    LiveMeanTemperature,
    PublishedDailyTemperature,
    publish_daily,
    reduce_over_t,
)


class LoadCollectionTests(PublishedDailyTemperature):
    def load(self, session, organisation=None, **arguments):
        arguments.setdefault("id", "models/daily")
        arguments.setdefault("temporal_extent", RANGE)
        arguments.setdefault("units", "degC")
        return load.load_collection(run.RunContext(organisation or self.organisation, session), **arguments)

    def test_a_collection_loads_as_a_lazy_t_y_x_cube_of_its_items_in_the_extent(self):
        with values.session() as s:
            cube = self.load(s)
            self.assertEqual(cube.dims, ("t", "y", "x"))
            self.assertEqual(cube.shape, (3, HEIGHT, WIDTH))
            self.assertIsNotNone(cube.chunks, "the cube is backed by dask, read when computed")
            days = [str(t) for t in cube["t"].values.astype("datetime64[D]")]
            self.assertEqual(days, [d.date().isoformat() for d in DAYS])

    def test_its_values_are_in_the_unit_it_is_given_and_its_attributes_say_so(self):
        with values.session() as s:
            cube = self.load(s, units="K")
            self.assertEqual(cube.attrs["units"], "K")
            self.assertEqual(cube.attrs["time_statistic"], "mean")
            self.assertEqual(cube.attrs["statistic_window"], "preceding_interval")
            # Computed in this thread, as a run computes it: a read on another thread has a database
            # connection of its own, outside this test's transaction.
            last = cube.isel(t=2).compute(scheduler="synchronous")
            np.testing.assert_allclose(last.values, 273.0, atol=1e-4)

    def test_its_attributes_say_how_long_its_periods_are(self):
        """What a total over a window tells a missing period by (#1078)."""
        with values.session() as s:
            self.assertNotIn("time_resolution", self.load(s).attrs)
            Collection.objects.filter(pk=self.collection.pk).update(time_resolution="daily")
            self.assertEqual(self.load(s).attrs["time_resolution"], "daily")

    def test_a_forecast_runs_steps_have_no_stated_length(self):
        """A run's steps may widen as it goes, whatever cadence its collection says."""
        run_start = DAYS[0]
        Collection.objects.filter(pk=self.collection.pk).update(time_resolution="hourly", is_forecast=True)
        self.collection.items.update(reference_time=run_start)
        with values.session() as s:
            cube = self.load(s, reference_time=run_start.isoformat())
        self.assertNotIn("time_resolution", cube.attrs)

    def test_it_is_never_left_to_infer_a_unit(self):
        with values.session() as s, self.assertRaisesMessage(ValueError, "no unit"):
            self.load(s, units=None)

    def test_its_coordinates_are_the_cell_centres_north_first(self):
        with values.session() as s:
            cube = self.load(s)
        np.testing.assert_allclose(cube["x"].values, [30.5, 31.5, 32.5, 33.5, 34.5])
        np.testing.assert_allclose(cube["y"].values, [1.5, 0.5, -0.5, -1.5])


#: The snippet docs/upgrade-ingestion-corrections.md has pasted to find the products reading files on two grids.
GUIDE = """\
from django.db.models import Count, Max, Min
from georiva.processing.models import DerivedProduct
from georiva.processing.products import inputs

grids_of = {}
rows = ours.filter(item__harvested_by=None).values(
    "variable", "raster_bounds", "item__raster_bounds", "item__bounds", "width", "height"
).annotate(files=Count("pk"), first=Min("item__time"), last=Max("item__time")).order_by("variable", "first")
for row in rows:
    edges = row["raster_bounds"] or row["item__raster_bounds"] or row["item__bounds"] or []
    grid = (row["width"], row["height"], *[round(edge, 3) for edge in edges])
    grids_of.setdefault(row["variable"], {}).setdefault(grid, []).append((row["first"], row["last"], row["files"]))

for product in DerivedProduct.objects.select_related("organisation"):
    for read in inputs(product):
        found = grids_of.get(read.variable.pk, {}) if read.variable else {}
        if len(found) > 1:
            print(f"{product.organisation.slug}/{product.slug} reads {read.variable.slug} of {read.collection.slug}:")
            for grid, spans in found.items():
                files = sum(span[2] for span in spans)
                print("  ", files, "files", min(s[0] for s in spans), "to", max(s[1] for s in spans), "on", grid)
"""


class ProductsReadingTwoGridsTests(LiveMeanTemperature):
    def test_the_guide_finds_them(self):
        shell = {"ours": Asset.objects.filter(format=Asset.Format.COG)}
        with mock.patch("builtins.print") as printed:
            exec(GUIDE, shell)
            printed.assert_not_called()
            asset = Asset.objects.get(item__time=DAYS[2], item__collection=self.collection)
            Asset.objects.filter(pk=asset.pk).update(raster_bounds=[29.5, -2.0, 34.5, 2.0])
            exec(GUIDE, shell)

        said = [" ".join(str(word) for word in call.args) for call in printed.call_args_list]
        self.assertEqual(said[0], "kenya/t2m-mean reads t2m of daily:")
        self.assertEqual(len(said), 3)
        self.assertIn("1 files 2026-01-03", said[2])

    def test_the_guide_gives_that_snippet(self):
        guide = Path(__file__).resolve().parents[5] / "docs" / "upgrade-ingestion-corrections.md"
        if not guide.exists():
            self.skipTest("only the code is mounted here, not the docs")
        self.assertIn(f"```python\n{GUIDE}```", guide.read_text())


class LoadOnSeveralGridsTests(PublishedDailyTemperature):
    """Every step of a load is read on the first one's grid, whatever its Item says (#1074)."""

    def put_on(self, day, bounds, shape=(HEIGHT, WIDTH), variable=None):
        item = self.collection.items.get(time=day)
        self.materializer.materialize_variable(
            item=item,
            variable=variable or self.variable,
            data=np.full(shape, 280.0, dtype="float32"),
            bounds=bounds,
            crs="EPSG:4326",
            timestamp=item.time,
        )
        return item

    def load(self, session, **arguments):
        context = run.RunContext(self.organisation, session)
        arguments = {"id": "models/daily", "temporal_extent": RANGE, "units": "degC", **arguments}
        return load.load_collection(context, **arguments)

    def test_a_step_of_as_many_cells_in_another_place_is_refused_by_name(self):
        self.put_on(DAYS[1], [40.0, -2.0, 45.0, 2.0])

        with values.session() as s:
            with self.assertRaisesRegex(ValueError, "on one grid at .* and on another at .*40.5") as refused:
                self.load(s)
        self.assertNotIn("upgrade", str(refused.exception))

    def test_of_grids_less_than_a_cell_apart_the_likely_cause_is_named(self):
        self.put_on(DAYS[1], [29.5, -2.0, 34.5, 2.0])

        with values.session() as s, self.assertRaisesRegex(ValueError, "before and after the upgrade .*older files"):
            self.load(s)

    def test_one_that_does_not_record_its_grid_is_refused_as_it_is_read(self):
        self.put_on(DAYS[1], [40.0, -2.0, 45.0, 2.0])
        self.collection.items.get(time=DAYS[1]).assets.update(raster_bounds=None, crs=None)
        self.collection.items.filter(time=DAYS[1]).update(bounds=[30.0, -2.0, 35.0, 2.0])

        with values.session() as s:
            cube = self.load(s)
            with self.assertRaisesRegex(ValueError, "on another at"):
                cube.compute(scheduler="synchronous")

    def test_a_local_copy_kept_from_0_to_360_is_read_from_180_west(self):
        """A harvest's copy keeps its Upstream's cells, and its values are read from 180 west (#1077)."""
        columns = np.arange(8, dtype="float32") * 45 + 22.5  # each cell holds its own longitude, 0..360
        for day in DAYS:
            self.put_on(day, [0.0, -90.0, 360.0, 90.0], (4, 8))
        item = self.collection.items.get(time=DAYS[0])
        self.materializer.materialize_variable(
            item=item,
            variable=self.variable,
            data=np.tile(columns, (4, 1)),
            bounds=[0.0, -90.0, 360.0, 90.0],
            crs="EPSG:4326",
            timestamp=item.time,
        )

        with values.session() as s:
            cube = self.load(s, units=self.variable.source_unit.symbol).compute(scheduler="synchronous")

        self.assertEqual(list(cube.x.values), [-157.5, -112.5, -67.5, -22.5, 22.5, 67.5, 112.5, 157.5])
        first = cube.sel(t=cube.t.values[0]).values[0]
        np.testing.assert_allclose(first, [202.5, 247.5, 292.5, 337.5, 22.5, 67.5, 112.5, 157.5], atol=0.01)

    def test_an_item_shared_with_a_variable_on_a_finer_grid_does_not_matter(self):
        finer = Variable.objects.create(
            collection=self.collection,
            slug="finer",
            name="Finer",
            unit=self.variable.unit,
            source_unit=self.variable.source_unit,
        )
        for day in DAYS:
            self.put_on(day, [31.0, -1.0, 33.0, 1.0], (8, 8), variable=finer)

        with values.session() as s:
            cube = self.load(s, bands=[self.variable.slug])
            np.testing.assert_allclose(cube["x"].values, [30.5, 31.5, 32.5, 33.5, 34.5])
            self.assertEqual(cube.isel(t=2).compute(scheduler="synchronous").shape, (HEIGHT, WIDTH))
            fine = self.load(s, bands=["finer"])
            np.testing.assert_allclose(fine["y"].values, np.arange(0.875, -1, -0.25))


class LoadHarvestedRemoteCogTests(PublishedDailyTemperature):
    """A harvested Item (ADR 0042) holds its extent only, no width or height: the grid is its Remote COG's."""

    def test_the_grid_is_the_remote_cogs_own(self):
        from datetime import UTC, datetime

        from georiva.core.models import Asset, Item, Variable
        from georiva.harvest.testing import FakeUpstream

        upstream = FakeUpstream()
        upstream.rasters["rain.tif"] = np.arange(12, dtype="float32").reshape(3, 4)
        with upstream.serving() as served:
            with tempfile.TemporaryDirectory() as folder:
                path = Path(folder) / "rain.tif"
                upstream._write_raster("rain.tif", path)
                href = served.put("chirps/rain.tif", path.read_bytes())
            harvested = Collection.objects.create(catalog=self.catalog, name="Rain", slug="rain")
            variable = Variable.objects.create(
                collection=harvested,
                name="Rain",
                slug="rain",
                source_unit=self.variable.source_unit,
                unit=self.variable.source_unit,
            )
            item = Item.objects.create(
                collection=harvested, time=datetime(2026, 3, 1, tzinfo=UTC), bounds=[33.0, -5.0, 42.0, 5.0]
            )
            Asset.objects.create(item=item, variable=variable, format=Asset.Format.COG, href=href, roles=["data"])
            with values.session() as s:
                cube = load.load_collection(
                    run.RunContext(self.organisation, s),
                    id="models/rain",
                    units=self.variable.source_unit.symbol,
                )
                data = cube.compute(scheduler="synchronous")
        self.assertEqual(cube.shape, (1, 3, 4))
        np.testing.assert_allclose(cube["x"].values, [34.125, 36.375, 38.625, 40.875])
        np.testing.assert_allclose(cube["y"].values, [5 - 10 / 6, 0.0, -5 + 10 / 6], atol=1e-9)
        np.testing.assert_array_equal(data.values[0], np.arange(12).reshape(3, 4))


class WhatAnOrganisationMayLoadTests(PublishedDailyTemperature):
    """A product reads its own organisation's collections and other organisations' public ones (ADR 0066 §7)."""

    def setUp(self):
        super().setUp()
        self.uganda = make_organisation("uganda")
        catalog = Catalog.objects.create(organisation=self.uganda, name="Models", slug="models", file_format="geotiff")
        publish_daily(self.materializer, catalog, "open", visibility=Collection.Visibility.PUBLIC)
        publish_daily(self.materializer, catalog, "closed", visibility=Collection.Visibility.PRIVATE)

    def test_its_own_collection_is_named_by_catalog_and_collection(self):
        self.assertEqual(load.find_collection(self.organisation, "models/daily"), self.collection)

    def test_its_own_private_or_internal_collection_is_read(self):
        Collection.objects.filter(pk=self.collection.pk).update(visibility=Collection.Visibility.INTERNAL)
        self.assertEqual(load.find_collection(self.organisation, "models/daily"), self.collection)

    def test_another_organisations_public_collection_is_read_by_its_full_name(self):
        found = load.find_collection(self.organisation, "uganda/models/open")
        self.assertEqual((found.catalog.organisation, found.slug), (self.uganda, "open"))

    def test_another_organisations_private_collection_is_not_found(self):
        with self.assertRaises(load.CollectionNotFound):
            load.find_collection(self.organisation, "uganda/models/closed")

    def test_another_organisations_collection_is_not_found_by_its_short_name(self):
        with self.assertRaises(load.CollectionNotFound):
            load.find_collection(self.uganda, "models/daily")


class RunGraphTests(PublishedDailyTemperature):
    def test_the_mean_over_t_is_one_field_in_the_unit_it_was_read_in(self):
        with values.session() as s:
            result = run.run_graph(
                reduce_over_t(units="degC"), organisation=self.organisation, session=s, parameters={"range": RANGE}
            )
        self.assertEqual(result.dims, ("y", "x"))
        self.assertEqual(result.attrs["units"], "degC")
        np.testing.assert_allclose(result.values, MEAN_DEGC, atol=1e-4)

    def test_a_sum_over_t_leaves_out_missing_values_and_of_nothing_is_no_value(self):
        for item in self.items:
            data = np.full((HEIGHT, WIDTH), 275.0, dtype="float32")
            data[0, 0] = np.nan  # no day holds a value here
            if item.time == DAYS[1]:
                data[0, 1] = np.nan
            self.materializer.materialize_variable(
                item=item,
                variable=self.variable,
                data=data,
                bounds=[30.0, -2.0, 35.0, 2.0],
                crs="EPSG:4326",
                timestamp=item.time,
            )
        graph = reduce_over_t("sum", temporal_extent=RANGE, units="K")
        with values.session() as s:
            total = run.run_graph(graph, organisation=self.organisation, session=s).values
        self.assertTrue(np.isnan(total[0, 0]))
        np.testing.assert_allclose(total[0, 1:3], [550.0, 825.0], rtol=1e-6)

    def test_a_graph_calling_an_unknown_process_does_not_run(self):
        with values.session() as s, self.assertRaises(run.UnknownProcess):
            run.run_graph(
                reduce_over_t("median", units="degC"),
                organisation=self.organisation,
                session=s,
                parameters={"range": RANGE},
            )


@process(label="Mean", group=Group.ARITHMETIC, version="2")
def mean(data, ignore_nodata=True, dimension=None):
    """A mean whose behaviour changed."""


class DigestTests(SimpleTestCase):
    """The digest covers the graph, its fixed arguments and each process's version (ADR 0066 §11)."""

    def test_it_is_the_same_for_the_same_graph_whatever_the_key_order(self):
        graph = reduce_over_t(units="degC")
        reordered = {"process_graph": dict(reversed(list(graph["process_graph"].items())))}

        self.assertEqual(run.digest(graph, {"range": RANGE}), run.digest(reordered, {"range": RANGE}))

    def test_it_changes_with_the_graph(self):
        self.assertNotEqual(
            run.digest(reduce_over_t("mean", units="degC")), run.digest(reduce_over_t("max", units="degC"))
        )

    def test_it_changes_with_the_unit_a_load_reads_in(self):
        self.assertNotEqual(run.digest(reduce_over_t(units="degC")), run.digest(reduce_over_t(units="K")))

    def test_it_changes_with_the_fixed_arguments(self):
        graph = reduce_over_t(units="degC")
        self.assertNotEqual(run.digest(graph, {"range": RANGE}), run.digest(graph, {"range": [RANGE[0], None]}))

    def test_it_changes_with_a_process_version(self):
        graph = reduce_over_t(units="degC")
        bumped = ProcessRegistry()
        bumped.register(mean)

        self.assertNotEqual(run.digest(graph), run.digest(graph, registry=bumped))

    def test_a_graph_calling_an_unknown_process_has_none(self):
        with self.assertRaises(run.UnknownProcess):
            run.digest(reduce_over_t("median", units="degC"))
