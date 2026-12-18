"""An openEO process graph run to a registered Item (ADR 0066; spike #1018).

Three daily fields of a published collection, held in Kelvin and served in °C,
are loaded by GeoRiva's ``load_collection`` and averaged over ``t``; the result is
written through the Derivation Engine. Every value is read through
``georiva.core.values``.
"""

from datetime import UTC, datetime
from unittest import mock

import numpy as np

from georiva.core import values
from georiva.core.models import Asset, Catalog, Collection, Item, Unit, Variable
from georiva.core.storage import storage
from georiva.core.tests.test_asset_deletion import AssetsBucketTestCase
from georiva.ingestion.asset_writer import AssetWriter
from georiva.ingestion.materialization import AssetMaterializer
from georiva.organisations.testing import make_organisation
from georiva.processing.models import DerivationLink, DerivationRun
from georiva.processing.tasks import run_graph_unit_task
from georiva.processing.workflows import load, run
from georiva.processing.workflows.engine_unit import make_unit

HEIGHT, WIDTH = 4, 5
BOUNDS = [30.0, -2.0, 35.0, 2.0]
DAYS = [datetime(2026, 1, day, tzinfo=UTC) for day in (1, 2, 3)]
#: Day d holds 270 + d K everywhere, but for one cell that is missing on day 2.
KELVIN = [np.full((HEIGHT, WIDTH), 270.0 + d, dtype="float32") for d in (1, 2, 3)]
KELVIN[1][0, 0] = np.nan
#: The mean over the three days in °C; the missing cell averages days 1 and 3.
MEAN_DEGC = np.full((HEIGHT, WIDTH), 272.0 - 273.15, dtype="float32")

MEAN_OVER_T = {
    "process_graph": {
        "load": {
            "process_id": "load_collection",
            "arguments": {
                "id": "models/daily",
                "spatial_extent": None,
                "temporal_extent": ["2026-01-01T00:00:00Z", "2026-01-04T00:00:00Z"],
                "bands": ["t2m"],
            },
        },
        "mean": {
            "process_id": "reduce_dimension",
            "arguments": {
                "data": {"from_node": "load"},
                "dimension": "t",
                "reducer": {
                    "process_graph": {
                        "m": {
                            "process_id": "mean",
                            "arguments": {"data": {"from_parameter": "data"}},
                            "result": True,
                        }
                    }
                },
            },
            "result": True,
        },
    }
}


def unit(symbol):
    found, _ = Unit.objects.get_or_create(symbol=symbol, defaults={"name": symbol})
    return found


class PublishedDailyTemperature(AssetsBucketTestCase):
    def setUp(self):
        super().setUp()
        storage.forget_buckets()
        self.addCleanup(storage.forget_buckets)
        reading = mock.patch("georiva.core.storage.asset_location.storage", mock.Mock(assets=self.bucket))
        reading.start()
        self.addCleanup(reading.stop)

        self.organisation = make_organisation("kenya")
        self.catalog = Catalog.objects.create(
            organisation=self.organisation, name="Models", slug="models", file_format="geotiff"
        )
        collection = Collection.objects.create(catalog=self.catalog, name="Daily", slug="daily")
        self.variable = Variable.objects.create(
            collection=collection,
            name="2 m temperature",
            slug="t2m",
            source_unit=unit("K"),
            unit=unit("degC"),
            time_statistic=Variable.TimeStatistic.MEAN,
            statistic_window=Variable.StatisticWindow.PRECEDING_INTERVAL,
            value_min=233.15,
            value_max=323.15,
        )
        materializer = AssetMaterializer(AssetWriter(self.bucket))
        self.items = []
        for day, data in zip(DAYS, KELVIN, strict=True):
            item = Item.objects.create(collection=collection, time=day, bounds=BOUNDS, width=WIDTH, height=HEIGHT)
            materializer.materialize_variable(
                item=item, variable=self.variable, data=data, bounds=BOUNDS, crs="EPSG:4326", timestamp=day
            )
            self.items.append(item)
        # An Item outside the temporal extent, which no load reads.
        late = Item.objects.create(
            collection=collection, time=datetime(2026, 1, 9, tzinfo=UTC), bounds=BOUNDS, width=WIDTH, height=HEIGHT
        )
        materializer.materialize_variable(
            item=late, variable=self.variable, data=KELVIN[0], bounds=BOUNDS, crs="EPSG:4326", timestamp=late.time
        )


class LoadCollectionTests(PublishedDailyTemperature):
    def load(self, session, **arguments):
        arguments.setdefault("id", "models/daily")
        arguments.setdefault("temporal_extent", ["2026-01-01T00:00:00Z", "2026-01-04T00:00:00Z"])
        return load.load_collection(self.organisation, session, **arguments)

    def test_a_collection_loads_as_a_lazy_t_y_x_cube_of_its_items_in_the_extent(self):
        with values.session() as s:
            cube = self.load(s)
            self.assertEqual(cube.dims, ("t", "y", "x"))
            self.assertEqual(cube.shape, (3, HEIGHT, WIDTH))
            self.assertIsNotNone(cube.chunks, "the cube is backed by dask, read when computed")
            days = [str(t) for t in cube["t"].values.astype("datetime64[D]")]
            self.assertEqual(days, [d.date().isoformat() for d in DAYS])

    def test_its_values_are_in_the_served_unit_and_its_attributes_say_so(self):
        with values.session() as s:
            cube = self.load(s)
            self.assertEqual(cube.attrs["units"], "degC")
            self.assertEqual(cube.attrs["time_statistic"], "mean")
            self.assertEqual(cube.attrs["statistic_window"], "preceding_interval")
            # Computed in this thread, as a run computes it: a read on another thread has a database
            # connection of its own, outside this test's transaction.
            last = cube.isel(t=2).compute(scheduler="synchronous")
            np.testing.assert_allclose(last.values, 273.0 - 273.15, atol=1e-4)

    def test_its_coordinates_are_the_cell_centres_north_first(self):
        with values.session() as s:
            cube = self.load(s)
        np.testing.assert_allclose(cube["x"].values, [30.5, 31.5, 32.5, 33.5, 34.5])
        np.testing.assert_allclose(cube["y"].values, [1.5, 0.5, -0.5, -1.5])

    def test_a_collection_of_another_organisation_is_not_found(self):
        other = make_organisation("uganda")
        with values.session() as s, self.assertRaises(load.CollectionNotFound):
            load.load_collection(other, s, id="models/daily")


class RunGraphTests(PublishedDailyTemperature):
    def test_the_mean_over_t_is_one_field_in_the_unit_it_was_read_in(self):
        with values.session() as s:
            result = run.run_graph(MEAN_OVER_T, organisation=self.organisation, session=s)
        self.assertEqual(result.dims, ("y", "x"))
        self.assertEqual(result.attrs["units"], "degC")
        np.testing.assert_allclose(result.values, MEAN_DEGC, atol=1e-4)


class GraphTaskTests(PublishedDailyTemperature):
    def setUp(self):
        super().setUp()
        self.output = Collection.objects.create(catalog=self.catalog, name="Mean", slug="t2m-mean")
        self.unit = make_unit(
            graph=MEAN_OVER_T,
            organisation_id=self.organisation.pk,
            output_collection_id=self.output.pk,
            output_variable="t2m",
            time=DAYS[0],
        )
        writing = mock.patch.object(type(storage), "assets", new_callable=mock.PropertyMock, return_value=self.bucket)
        writing.start()
        self.addCleanup(writing.stop)

    def test_the_task_is_on_the_processing_queue(self):
        self.assertEqual(run_graph_unit_task.queue, "georiva-processing")

    def test_a_graph_run_registers_an_item_with_a_cog_in_the_result_unit(self):
        outcome = run_graph_unit_task.apply(args=[self.unit]).get()

        self.assertEqual(outcome["status"], "completed")
        item = Item.objects.get(pk=outcome["item_id"])
        self.assertEqual((item.collection, item.time), (self.output, DAYS[0]))
        asset = Asset.objects.get(item=item)
        self.assertEqual(asset.format, Asset.Format.COG)
        self.assertEqual((asset.variable.source_unit.symbol, asset.variable.unit.symbol), ("degC", "degC"))
        np.testing.assert_allclose(values.field(asset).data, MEAN_DEGC, atol=1e-4)
        self.assertEqual([round(b, 6) for b in item.bounds], BOUNDS)

    def test_the_item_is_linked_to_the_items_it_was_derived_from(self):
        outcome = run_graph_unit_task.apply(args=[self.unit]).get()

        sources = set(
            DerivationLink.objects.filter(derived_item_id=outcome["item_id"]).values_list("source_item_id", flat=True)
        )
        self.assertEqual(sources, {item.pk for item in self.items})

    def test_a_second_run_over_the_same_inputs_changes_nothing(self):
        run_graph_unit_task.apply(args=[self.unit]).get()
        again = run_graph_unit_task.apply(args=[self.unit]).get()

        self.assertEqual(again["status"], "skipped")
        self.assertEqual(DerivationRun.objects.count(), 1)
