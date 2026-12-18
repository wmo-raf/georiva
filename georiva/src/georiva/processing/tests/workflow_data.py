"""Small real rasters for workflow tests: three published daily fields, held in Kelvin and served in °C."""

from datetime import UTC, datetime
from unittest import mock

import numpy as np

from georiva.core.models import Catalog, Collection, Item, Unit, Variable
from georiva.core.storage import storage
from georiva.core.tests.test_asset_deletion import AssetsBucketTestCase
from georiva.ingestion.asset_writer import AssetWriter
from georiva.ingestion.materialization import AssetMaterializer
from georiva.organisations.testing import make_organisation

HEIGHT, WIDTH = 4, 5
BOUNDS = [30.0, -2.0, 35.0, 2.0]
DAYS = [datetime(2026, 1, day, tzinfo=UTC) for day in (1, 2, 3)]
#: Day d holds 270 + d K everywhere, but for one cell that is missing on day 2.
KELVIN = [np.full((HEIGHT, WIDTH), 270.0 + d, dtype="float32") for d in (1, 2, 3)]
KELVIN[1][0, 0] = np.nan
#: The mean over the three days in °C; the missing cell averages days 1 and 3.
MEAN_DEGC = np.full((HEIGHT, WIDTH), 272.0 - 273.15, dtype="float32")
#: The maximum over the three days in °C.
MAX_DEGC = np.full((HEIGHT, WIDTH), 273.0 - 273.15, dtype="float32")
#: The range the three days are in, and a fourth published day is not.
RANGE = ["2026-01-01T00:00:00Z", "2026-01-04T00:00:00Z"]


def reduce_over_t(reducer="mean", *, collection_id="models/daily", temporal_extent=None, units=None):
    """A graph loading ``collection_id`` and reducing it over ``t`` with ``reducer``."""
    load = {
        "id": collection_id,
        "temporal_extent": temporal_extent if temporal_extent is not None else {"from_parameter": "range"},
        "bands": ["t2m"],
    }
    if units:
        load["units"] = units
    return {
        "process_graph": {
            "load": {"process_id": "load_collection", "arguments": load},
            "reduce": {
                "process_id": "reduce_dimension",
                "arguments": {
                    "data": {"from_node": "load"},
                    "dimension": "t",
                    "reducer": {
                        "process_graph": {
                            "r": {
                                "process_id": reducer,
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


def publish_daily(materializer, catalog, slug="daily", *, visibility=None):
    """A collection of the three days and one outside the range, in ``catalog``."""
    extra = {"visibility": visibility} if visibility else {}
    collection = Collection.objects.create(catalog=catalog, name=slug.title(), slug=slug, **extra)
    variable = Variable.objects.create(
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
    items = []
    late = datetime(2026, 1, 9, tzinfo=UTC)
    for day, data in [*zip(DAYS, KELVIN, strict=True), (late, KELVIN[0])]:
        item = Item.objects.create(collection=collection, time=day, bounds=BOUNDS, width=WIDTH, height=HEIGHT)
        materializer.materialize_variable(
            item=item,
            variable=variable,
            data=data,
            bounds=BOUNDS,
            crs="EPSG:4326",
            timestamp=day,
            checksum=f"{catalog.organisation.slug}/{slug}/{day:%Y%m%d}",
        )
        items.append(item)
    return collection, variable, items[:3]


class PublishedDailyTemperature(AssetsBucketTestCase):
    """Organisation ``kenya`` publishes ``models/daily``: three days in the range and one after it."""

    def setUp(self):
        super().setUp()
        storage.forget_buckets()
        self.addCleanup(storage.forget_buckets)
        reading = mock.patch("georiva.core.storage.asset_location.storage", mock.Mock(assets=self.bucket))
        reading.start()
        self.addCleanup(reading.stop)
        writing = mock.patch.object(type(storage), "assets", new_callable=mock.PropertyMock, return_value=self.bucket)
        writing.start()
        self.addCleanup(writing.stop)

        self.organisation = make_organisation("kenya")
        self.catalog = Catalog.objects.create(
            organisation=self.organisation, name="Models", slug="models", file_format="geotiff"
        )
        self.materializer = AssetMaterializer(AssetWriter(self.bucket))
        self.collection, self.variable, self.items = publish_daily(self.materializer, self.catalog)
