"""Small real rasters for workflow tests: three published daily fields, held in Kelvin and served in °C."""

from datetime import UTC, datetime
from pathlib import Path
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


class LiveMeanTemperature(PublishedDailyTemperature):
    """A live product of ``models/daily``, its mean over the three days in its range, as the engine runs it.

    ``engine`` is the product as the engine sees it; ``unit`` its one unit, not run yet.
    """

    def setUp(self):
        super().setUp()
        from georiva.processing import products

        self.product = products.new_product(
            organisation=self.organisation,
            name="Mean temperature",
            slug="t2m-mean",
            graph=reduce_over_t("mean"),
            arguments={"range": RANGE},
            output_variable="t2m",
        )
        products.publish(self.product)
        self.product.refresh_from_db()
        self.engine_type = self.product.engine_type
        self.engine = products.product_units(self.engine_type)
        (self.unit,) = products.units(self.product)

    def run_unit(self, **kwargs):
        from georiva.processing.engine import run_unit

        return run_unit(self.engine, self.unit, **kwargs)

    def failing(self, error="the workflow failed"):
        """Its compute raising ``error``, as a broken input or process would."""
        return mock.patch("georiva.processing.workflows.run.run_graph", side_effect=RuntimeError(error))


# ---- dekadal rainfall over a baseline: the CHIRPS normal's parity data (#1018's reference arrays) ----

#: The spike's saved arrays: ``series`` (30 years of 11–20 June, mm, 6 x 7), ``series_time`` and
#: ``normal``, the old CHIRPS climatology recipe's normal of them.
CHIRPS_REFERENCE = np.load(Path(__file__).parent / "fixtures" / "chirps_reference.npz")
#: 1991 up to 2021: the baseline 1991–2020.
BASELINE_RANGE = ["1991-01-01T00:00:00Z", "2021-01-01T00:00:00Z"]
DEKAD_16 = {"resolution": "dekad", "index": 16}
DEKAD_17 = {"resolution": "dekad", "index": 17}


def publish_dekadal(materializer, catalog, slug="chirps-dekadal"):
    """A dekadal rainfall collection: the reference's 30 years of 11–20 June (dekad 17), and the
    same at ten times the rain on 1–10 June (dekad 16). One more year, 2021, is outside the baseline."""
    collection = Collection.objects.create(
        catalog=catalog, name="CHIRPS Dekadal", slug=slug, time_resolution=Collection.TimeResolution.DEKADAL
    )
    variable = Variable.objects.create(
        collection=collection,
        name="Precipitation",
        slug="precip",
        source_unit=unit("mm"),
        unit=unit("mm"),
        time_statistic=Variable.TimeStatistic.SUM,
        statistic_window=Variable.StatisticWindow.PRECEDING_INTERVAL,
        value_min=0.0,
        value_max=1000.0,
    )
    series = CHIRPS_REFERENCE["series"]
    height, width = series.shape[1:]
    bounds = [30.0, -6.0, 37.0, 0.0]
    fields = []
    for year, data in zip(range(1991, 2022), [*series, series[0] + 100], strict=True):
        fields.append((datetime(year, 6, 11, tzinfo=UTC), data))
        fields.append((datetime(year, 6, 1, tzinfo=UTC), data * 10))
    items = {}
    for moment, data in fields:
        item = Item.objects.create(collection=collection, time=moment, bounds=bounds, width=width, height=height)
        materializer.materialize_variable(
            item=item,
            variable=variable,
            data=data,
            bounds=bounds,
            crs="EPSG:4326",
            timestamp=moment,
            checksum=f"{slug}/{moment:%Y%m%d}",
        )
        items[moment] = item
    return collection, variable, items


def slot_normal_graph(collection_id="chirps/chirps-dekadal"):
    """A graph: the normal of ``collection_id`` per calendar slot, over the product's range."""
    return {
        "process_graph": {
            "load": {
                "process_id": "load_collection",
                "arguments": {"id": collection_id, "bands": ["precip"], "temporal_extent": {"from_parameter": "range"}},
            },
            "normal": {
                "process_id": "slot_normal",
                "arguments": {
                    "data": {"from_node": "load"},
                    "slot": {"from_parameter": "slot"},
                    "min_count": {"from_parameter": "min_count"},
                },
                "result": True,
            },
        }
    }


class PublishedDekadalRainfall(PublishedDailyTemperature):
    """Organisation ``kenya`` also publishes ``chirps/chirps-dekadal``: 31 years of two June dekads."""

    def setUp(self):
        super().setUp()
        self.chirps = Catalog.objects.create(
            organisation=self.organisation, name="CHIRPS", slug="chirps", file_format="geotiff"
        )
        self.rainfall, self.precip, self.rain_items = publish_dekadal(self.materializer, self.chirps)


def slot_anomaly_graph(collection_id="chirps/chirps-dekadal", normal_id="chirps/dekadal-normal"):
    """A graph: each arriving period of ``collection_id`` against the normal of its slot in ``normal_id``."""
    return {
        "process_graph": {
            "value": {
                "process_id": "load_collection",
                "description": "The period that arrived",
                "arguments": {
                    "id": collection_id,
                    "bands": ["precip"],
                    "temporal_extent": {"from_parameter": "period"},
                },
            },
            "normal": {
                "process_id": "load_collection",
                "description": "The normal of every calendar slot",
                # Its unit is given: the normal's collection is made when its product first runs.
                "arguments": {"id": normal_id, "bands": ["precip"], "units": "mm"},
            },
            "anomaly": {
                "process_id": "slot_anomaly",
                "arguments": {
                    "data": {"from_node": "value"},
                    "normal": {"from_node": "normal"},
                    "relative": {"from_parameter": "relative"},
                },
                "result": True,
            },
        }
    }


#: A dekad after the baseline: 11–20 June 2022, the reference's arriving ``value``.
ARRIVING = datetime(2022, 6, 11, tzinfo=UTC)


def arrive(materializer, collection, variable, moment=ARRIVING, data=None):
    """A new period of ``collection`` published as ingestion publishes one, announced as it announces it."""
    from georiva.ingestion.domain_signals import items_published

    data = CHIRPS_REFERENCE["value"] if data is None else data
    height, width = data.shape
    bounds = [30.0, -6.0, 37.0, 0.0]
    item = Item.objects.create(collection=collection, time=moment, bounds=bounds, width=width, height=height)
    materializer.materialize_variable(
        item=item,
        variable=variable,
        data=data,
        bounds=bounds,
        crs="EPSG:4326",
        timestamp=moment,
        checksum=f"{collection.slug}/{moment:%Y%m%d}/{float(np.nansum(data))}",
    )
    items_published.send(sender=None, collection=collection, items=[item])
    return item


# ---- a forecast run's running total of rain: what areas above thresholds are drawn on (#1024) ----

#: A 1° square of 0.05° cells; the run at 00 UTC on 1 March 2026, six-hourly to 48 h.
FORECAST_BOUNDS = [30.0, 0.0, 31.0, 1.0]
FORECAST_SIZE = 20
RUN_TIME = datetime(2026, 3, 1, tzinfo=UTC)
LEAD_HOURS = (6, 12, 18, 24, 30, 36, 42, 48)


def rain_blob(peak, cx=30.5, cy=0.5, radius=0.4):
    """Rain falling off from ``peak`` mm at ``(cx, cy)`` to none ``radius`` degrees away."""
    step = (FORECAST_BOUNDS[2] - FORECAST_BOUNDS[0]) / FORECAST_SIZE
    x = FORECAST_BOUNDS[0] + step * (np.arange(FORECAST_SIZE) + 0.5)
    y = FORECAST_BOUNDS[3] - step * (np.arange(FORECAST_SIZE) + 0.5)
    xx, yy = np.meshgrid(x, y)
    return np.clip(peak * (1 - np.hypot(xx - cx, yy - cy) / radius), 0, None).astype("float32")


#: Six-hourly rain of the run: 40 mm at the centre in each step of the first day, none on the second.
SIX_HOURLY = [rain_blob(40.0)] * 4 + [np.zeros((FORECAST_SIZE, FORECAST_SIZE), dtype="float32")] * 4


def publish_forecast_run(
    materializer, collection, variable, run_time=RUN_TIME, six_hourly=SIX_HOURLY, reset_hours=None
):
    """One run of ``collection``: its running total since the run's start — or since its last reset,
    every ``reset_hours`` — step by step."""
    from datetime import timedelta

    from georiva.ingestion.models import RunIngestion

    items = []
    total = np.zeros((FORECAST_SIZE, FORECAST_SIZE), dtype="float32")
    for hours, amount in zip(LEAD_HOURS, six_hourly, strict=True):
        begins = reset_hours and (hours - LEAD_HOURS[0]) % reset_hours == 0
        total = amount if begins else total + amount
        moment = run_time + timedelta(hours=hours)
        item = Item.objects.create(
            collection=collection,
            time=moment,
            reference_time=run_time,
            bounds=FORECAST_BOUNDS,
            width=FORECAST_SIZE,
            height=FORECAST_SIZE,
        )
        materializer.materialize_variable(
            item=item,
            variable=variable,
            data=total.copy(),
            bounds=FORECAST_BOUNDS,
            crs="EPSG:4326",
            timestamp=moment,
            checksum=f"{collection.slug}/{run_time:%Y%m%d%H}/{hours}",
        )
        items.append(item)
    run = RunIngestion.objects.create(collection=collection, reference_time=run_time)
    return run, items


class PublishedForecastRainfall(PublishedDailyTemperature):
    """Organisation ``kenya`` also publishes ``ecmwf/aifs-tp``: AIFS-like total precipitation, a
    running total since each run's start, in mm. One run, 00 UTC 1 March 2026, to 48 h."""

    def setUp(self):
        super().setUp()
        self.ecmwf = Catalog.objects.create(
            organisation=self.organisation, name="ECMWF", slug="ecmwf", file_format="grib2"
        )
        self.forecast = Collection.objects.create(
            catalog=self.ecmwf, name="AIFS total precipitation", slug="aifs-tp", is_forecast=True
        )
        self.tp = Variable.objects.create(
            collection=self.forecast,
            name="Total precipitation",
            slug="tp",
            source_unit=unit("mm"),
            unit=unit("mm"),
            standard_name="precipitation_amount",
            time_statistic=Variable.TimeStatistic.SUM,
            statistic_window=Variable.StatisticWindow.RUN_START,
            value_min=0.0,
            value_max=1000.0,
        )
        self.run, self.run_items = publish_forecast_run(self.materializer, self.forecast, self.tp)


# ---- a monthly series and the old climatology recipe's products of it (#1031) ----

#: ``series`` (72 months of 2001–2006, mm, 4 x 5: one cell always dry, one missing a month in four, one never
#: observed) and ``series_time``, with the core climatology recipe's outputs of it: ``value_annual``,
#: ``value_jja``, ``value_djf`` and ``trend_annual``, ``trend_son`` over 2001–2006; ``anomaly_mam`` and
#: ``relative_anomaly_mam`` of 2004–2006 against the baseline 2001–2003.
CLIMATOLOGY_REFERENCE = np.load(Path(__file__).parent / "fixtures" / "climatology_reference.npz")


def publish_monthly(materializer, catalog, slug="rain-monthly"):
    """A monthly rainfall collection holding the climatology reference's series."""
    collection = Collection.objects.create(
        catalog=catalog, name="Monthly rainfall", slug=slug, time_resolution=Collection.TimeResolution.MONTHLY
    )
    variable = Variable.objects.create(
        collection=collection,
        name="Rainfall",
        slug="rain",
        standard_name="precipitation_amount",
        source_unit=unit("mm"),
        unit=unit("mm"),
        time_statistic=Variable.TimeStatistic.SUM,
        statistic_window=Variable.StatisticWindow.PRECEDING_INTERVAL,
        value_min=0.0,
        value_max=500.0,
    )
    series = CLIMATOLOGY_REFERENCE["series"]
    height, width = series.shape[1:]
    bounds = [30.0, -4.0, 35.0, 0.0]
    for when, data in zip(CLIMATOLOGY_REFERENCE["series_time"], series, strict=True):
        moment = datetime.fromisoformat(str(when)).replace(tzinfo=UTC)
        item = Item.objects.create(collection=collection, time=moment, bounds=bounds, width=width, height=height)
        materializer.materialize_variable(
            item=item,
            variable=variable,
            data=data,
            bounds=bounds,
            crs="EPSG:4326",
            timestamp=moment,
            checksum=f"{slug}/{moment:%Y%m}",
        )
    return collection, variable


class PublishedMonthlyRainfall(PublishedDailyTemperature):
    """Organisation ``kenya`` also publishes ``climate/rain-monthly``: six years of monthly rainfall."""

    def setUp(self):
        super().setUp()
        self.climate = Catalog.objects.create(
            organisation=self.organisation, name="Climate", slug="climate", file_format="geotiff"
        )
        self.monthly, self.rain = publish_monthly(self.materializer, self.climate)


# ---- SPI-3 from parameters fitted once (#1028) ----


def spi_fit_graph(collection_id="climate/rain-monthly"):
    """Each place's 3-month totals over the range, fitted per calendar slot."""
    return {
        "process_graph": {
            "load": {
                "process_id": "load_collection",
                "arguments": {"id": collection_id, "bands": ["rain"], "temporal_extent": {"from_parameter": "range"}},
            },
            "total": {
                "process_id": "rolling_sum",
                "arguments": {"data": {"from_node": "load"}, "size": {"from_parameter": "lookback"}},
            },
            "fit": {
                "process_id": "spi_fit",
                # As few wet totals as xclim fits, the parity reference: ten calibration years here.
                "arguments": {
                    "data": {"from_node": "total"},
                    "slot": {"from_parameter": "slot"},
                    "method": "ML",
                    "min_wet": 2,
                },
                "result": True,
            },
        }
    }


def spi_graph(collection_id="climate/rain-monthly"):
    """Each arriving month's 3-month total against the fit of its month; the fit's loads are wired in."""
    fit = {"process_id": "load_collection", "arguments": {"id": "", "bands": []}}
    return {
        "process_graph": {
            "value": {
                "process_id": "load_collection",
                "arguments": {"id": collection_id, "bands": ["rain"], "temporal_extent": {"from_parameter": "period"}},
            },
            "total": {
                "process_id": "rolling_sum",
                "arguments": {"data": {"from_node": "value"}, "size": {"from_parameter": "lookback"}},
            },
            "alpha": {**fit, "arguments": {"id": "", "bands": ["alpha"]}},
            "beta": {**fit, "arguments": {"id": "", "bands": ["beta"]}},
            "prob_zero": {**fit, "arguments": {"id": "", "bands": ["prob_zero"]}},
            "spi": {
                "process_id": "spi",
                "arguments": {
                    "data": {"from_node": "total"},
                    "alpha": {"from_node": "alpha"},
                    "beta": {"from_node": "beta"},
                    "prob_zero": {"from_node": "prob_zero"},
                },
                "result": True,
            },
        }
    }
