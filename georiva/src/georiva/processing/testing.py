"""Published rainfall, and products run on it, for tests of product templates. Part of the plugin API.

A plugin tests its templates here: publish real COGs on disk (``PublishedDekadalRainfall``,
``PublishedLongMonthlyRainfall``), have units run where they are queued (``run_units_inline``),
and announce a new period as ingestion would (``arrive``). What only core's own tests use stays in
``processing/tests/workflow_data.py``.
"""

import warnings
from datetime import UTC, datetime
from pathlib import Path
from unittest import mock

import numpy as np
import pandas as pd
import xarray as xr

from georiva.core.models import Catalog, Collection, Item, Unit, Variable
from georiva.core.storage import storage
from georiva.core.testing import AssetsBucketTestCase
from georiva.events.context import ensure_context
from georiva.ingestion.asset_writer import AssetWriter
from georiva.ingestion.materialization import AssetMaterializer
from georiva.organisations.testing import make_organisation
from georiva.processing.models import DerivedProduct
from georiva.processing.workflows.climate import xclim_stats


def run_queued_unit(**kwargs):
    """Run a product's unit task now, given what it was queued with; another engine type's is not run."""
    from georiva.processing.tasks import run_unit_task

    if kwargs["engine_type"].startswith(DerivedProduct.ORIGIN_PREFIX):
        with ensure_context(actor="test"):
            return run_unit_task.apply(kwargs=kwargs)
    return None


def run_units_inline(test):
    """For the rest of ``test``, a product's unit runs where it is queued: nothing waits for a worker."""
    dispatching = mock.patch("georiva.processing.tasks.run_unit_task.delay", side_effect=run_queued_unit)
    dispatching.start()
    test.addCleanup(dispatching.stop)


def unit(symbol):
    """The Unit with this symbol, made if it is not there."""
    found, _ = Unit.objects.get_or_create(symbol=symbol, defaults={"name": symbol})
    return found


class PublishingTestCase(AssetsBucketTestCase):
    """Organisation ``kenya``, whose published assets are real COGs on disk, written by ``materializer``."""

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
        self.materializer = AssetMaterializer(AssetWriter(self.bucket))


# ---- dekadal rainfall over a baseline, with the old CHIRPS recipes' outputs of it (#1018) ----

#: The spike's saved arrays: ``series`` (30 years of 11–20 June, mm, 6 x 7), ``series_time`` and ``normal``,
#: the old CHIRPS climatology recipe's normal of them; ``value``, a later dekad, with the old anomaly
#: recipe's ``anomaly`` and ``relative_anomaly`` of it.
CHIRPS_REFERENCE = np.load(Path(__file__).parent / "tests" / "fixtures" / "chirps_reference.npz")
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


class PublishedDekadalRainfall(PublishingTestCase):
    """Organisation ``kenya`` publishes ``chirps/chirps-dekadal``: 31 years of two June dekads."""

    def setUp(self):
        super().setUp()
        self.chirps = Catalog.objects.create(
            organisation=self.organisation, name="CHIRPS", slug="chirps", file_format="geotiff"
        )
        self.rainfall, self.precip, self.rain_items = publish_dekadal(self.materializer, self.chirps)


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


# ---- monthly rainfall long enough to fit SPI to (#1028) ----

MONTHS = pd.date_range("2001-01-01", "2011-07-01", freq="MS")
CALIBRATION = ["2001-01-01T00:00:00Z", "2011-01-01T00:00:00Z"]
JUNE, JULY = {"resolution": "month", "index": 6}, {"resolution": "month", "index": 7}
MONTHLY_BOUNDS = [30.0, -3.0, 34.0, 0.0]


def long_monthly_rainfall():
    """Monthly rain, mm, 3 x 4; one place always dry, one dry about one month in three."""
    rng = np.random.default_rng(11)
    data = rng.gamma(2.0, 40.0, size=(len(MONTHS), 3, 4)).astype("float32")
    data[:, 0, 0] = 0.0
    data[rng.random(len(MONTHS)) < 0.35, 0, 1] = 0.0
    return data


def xclim_spi(data):
    """SPI-3 by xclim directly, fitted over 2001–2010: the independent reference."""
    standardized_index = xclim_stats().standardized_index
    pr = xr.DataArray(data.astype("float64"), dims=("time", "y", "x"), coords={"time": MONTHS}, attrs={"units": "mm"})
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        index = standardized_index(
            pr,
            freq=None,
            window=3,
            dist="gamma",
            method="ML",
            zero_inflated=True,
            fitkwargs={"floc": 0},
            cal_start="2001-01-01",
            cal_end="2010-12-31",
        )
    return index


class PublishedLongMonthlyRainfall(PublishingTestCase):
    """Organisation ``kenya`` publishes ``climate/rain-monthly``: rain from 2001 to July 2011, long enough
    to fit a distribution to. ``data`` is what was published."""

    def setUp(self):
        super().setUp()
        self.climate = climate = Catalog.objects.create(
            organisation=self.organisation, name="Climate", slug="climate", file_format="geotiff"
        )
        self.monthly = Collection.objects.create(
            catalog=climate, name="Monthly rain", slug="rain-monthly", time_resolution=Collection.TimeResolution.MONTHLY
        )
        self.rain = rain = Variable.objects.create(
            collection=self.monthly,
            name="Rainfall",
            slug="rain",
            source_unit=unit("mm"),
            unit=unit("mm"),
            time_statistic=Variable.TimeStatistic.SUM,
            statistic_window=Variable.StatisticWindow.PRECEDING_INTERVAL,
            value_min=0.0,
            value_max=2000.0,
        )
        self.data = long_monthly_rainfall()
        for moment, field in zip(MONTHS, self.data, strict=True):
            moment = moment.to_pydatetime().replace(tzinfo=UTC)
            item = Item.objects.create(collection=self.monthly, time=moment, bounds=MONTHLY_BOUNDS, width=4, height=3)
            self.materializer.materialize_variable(
                item=item,
                variable=rain,
                data=field,
                bounds=MONTHLY_BOUNDS,
                crs="EPSG:4326",
                timestamp=moment,
                checksum=f"rain/{moment:%Y%m}",
            )
