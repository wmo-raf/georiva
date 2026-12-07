"""Point and area timeseries over local COGs, answered by Direct read (#897, #901).

Each local asset's bytes are a small tiled GeoTIFF in an assets bucket on a
real filesystem; everything from the request down to the range read is real.
No virtual-Zarr manifest exists: a series is read from the assets in its window.
"""

import os
import shutil
import tempfile
from datetime import UTC, datetime
from unittest import mock

import numpy
import rasterio
from django.apps import apps
from django.conf import settings
from django.contrib.auth import get_user_model
from django.test import TestCase, override_settings
from django.urls import reverse
from rasterio.transform import from_bounds

from georiva.core.models import Asset, Catalog, Collection, Item, Unit, Variable
from georiva.core.storage import Bucket, BucketType
from georiva.harvest.tests.support import nothing_written
from georiva.organisations.models import Organisation
from georiva.organisations.testing import dial_org, join_org

ORG = "kenya"

#: A 10×10 grid of one-degree cells over lon 33..43, lat -5..5.
BOUNDS = (33.0, -5.0, 43.0, 5.0)
SIZE = 10
NODATA = -9999.0

#: Inside the cell in column 3: its value is the grid's base + 3.
POINT = {"lat": 0.5, "lon": 36.5}

#: Covers the centres of columns 1 and 2, rows either side of the equator.
AREA = {
    "type": "Polygon",
    "coordinates": [[[34.0, -1.0], [36.0, -1.0], [36.0, 1.0], [34.0, 1.0], [34.0, -1.0]]],
}


def at(day: int, hour: int = 0) -> datetime:
    return datetime(2026, 3, day, hour, tzinfo=UTC)


def grid(base: float) -> numpy.ndarray:
    """Every cell holds ``base`` plus its column index."""
    return (base + numpy.tile(numpy.arange(SIZE, dtype="float32"), (SIZE, 1))).astype("float32")


def no_manifest() -> None:
    """Remove any virtual-Zarr manifest a signal made: Direct read consults none."""
    try:
        apps.get_model("virtual_zarr", "VirtualZarrManifest").objects.all().delete()
    except LookupError:
        pass


class LocalCollectionMixin:
    """A Collection of local COGs in an assets bucket on disk, and a record of which were opened."""

    def setUp(self):
        super().setUp()
        self.tmp = tempfile.mkdtemp(prefix="georiva-assets-")
        self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)
        override = override_settings(
            STORAGES={
                **settings.STORAGES,
                "georiva-assets": {
                    "BACKEND": "django.core.files.storage.FileSystemStorage",
                    "OPTIONS": {"location": self.tmp, "base_url": "/assets/"},
                },
            }
        )
        override.enable()
        self.addCleanup(override.disable)
        self.bucket = Bucket(BucketType.ASSETS, "georiva-assets")
        self.opened: list[str] = []
        bucket_open = self.bucket.open_raster

        def open_raster(key):
            self.opened.append(key)
            return bucket_open(key)

        self.bucket.open_raster = open_raster
        self.enterContext(mock.patch("georiva.core.storage.asset_location.storage", mock.Mock(assets=self.bucket)))

        dial_org(self.client, ORG)
        self.organisation = Organisation.objects.get(slug=ORG)
        catalog = Catalog.objects.create(
            organisation=self.organisation, name="NWP", slug="nwp", file_format=Catalog.FileFormat.GEOTIFF
        )
        self.collection = Collection.objects.create(catalog=catalog, name="Surface", slug="surface")
        celsius, _ = Unit.objects.get_or_create(symbol="C", defaults={"name": "Celsius"})
        self.variable = Variable.objects.create(
            collection=self.collection,
            name="Temperature",
            slug="t2",
            source_unit=celsius,
            unit=celsius,
            value_min=-50,
            value_max=50,
        )

    def add_step(self, time: datetime, base: float, *, reference_time: datetime | None = None) -> Asset:
        """A local COG of :func:`grid` (``base``) at ``time``, as ingestion would have written it."""
        run = reference_time.strftime("%Y%m%dT%H") if reference_time else "none"
        key = f"{ORG}/nwp/surface/t2/{time:%Y/%m/%d}/t2_{time:%H%M%S}_{run}.tif"
        path = os.path.join(self.tmp, key)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with rasterio.open(
            path,
            "w",
            driver="GTiff",
            width=SIZE,
            height=SIZE,
            count=1,
            dtype="float32",
            crs="EPSG:4326",
            nodata=NODATA,
            transform=from_bounds(*BOUNDS, SIZE, SIZE),
            tiled=True,
            blockxsize=16,
            blockysize=16,
        ) as dst:
            dst.write(grid(base), 1)
        item, _ = Item.objects.get_or_create(
            collection=self.collection,
            time=time,
            reference_time=reference_time,
            defaults={"bounds": list(BOUNDS)},
        )
        asset = Asset.objects.create(item=item, variable=self.variable, format=Asset.Format.COG, href=key)
        no_manifest()
        return asset

    def point(self, **params):
        return self.client.get(reverse("timeseries:point"), {"variable": "nwp/surface/t2", **POINT, **params})

    def area(self, **body):
        return self.client.post(
            reverse("timeseries:area"),
            {"variable": "nwp/surface/t2", "geometry": AREA, **body},
            content_type="application/json",
        )

    def values(self, response):
        self.assertEqual(response.status_code, 200, response.content)
        return [(row["time"][:13], row["value"]) for row in response.json()["data"]]


class PointTimeseriesOverLocalCogsTests(LocalCollectionMixin, TestCase):
    def test_it_answers_the_value_under_the_point_at_each_local_timestep(self):
        self.add_step(at(1), 10.0)
        self.add_step(at(2), 20.0)

        self.assertEqual(self.values(self.point()), [("2026-03-01T00", 13.0), ("2026-03-02T00", 23.0)])

    def test_overlapping_runs_answer_one_value_per_valid_time_from_the_newest_run(self):
        older, newer = at(1, 0), at(1, 12)
        self.add_step(at(1, 12), 10.0, reference_time=older)
        self.add_step(at(2, 0), 20.0, reference_time=older)
        self.add_step(at(2, 0), 50.0, reference_time=newer)
        self.add_step(at(2, 12), 60.0, reference_time=newer)

        self.assertEqual(
            self.values(self.point()),
            [("2026-03-01T12", 13.0), ("2026-03-02T00", 53.0), ("2026-03-02T12", 63.0)],
        )

    def test_a_time_range_reads_only_the_assets_inside_it(self):
        self.add_step(at(1), 10.0)
        inside = self.add_step(at(2), 20.0)

        response = self.point(time_start="2026-03-02T00:00:00Z", time_end="2026-03-05T00:00:00Z")

        self.assertEqual(self.values(response), [("2026-03-02T00", 23.0)])
        self.assertEqual(self.opened, [inside.href])

    def test_a_point_on_a_nodata_cell_has_no_value_at_that_timestep(self):
        holed = self.add_step(at(1), 10.0)
        self.add_step(at(2), 20.0)
        with rasterio.open(os.path.join(self.tmp, holed.href), "r+") as dst:
            data = dst.read(1)
            data[:, 3] = NODATA
            dst.write(data, 1)

        self.assertEqual(self.values(self.point()), [("2026-03-02T00", 23.0)])

    def test_a_range_holding_no_timestep_answers_empty(self):
        self.add_step(at(1), 10.0)

        response = self.point(time_start="2027-01-01T00:00:00Z", time_end="2027-02-01T00:00:00Z")

        self.assertEqual(self.values(response), [])
        self.assertEqual(response.json()["count"], 0)
        self.assertEqual(self.opened, [])

    def test_a_variable_with_no_assets_at_all_answers_empty(self):
        self.assertEqual(self.values(self.point()), [])

    def test_answering_writes_nothing_and_computes_nothing(self):
        self.add_step(at(1), 10.0)

        with nothing_written(self):
            self.values(self.point())


class AreaTimeseriesOverLocalCogsTests(LocalCollectionMixin, TestCase):
    def test_it_aggregates_the_cells_inside_the_polygon_at_each_local_timestep(self):
        self.add_step(at(1), 10.0)
        self.add_step(at(2), 20.0)

        self.assertEqual(self.values(self.area()), [("2026-03-01T00", 11.5), ("2026-03-02T00", 21.5)])

    def test_it_honours_the_aggregation_asked_for(self):
        self.add_step(at(1), 10.0)

        self.assertEqual(self.values(self.area(aggregation="max")), [("2026-03-01T00", 12.0)])

    def test_overlapping_runs_answer_one_value_per_valid_time_from_the_newest_run(self):
        self.add_step(at(2), 20.0, reference_time=at(1, 0))
        self.add_step(at(2), 50.0, reference_time=at(1, 12))

        self.assertEqual(self.values(self.area()), [("2026-03-02T00", 51.5)])

    def test_an_empty_window_answers_empty(self):
        self.assertEqual(self.values(self.area(time_start="2027-01-01T00:00:00Z")), [])


@override_settings(GEORIVA_TIMESERIES_MAX_DIRECT_ASSETS=2)
class DirectReadStepCapTests(LocalCollectionMixin, TestCase):
    """One request reads at most GEORIVA_TIMESERIES_MAX_DIRECT_ASSETS local timesteps,
    counted after the newest run wins (#902)."""

    def assertRefused(self, response):
        self.assertEqual(response.status_code, 400, response.content)
        detail = response.json()["detail"]
        self.assertIn("2 timesteps", detail)
        self.assertIn("time_start", detail)
        self.assertIn("time_end", detail)
        self.assertIn("Full Zarr", detail)
        self.assertEqual(self.opened, [])

    def test_a_point_over_more_local_timesteps_than_the_cap_is_refused_and_reads_nothing(self):
        for day in (1, 2, 3):
            self.add_step(at(day), 10.0 * day)

        self.assertRefused(self.point())

    def test_an_area_over_more_local_timesteps_than_the_cap_is_refused_and_reads_nothing(self):
        for day in (1, 2, 3):
            self.add_step(at(day), 10.0 * day)

        self.assertRefused(self.area())

    def test_a_request_at_exactly_the_cap_is_answered(self):
        self.add_step(at(1), 10.0)
        self.add_step(at(2), 20.0)

        self.assertEqual(self.values(self.point()), [("2026-03-01T00", 13.0), ("2026-03-02T00", 23.0)])
        self.assertEqual(self.values(self.area()), [("2026-03-01T00", 11.5), ("2026-03-02T00", 21.5)])

    def test_runs_overlapping_at_a_valid_time_count_once(self):
        # Four assets, two valid times: the older run's are never read, so they do not count.
        for reference_time, base in ((at(1, 0), 10.0), (at(1, 12), 50.0)):
            self.add_step(at(2, 0), base, reference_time=reference_time)
            self.add_step(at(2, 12), base + 10, reference_time=reference_time)

        self.assertEqual(self.values(self.point()), [("2026-03-02T00", 53.0), ("2026-03-02T12", 63.0)])

    def test_narrowing_the_range_under_the_cap_is_answered(self):
        for day in (1, 2, 3):
            self.add_step(at(day), 10.0 * day)

        response = self.point(time_start="2026-03-02T00:00:00Z")

        self.assertEqual(self.values(response), [("2026-03-02T00", 23.0), ("2026-03-03T00", 33.0)])


class ServedUnitTests(LocalCollectionMixin, TestCase):
    def test_the_series_is_in_the_served_unit_and_names_it(self):
        # Stored in mm, served in cm (ADR 0046 §11).
        self.variable.source_unit, _ = Unit.objects.get_or_create(symbol="mm", defaults={"name": "Millimetre"})
        self.variable.unit, _ = Unit.objects.get_or_create(symbol="cm", defaults={"name": "Centimetre"})
        self.variable.save()
        self.add_step(at(1), 10.0)

        for response in (self.point(), self.area()):
            with self.subTest(response.request["PATH_INFO"]):
                self.assertEqual(response.json()["units"], "cm")
        self.assertEqual([(t, round(v, 4)) for t, v in self.values(self.point())], [("2026-03-01T00", 1.3)])
        self.assertEqual([(t, round(v, 4)) for t, v in self.values(self.area())], [("2026-03-01T00", 1.15)])


class VisibilityTests(LocalCollectionMixin, TestCase):
    def setUp(self):
        super().setUp()
        Collection.objects.filter(pk=self.collection.pk).update(visibility=Collection.Visibility.PRIVATE)
        self.add_step(at(1), 10.0)

    def test_a_private_collection_is_refused_to_a_non_member(self):
        for response in (self.point(), self.area()):
            with self.subTest(response.request["PATH_INFO"]):
                self.assertEqual(response.status_code, 400)
        self.assertEqual(self.opened, [])

    def test_a_private_collection_answers_a_member(self):
        member = get_user_model().objects.create_user(username="member", password="pw")
        join_org(member, ORG)
        self.client.force_login(member)

        self.assertEqual(self.values(self.point()), [("2026-03-01T00", 13.0)])
