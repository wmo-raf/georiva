"""A Timeseries store holds one grid: a Variable on another is refused, never answered in the wrong place (#1074)."""

import rasterio
from django.test import TestCase
from rasterio.transform import from_bounds

from georiva.analysis.timeseries.tests import SIZE, at, grid
from georiva.core.models import Variable
from georiva.timeseries_store.models import TimeseriesStore

from .support import FullZarrCollectionMixin

RUN = at(1, 0)


class AVariableOnAnotherGridTests(FullZarrCollectionMixin, TestCase):
    """``rh`` has as many cells as ``t2``, ten degrees further east."""

    def setUp(self):
        super().setUp()
        self.humidity = Variable.objects.create(
            collection=self.collection,
            name="Humidity",
            slug="rh",
            source_unit=self.variable.source_unit,
            unit=self.variable.unit,
            value_min=-50,
            value_max=50,
        )
        self.add_run(RUN, {at(1, 0): 10.0, at(1, 6): 20.0})
        for hour, base in ((0, 1.0), (6, 2.0)):
            asset = self.add_step(at(1, hour), base, reference_time=RUN, variable=self.humidity)
            with self.bucket.open_raster(asset.href) as src:
                west, south, east, north = src.bounds
                profile = src.profile
            profile["transform"] = from_bounds(west + 10, south, east + 10, north, SIZE, SIZE)
            with rasterio.open(f"{self.tmp}/{asset.href}", "w", **profile) as out:
                out.write(grid(base), 1)

    def store(self):
        return TimeseriesStore.objects.get(collection=self.collection)

    def test_the_run_is_not_written_and_is_answered_from_its_cogs(self):
        self.close_run(RUN)

        self.assertEqual(self.store().committed_runs, {})
        self.assertIn("other cells than the store's", self.store().error)
        self.assertEqual(self.values(self.point()), [("2026-03-01T00", 13.0), ("2026-03-01T06", 23.0)])

    def test_left_out_of_the_store_the_others_are_written(self):
        Variable.objects.filter(pk=self.humidity.pk).update(in_timeseries_store=False)

        self.close_run(RUN)

        self.assertEqual(self.store().held_variables, ["t2"])
        self.opened.clear()
        self.assertEqual(self.values(self.point()), [("2026-03-01T00", 13.0), ("2026-03-01T06", 23.0)])
        self.assertEqual(self.opened, [])
