"""A forecast Collection on Full Zarr answers area series from its Timeseries store (#908, ADR 0058).

Over the Timeseries API: what it answers, and which COGs it opened to answer.
"""

import os

import rasterio
from django.test import TestCase

from georiva.analysis.timeseries.tests import NODATA, at
from georiva.core.values.session import AGGREGATIONS

from .support import FullZarrCollectionMixin

RUN = at(1, 0)
NEWER = at(1, 12)

#: Wholly east of the 33..43 grid.
OUTSIDE = {
    "type": "Polygon",
    "coordinates": [[[50.0, -1.0], [52.0, -1.0], [52.0, 1.0], [50.0, 1.0], [50.0, -1.0]]],
}

#: Over the grid's north-east corner and past it: only the cells inside the grid count.
OVER_THE_EDGE = {
    "type": "Polygon",
    "coordinates": [[[40.0, 3.0], [45.0, 3.0], [45.0, 7.0], [40.0, 7.0], [40.0, 3.0]]],
}


def rounded(series):
    return [(t, round(v, 4)) for t, v in series]


class CommittedRunAreaTests(FullZarrCollectionMixin, TestCase):
    def setUp(self):
        super().setUp()
        holed = self.add_step(at(1, 6), 20.0, reference_time=RUN)
        self.add_run(RUN, {at(1, 0): 10.0, at(1, 12): 30.0})
        # A hole inside the polygon: no value there, on either read.
        with rasterio.open(os.path.join(self.tmp, holed.href), "r+") as dst:
            data = dst.read(1)
            data[4, 1] = NODATA
            dst.write(data, 1)

    def test_a_committed_runs_area_series_opens_no_cog_and_equals_direct_read_for_every_aggregation(self):
        direct = {aggregation: self.values(self.area(aggregation=aggregation)) for aggregation in AGGREGATIONS}
        self.assertEqual(direct["mean"][0], ("2026-03-01T00", 11.5))

        self.close_run(RUN)
        self.opened.clear()

        for aggregation in AGGREGATIONS:
            with self.subTest(aggregation):
                stored = self.values(self.area(aggregation=aggregation))
                self.assertEqual(rounded(stored), rounded(direct[aggregation]))
                self.assertEqual(len(stored), 3)
        self.assertEqual(self.opened, [])

    def test_a_polygon_outside_the_grid_answers_no_values_as_on_direct(self):
        direct = self.values(self.area(geometry=OUTSIDE))
        self.close_run(RUN)
        self.opened.clear()

        self.assertEqual(direct, [])
        self.assertEqual(self.values(self.area(geometry=OUTSIDE)), [])
        self.assertEqual(self.opened, [])

    def test_a_polygon_over_the_grids_edge_counts_only_the_cells_inside_it(self):
        direct = self.values(self.area(geometry=OVER_THE_EDGE, aggregation="sum"))
        self.close_run(RUN)
        self.opened.clear()

        self.assertEqual(self.values(self.area(geometry=OVER_THE_EDGE, aggregation="sum")), direct)
        self.assertEqual(self.opened, [])


class MixedRunsAreaTests(FullZarrCollectionMixin, TestCase):
    """RUN (day 1 00Z) is closed and committed; NEWER (day 1 12Z), still open, overlaps it from 12Z on."""

    def test_committed_and_uncommitted_runs_stitch_with_the_newest_run_winning(self):
        self.add_run(RUN, {at(1, 0): 10.0, at(1, 12): 20.0, at(2, 0): 30.0})
        self.close_run(RUN)
        self.add_run(NEWER, {at(1, 12): 50.0, at(2, 0): 60.0, at(2, 12): 70.0})
        self.open_run(NEWER)
        self.opened.clear()

        self.assertEqual(
            self.values(self.area()),
            [("2026-03-01T00", 11.5), ("2026-03-01T12", 51.5), ("2026-03-02T00", 61.5), ("2026-03-02T12", 71.5)],
        )
        self.assertEqual(len(self.opened), 3)
        self.assertTrue(all(key.endswith("_20260301T12.tif") for key in self.opened))

        self.assertEqual(
            self.values(self.area(reference_time=RUN.isoformat(), aggregation="max")),
            [("2026-03-01T00", 12.0), ("2026-03-01T12", 22.0), ("2026-03-02T00", 32.0)],
        )
        self.assertEqual(len(self.opened), 3)
