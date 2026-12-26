"""The Time and Areas processes a threshold product is made of (ADR 0066 §20, §24; #1024)."""

from types import SimpleNamespace

import numpy as np
import pandas as pd
import xarray as xr
from django.test import SimpleTestCase
from shapely.geometry import box, shape

from georiva.processing.workflows import areas
from georiva.processing.workflows import time as time_processes
from georiva.processing.workflows.processes import Kind, process_registry

RUN = pd.Timestamp("2026-03-01T00:00")
STEPS = pd.DatetimeIndex([RUN + pd.Timedelta(hours=h) for h in (6, 12, 18, 24, 30, 36, 42, 48)])
X = 30.0 + 0.05 * (np.arange(20) + 0.5)
Y = 1.0 - 0.05 * (np.arange(20) + 0.5)


def running_total(per_step):
    """A ``t, y, x`` running total from the run's start: each step adds ``per_step[i]`` everywhere."""
    totals = np.cumsum(np.asarray(per_step, dtype="float32"))
    data = np.broadcast_to(totals[:, None, None], (len(totals), len(Y), len(X))).copy()
    return xr.DataArray(
        data,
        dims=("t", "y", "x"),
        coords={"t": STEPS[: len(totals)], "y": Y, "x": X},
        attrs={"units": "mm", "time_statistic": "sum", "statistic_window": "run_start", "crs": "EPSG:4326"},
    )


def field(values, units="mm"):
    return xr.DataArray(
        np.asarray(values, dtype="float32"), dims=("y", "x"), coords={"y": Y, "x": X}, attrs={"units": units}
    )


def disc(cx, cy, radius, peak):
    xx, yy = np.meshgrid(X, Y)
    return np.clip(peak * (1 - np.hypot(xx - cx, yy - cy) / radius), 0, None)


class DeaccumulateTests(SimpleTestCase):
    def test_each_step_holds_what_fell_since_the_step_before(self):
        amounts = time_processes.deaccumulate(running_total([1, 2, 3, 4, 5, 6, 7, 8]))
        np.testing.assert_allclose(amounts.isel(y=0, x=0).values, [1, 2, 3, 4, 5, 6, 7, 8])
        self.assertEqual(list(amounts["t"].values), list(STEPS.values))

    def test_it_says_it_is_no_longer_a_running_total(self):
        amounts = time_processes.deaccumulate(running_total([1, 2]))
        self.assertEqual(amounts.attrs["statistic_window"], "preceding_interval")
        self.assertEqual(amounts.attrs["units"], "mm")

    def test_it_refuses_what_is_not_a_running_total(self):
        cube = running_total([1, 2])
        cube.attrs["statistic_window"] = "preceding_interval"
        with self.assertRaisesMessage(ValueError, "running total"):
            time_processes.deaccumulate(cube)


class DeaccumulateATotalThatResetsTests(SimpleTestCase):
    """A total that starts again every six hours, as NOAA's GFS and GEFS write rain (#1037)."""

    #: One cell of a GFS run at +1h … +12h, in mm: it resets after +6h.
    SAWTOOTH = {1: 28.8, 2: 69.1, 3: 106.7, 4: 125.4, 5: 141.4, 6: 156.1, 7: 9.8, 8: 12.0, 9: 12.0, 12: 15.0}

    def cube(self, totals, **attrs):
        data = np.broadcast_to(np.array(list(totals.values()), dtype="float32")[:, None, None], (len(totals), 2, 2))
        return xr.DataArray(
            data.copy(),
            dims=("t", "y", "x"),
            coords={"t": [RUN + pd.Timedelta(hours=h) for h in totals], "y": Y[:2], "x": X[:2]},
            attrs={
                "units": "mm",
                "time_statistic": "sum",
                "statistic_window": "since_reset",
                "statistic_reset_hours": 6,
                "reference_time": "2026-03-01T00:00:00Z",
                **attrs,
            },
        )

    def fell(self, totals, **attrs):
        return time_processes.deaccumulate(self.cube(totals, **attrs))

    def test_each_step_holds_what_fell_since_the_step_before(self):
        amounts = self.fell(self.SAWTOOTH)

        np.testing.assert_allclose(
            amounts.isel(y=0, x=0).values, [28.8, 40.3, 37.6, 18.7, 16.0, 14.7, 9.8, 2.2, 0.0, 3.0], atol=1e-4
        )
        self.assertEqual(amounts.attrs["statistic_window"], "preceding_interval")
        self.assertNotIn("statistic_reset_hours", amounts.attrs)

    def test_a_window_over_two_resets_totals_what_fell_not_the_totals(self):
        window = ["2026-03-01T00:00:00Z", "2026-03-01T12:00:00Z"]
        total = time_processes.window_statistic(self.fell(self.SAWTOOTH), window, "sum")

        self.assertAlmostEqual(float(total.isel(y=0, x=0)), 156.1 + 15.0, places=3)

    def test_steps_further_apart_that_hold_each_reset(self):
        amounts = self.fell({3: 5.0, 6: 8.0, 9: 1.0, 12: 4.0})

        np.testing.assert_allclose(amounts.isel(y=0, x=0).values, [5, 3, 1, 3])

    def test_a_place_with_no_value_at_the_reset_has_one_after_it(self):
        cube = self.cube({3: 5.0, 6: 8.0, 9: 1.0})
        cube[1, 0, 0] = np.nan

        np.testing.assert_allclose(
            time_processes.deaccumulate(cube).isel(y=0, x=0).values, [5, np.nan, 1], equal_nan=True
        )

    def test_the_hours_count_from_the_runs_start_not_the_clock(self):
        # A 03 UTC run: its +6h is 09 UTC.
        cube = self.cube({3: 5.0, 6: 8.0, 9: 1.0}, reference_time="2026-03-01T03:00:00Z")
        cube = cube.assign_coords(t=cube["t"] + np.timedelta64(3, "h"))

        np.testing.assert_allclose(time_processes.deaccumulate(cube).isel(y=0, x=0).values, [5, 3, 1])

    def test_a_run_missing_the_step_a_total_reset_at_is_refused_naming_it(self):
        for held in ({3: 5.0, 9: 1.0}, {9: 1.0, 12: 2.0}):
            with self.subTest(held), self.assertRaisesMessage(ValueError, "holds no step at +6h"):
                self.fell(held)

    def test_it_takes_one_run(self):
        cube = self.cube({3: 5.0})
        del cube.attrs["reference_time"]
        with self.assertRaisesMessage(ValueError, "forecast run"):
            time_processes.deaccumulate(cube)

    def test_a_mean_that_resets_is_no_running_total(self):
        with self.assertRaisesMessage(ValueError, "running total"):
            self.fell({3: 5.0}, time_statistic="mean")


class WindowStatisticTests(SimpleTestCase):
    def test_a_window_holds_the_steps_after_its_start_up_to_its_end(self):
        amounts = time_processes.deaccumulate(running_total([1, 2, 3, 4, 5, 6, 7, 8]))
        first = time_processes.window_statistic(amounts, ["2026-03-01T00:00:00Z", "2026-03-02T00:00:00Z"], "sum")
        second = time_processes.window_statistic(amounts, ["2026-03-02T00:00:00Z", "2026-03-03T00:00:00Z"], "sum")
        self.assertEqual(float(first.isel(y=0, x=0)), 1 + 2 + 3 + 4)
        self.assertEqual(float(second.isel(y=0, x=0)), 5 + 6 + 7 + 8)
        self.assertEqual(first.dims, ("y", "x"))

    def test_the_other_statistics(self):
        cube = running_total([1, 2, 3, 4])
        window = ["2026-03-01T00:00:00Z", "2026-03-02T00:00:00Z"]
        statistic = time_processes.window_statistic
        got = {s: float(statistic(cube, window, s).isel(y=0, x=0)) for s in ("max", "min", "mean")}
        self.assertEqual(got, {"max": 10.0, "min": 1.0, "mean": 5.0})

    def test_a_window_with_no_steps_is_refused(self):
        with self.assertRaisesMessage(ValueError, "no time step"):
            time_processes.window_statistic(running_total([1]), ["2026-03-05T00:00:00Z", "2026-03-06T00:00:00Z"], "sum")


class ContourAreasTests(SimpleTestCase):
    def test_a_feature_per_level_with_what_is_inside(self):
        result = areas.contour_areas(field(disc(30.5, 0.5, 0.4, 120)), levels=[30, 50, 100], direction="above")
        document = result.feature_collection()
        self.assertEqual([f["properties"]["level"] for f in document["features"]], [30, 50, 100])
        self.assertTrue(all(shape(f["geometry"]).is_valid for f in document["features"]))
        outer, inner = (shape(f["geometry"]) for f in document["features"][:2])
        self.assertTrue(outer.contains(inner))
        summary = result.summary()
        self.assertFalse(summary["empty"])
        level_100 = summary["levels"][2]
        self.assertEqual(level_100["polygons"], 1)
        self.assertGreater(level_100["area_km2"], 0)
        self.assertGreaterEqual(level_100["max"], 100)

    def test_a_level_that_is_the_highest_class_has_its_area(self):
        classes = np.zeros((20, 20))
        classes[5:10, 5:10] = 3
        summary = areas.contour_areas(field(classes, units="1"), levels=[3]).summary()
        self.assertFalse(summary["empty"])
        self.assertEqual((summary["levels"][0]["polygons"], summary["levels"][0]["max"]), (1, 3.0))

    def test_whole_cells_are_drawn_when_asked_for(self):
        classes = np.full((20, 20), 2.0)
        classes[5:8, 5:8] = classes[15, 15] = 3
        drawn = areas.contour_areas(field(classes, units="1"), levels=[3], outline="cells")
        self.assertAlmostEqual(drawn.levels[0].shape.area / 0.05**2, 10, places=5)
        level = drawn.summary()["levels"][0]
        self.assertEqual((level["polygons"], level["max"], level["min"]), (2, 3.0, 3.0))

    def test_the_outline_is_smooth_unless_asked_otherwise(self):
        data = field(disc(30.5, 0.5, 0.4, 120))
        unsaid = areas.contour_areas(data, levels=[50]).feature_collection()
        self.assertEqual(unsaid, areas.contour_areas(data, levels=[50], outline="smooth").feature_collection())
        self.assertNotEqual(unsaid, areas.contour_areas(data, levels=[50], outline="cells").feature_collection())

    def test_an_outline_it_does_not_know_is_refused(self):
        with self.assertRaisesMessage(ValueError, "The outline is"):
            areas.contour_areas(field(np.zeros((20, 20))), levels=[1], outline="round")

    def test_products_made_before_the_outline_was_a_choice_are_not_rebuilt(self):
        """What it computes without the argument is unchanged, so its version is too: a version is in every digest."""
        self.assertEqual(process_registry.get("contour_areas").version, "2")

    def test_nothing_above_any_level_is_empty(self):
        summary = areas.contour_areas(field(np.zeros((20, 20))), levels=[30, 50], direction="above").summary()
        self.assertTrue(summary["empty"])
        self.assertEqual(
            summary["levels"],
            [
                {"level": 30, "polygons": 0, "area_km2": 0.0, "max": None, "min": None, "empty": True},
                {"level": 50, "polygons": 0, "area_km2": 0.0, "max": None, "min": None, "empty": True},
            ],
        )

    def test_below(self):
        dip = field(-disc(30.5, 0.5, 0.4, 3.0), units="1")
        summary = areas.contour_areas(dip, levels=[-1.5], direction="below").summary()
        self.assertEqual(summary["levels"][0]["polygons"], 1)
        self.assertLess(summary["levels"][0]["min"], -2.5)

    def test_it_takes_one_field(self):
        with self.assertRaisesMessage(ValueError, "one field"):
            areas.contour_areas(running_total([1, 2]), levels=[1], direction="above")

    def test_it_is_registered_as_making_areas_from_a_raster(self):
        entry = process_registry.get("contour_areas")
        self.assertEqual((entry.accepts, entry.produces), (Kind.RASTER, Kind.VECTOR))
        self.assertEqual(process_registry.get("clean_polygons").accepts, Kind.VECTOR)


class CleanPolygonsTests(SimpleTestCase):
    def run_context(self, boundary=None):
        return SimpleNamespace(boundary=boundary)

    def test_holes_off_and_specks_dropped_at_every_level(self):
        xx, yy = np.meshgrid(X, Y)
        distance = np.hypot(xx - 30.4, yy - 0.5)
        ring = np.where((distance > 0.1) & (distance < 0.3), 100.0, 0.0)
        ring[2, 17] = 100.0  # a speck
        raw = areas.contour_areas(field(ring), levels=[50], direction="above")
        self.assertEqual(raw.summary()["levels"][0]["polygons"], 2)
        cleaned = areas.clean_polygons(self.run_context(), raw, min_area_km2=200, holes=False)
        geometry = shape(cleaned.feature_collection()["features"][0]["geometry"])
        self.assertEqual(len(geometry.geoms), 1)
        self.assertEqual(len(geometry.geoms[0].interiors), 0)

    def test_gaps_narrower_than_the_kilometres_given_are_closed_and_no_wider_ones(self):
        blocks = np.zeros((20, 20))
        blocks[5:15, 2:8] = blocks[5:15, 10:16] = 100.0
        raw = areas.contour_areas(field(blocks), levels=[100])
        # Drawn at the outer cells' centres, three cells of 5.56 km apart.
        for close_km, polygons in ((10, 2), (16, 2), (18, 1)):
            with self.subTest(close_km=close_km):
                cleaned = areas.clean_polygons(self.run_context(), raw, close_km=close_km)
                self.assertEqual(cleaned.summary()["levels"][0]["polygons"], polygons)

    def test_clipped_to_the_boundary_of_the_run(self):
        raw = areas.contour_areas(field(disc(30.5, 0.5, 0.4, 100)), levels=[50], direction="above")
        cleaned = areas.clean_polygons(self.run_context(box(30.0, 0.0, 30.5, 1.0)), raw)
        self.assertLessEqual(shape(cleaned.feature_collection()["features"][0]["geometry"]).bounds[2], 30.5 + 1e-9)
        unclipped = areas.clean_polygons(self.run_context(box(30.0, 0.0, 30.5, 1.0)), raw, clip=False)
        self.assertGreater(shape(unclipped.feature_collection()["features"][0]["geometry"]).bounds[2], 30.6)

    def test_the_maximum_inside_is_of_what_is_left(self):
        values = np.maximum(disc(30.3, 0.5, 0.3, 100), disc(30.825, 0.225, 0.06, 500))
        raw = areas.contour_areas(field(values), levels=[50], direction="above")
        self.assertEqual(raw.summary()["levels"][0]["max"], 500)
        cleaned = areas.clean_polygons(self.run_context(), raw, min_area_km2=200)
        self.assertLess(cleaned.summary()["levels"][0]["max"], 101)
