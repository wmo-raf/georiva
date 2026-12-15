"""What an area map shows and in which colours, as its request answers it (#991, spec #990)."""

from unittest import mock

import numpy as np
from adminboundarymanager.models import AdminBoundary
from django.contrib.gis.geos import MultiPolygon, Polygon
from django.core.cache import cache
from django.test import TestCase, override_settings
from django.urls import reverse
from rasterio.transform import from_bounds

from georiva.analysis.zonal_stats import service
from georiva.core import style_application
from georiva.core.models import (
    AreaStyle,
    Asset,
    Collection,
    ColorRamp,
    ColorRampStop,
    Unit,
    Variable,
    VariableStyle,
)
from georiva.organisations.testing import dial_org, make_org_tree, make_organisation

BLACK, WHITE = [0, 0, 0, 255], [255, 255, 255, 255]
RED, GREEN, BLUE = [255, 0, 0, 255], [0, 255, 0, 255], [0, 0, 255, 255]
CLEAR = [0, 0, 0, 0]


def unit(symbol):
    found, _ = Unit.objects.get_or_create(symbol=symbol, defaults={"name": f"test {symbol}"})
    return found


@override_settings(ALLOWED_HOSTS=["*"])
class AreaMapTests(TestCase):
    """Two areas of 200 one-degree cells each; every cell of one holds ``west``, of the other ``east``."""

    def setUp(self):
        for forget in (service._shapes_held.clear, lambda: cache.delete_pattern("area-statistics*")):
            forget()
            self.addCleanup(forget)
        dial_org(self.client, "kenya")
        for west, east in ((-10, 0), (0, 10)):
            AdminBoundary.objects.create(
                name_0="Testland", gid_0="TST", level=1, geom=MultiPolygon(Polygon.from_bbox((west, -10, east, 10)))
            )
        tree = make_org_tree(make_organisation("kenya"))
        self.variable, self.asset = tree["variable"], tree["asset"]
        Collection.objects.filter(pk=tree["collection"].pk).update(
            boundary_stats_timing="on_view", boundary_stats_levels=[1], visibility="public"
        )
        Asset.objects.filter(pk=self.asset.pk).update(format=Asset.Format.COG)
        self.change(name="Precipitation")
        self.west, self.east = 1.0, 3.0
        patcher = mock.patch.object(service, "read_band", side_effect=self.read_band)
        self.read = patcher.start()
        self.addCleanup(patcher.stop)

    def read_band(self, location):
        data = np.full((40, 40), self.west, dtype="float32")
        data[:, 20:] = self.east
        return service.Band(data=data, transform=from_bounds(-20, -20, 20, 20, 40, 40), crs="EPSG:4326")

    def change(self, **fields):
        Variable.objects.filter(pk=self.variable.pk).update(**fields)
        self.variable = Variable.objects.get(pk=self.variable.pk)

    def units(self, source, served):
        self.variable.unit = unit(served)
        self.variable.correct_source_unit(unit(source))
        self.variable.save()

    def store_in_kelvin(self):
        self.units("K", "degC")

    def style(self, *stops, **fields):
        return VariableStyle.objects.create(
            variable=self.variable,
            name="Official",
            slug="official",
            is_default=True,
            stops=[{"value": value, "color": color} for value, color in stops],
            **fields,
        )

    def area_style(self, *stops, **fields):
        return AreaStyle.objects.create(
            variable=self.variable, stops=[{"value": value, "color": color} for value, color in stops], **fields
        )

    def ramp(self, *hexes, positions=None, name="Test ramp"):
        ramp = ColorRamp.objects.create(name=name)
        for order, color in enumerate(hexes):
            ColorRampStop.objects.create(
                ramp=ramp, hex_value=color, sort_order=order, position=positions[order] if positions else None
            )
        return ramp

    def ramp_style(self, *hexes, positions=None, **fields):
        ramp = self.ramp(*hexes, positions=positions)
        style = style_application.start_from_ramp(ramp, self.variable, mode="continuous", steps=None)
        VariableStyle.objects.filter(pk=style.pk).update(**fields)

    def ask(self):
        response = self.client.post(
            reverse("area-statistics"), {"asset": self.asset.pk, "level": 1}, content_type="application/json"
        )
        self.assertEqual(response.status_code, 200, response.content)
        return response.json()

    # -- the statistic -------------------------------------------------------

    def test_a_variable_shows_the_mean_until_told_otherwise(self):
        answer = self.ask()

        self.assertEqual(answer["statistic"], "mean")
        self.assertEqual(answer["statistic_label"], "Mean")
        self.assertEqual(answer["unit"], "C")
        self.assertEqual(answer["legend"]["title"], "Mean precipitation by area")
        self.assertEqual(answer["legend"]["note"], "")

    def test_another_statistic_is_named_and_nothing_is_computed_again(self):
        first = self.ask()
        for statistic, label, title in (
            ("min", "Minimum", "Minimum precipitation by area"),
            ("max", "Maximum", "Maximum precipitation by area"),
            ("sum", "Sum of grid cells", "Sum of grid cells, precipitation by area"),
        ):
            with self.subTest(statistic):
                self.change(area_statistic=statistic)
                answer = self.ask()

                self.assertEqual(answer["statistic"], statistic)
                self.assertEqual(answer["statistic_label"], label)
                self.assertEqual(answer["legend"]["title"], title)
                self.assertFalse(answer["computed"])
                self.assertEqual(answer["version"], first["version"])
        self.assertEqual(self.read.call_count, 1)

    def test_an_abbreviation_keeps_its_capitals_in_the_title(self):
        self.change(name="CAPE")

        self.assertEqual(self.ask()["legend"]["title"], "Mean CAPE by area")

    # -- mean, min and max: the default style ---------------------------------

    def test_without_a_style_it_is_grey_over_the_variables_range(self):
        for curve in ("linear", "sqrt"):
            with self.subTest(curve):
                self.change(scale_type=curve)
                answer = self.ask()

                self.assertEqual(answer["stops"][0], [0.0, BLACK])
                self.assertEqual(answer["stops"][5], [25.0, [128, 128, 128, 255]])
                self.assertEqual(answer["stops"][-1], [50.0, WHITE])
                # Grey runs evenly over the values, whatever the curve, and the legend says so.
                self.assertIn([0.5, 25.0], answer["legend"]["ticks"])

    def test_mean_min_and_max_take_the_default_styles_stops_in_the_served_unit(self):
        self.store_in_kelvin()
        self.style((263.15, "#0000ff"), (303.15, "#ff0000"))
        for statistic in ("mean", "min", "max"):
            with self.subTest(statistic):
                self.change(area_statistic=statistic)
                answer = self.ask()

                self.assertEqual(answer["unit"], "degC")
                self.assertEqual(answer["stops"], [[-10.0, BLUE], [30.0, RED]])
                self.assertEqual(answer["legend"]["ticks"], [[0.0, -10.0], [1.0, 30.0]])
                self.assertEqual(answer["legend"]["note"], "")

    def test_a_stepped_style_keeps_its_bands(self):
        self.style((0, "#0000ff"), (5, "#0000ff"), (5, "#ff0000"), (50, "#ff0000"))

        answer = self.ask()

        self.assertEqual(answer["stops"], [[0, BLUE], [5, BLUE], [5, RED], [50, RED]])
        self.assertTrue(answer["legend"]["stepped"])

    def test_values_a_style_leaves_undrawn_are_undrawn_here_too(self):
        self.style((5, "#0000ff"), (50, "#ff0000"), under="transparent", over="transparent")

        answer = self.ask()

        self.assertEqual(answer["stops"], [[5, CLEAR], [5, BLUE], [50, RED], [50, CLEAR]])
        self.assertEqual(answer["legend"]["under"], "transparent")
        self.assertEqual(answer["legend"]["ticks"], [[0.0, 5.0], [1.0, 50.0]])

    # -- sum: stretched over the map ------------------------------------------

    def test_a_sum_stretches_the_ramp_of_the_default_style_from_lowest_to_highest(self):
        self.ramp_style("#ff0000", "#00ff00", "#0000ff")
        # Whatever the curve: a sum is laid evenly.
        self.change(area_statistic="sum", scale_type="sqrt")

        answer = self.ask()

        # 200 cells of 1, 200 cells of 3.
        self.assertEqual(answer["stops"], [[200.0, RED], [400.0, GREEN], [600.0, BLUE]])
        self.assertEqual(answer["legend"]["gradient"], [[0.0, RED], [0.5, GREEN], [1.0, BLUE]])
        self.assertEqual(answer["legend"]["ticks"], [[0.0, 200.0], [0.5, 400.0], [1.0, 600.0]])
        self.assertEqual(answer["legend"]["note"], "This scale is for this map only.")
        # Nothing lies beyond either end, so neither has an arrow.
        self.assertEqual((answer["legend"]["under"], answer["legend"]["over"]), ("transparent", "transparent"))

    def test_a_sum_runs_the_ramp_the_way_the_style_does(self):
        self.ramp_style("#ff0000", "#0000ff", reverse=True)
        self.change(area_statistic="sum")

        self.assertEqual(self.ask()["stops"], [[200.0, BLUE], [600.0, RED]])

    def test_a_ramp_that_starts_late_still_covers_the_lowest_and_highest_sum(self):
        self.ramp_style("#ff0000", "#0000ff", positions=[0.25, 0.75])
        self.change(area_statistic="sum")

        answer = self.ask()

        self.assertEqual(answer["stops"], [[200.0, RED], [300.0, RED], [500.0, BLUE], [600.0, BLUE]])
        self.assertEqual(answer["legend"]["ticks"][0], [0.0, 200.0])
        self.assertEqual(answer["legend"]["ticks"][-1], [1.0, 600.0])

    def test_a_sum_is_grey_when_the_default_style_is_not_a_ramps(self):
        self.change(area_statistic="sum")
        for styled in (False, True):
            with self.subTest(styled=styled):
                if styled:
                    self.style((0, "#0000ff"), (50, "#ff0000"))
                answer = self.ask()

                self.assertEqual(answer["stops"][0], [200.0, BLACK])
                self.assertEqual(answer["stops"][-1], [600.0, WHITE])

    def test_a_sum_is_in_the_served_unit(self):
        self.units("m", "mm")
        self.change(area_statistic="sum")
        self.west, self.east = 0.5, 1.0

        answer = self.ask()

        self.assertEqual(answer["unit"], "mm")
        self.assertEqual((answer["stops"][0][0], answer["stops"][-1][0]), (100000.0, 200000.0))

    def test_equal_sums_are_one_colour_and_one_tick(self):
        self.ramp_style("#ff0000", "#0000ff")
        self.change(area_statistic="sum")
        self.east = self.west = 2.0

        answer = self.ask()

        self.assertEqual(answer["stops"], [[400.0, RED]])
        self.assertEqual(answer["legend"]["ticks"], [[0.0, 400.0]])
        self.assertEqual(answer["legend"]["gradient"], [[0.0, RED], [1.0, RED]])

    def test_a_sum_the_unit_rules_out_is_shown_as_the_mean(self):
        self.change(area_statistic="sum")
        self.store_in_kelvin()

        answer = self.ask()

        self.assertEqual(answer["statistic"], "mean")
        self.assertEqual(answer["legend"]["note"], "")
        self.assertEqual(Variable.objects.get(pk=self.variable.pk).area_statistic, "sum")

    def test_a_level_without_values_has_nothing_to_stretch_over(self):
        self.change(area_statistic="sum")
        self.east = self.west = np.nan

        answer = self.ask()

        self.assertFalse(answer["has_values"])
        self.assertEqual(answer["stops"], [])
        self.assertIsNone(answer["legend"])

    # -- a style of the area map's own (#992) ----------------------------------

    def test_an_area_style_colours_mean_min_and_max_in_place_of_the_default_style(self):
        self.style((0, "#000000"), (50, "#ffffff"))
        self.area_style((10, "#0000ff"), (20, "#00ff00"), (210, "#ff0000"))
        # Its own range, reaching past the Variable's 0–50, and laid evenly whatever the curve.
        self.change(scale_type="sqrt")
        for statistic in ("mean", "min", "max"):
            with self.subTest(statistic):
                self.change(area_statistic=statistic)
                answer = self.ask()

                self.assertEqual(answer["stops"], [[10, BLUE], [20, GREEN], [210, RED]])
                self.assertEqual(answer["legend"]["gradient"], [[0.0, BLUE], [0.05, GREEN], [1.0, RED]])
                self.assertEqual(answer["legend"]["ticks"], [[0.0, 10.0], [0.05, 20.0], [1.0, 210.0]])

    def test_an_area_styles_classes_and_what_lies_beyond_them_are_kept(self):
        self.area_style(
            (5, "#0000ff"), (10, "#0000ff"), (10, "#ff0000"), (90, "#ff0000"), under="transparent", over="clamp"
        )

        answer = self.ask()

        self.assertEqual(answer["stops"], [[5, CLEAR], [5, BLUE], [10, BLUE], [10, RED], [90, RED]])
        self.assertTrue(answer["legend"]["stepped"])
        self.assertEqual(answer["legend"]["ticks"], [[0.0, 5.0], [0.5, 10.0], [1.0, 90.0]])
        self.assertEqual((answer["legend"]["under"], answer["legend"]["over"]), ("transparent", "clamp"))

    def test_an_area_style_keeps_its_physical_meaning_when_the_served_unit_changes(self):
        self.units("K", "K")
        self.area_style((273.15, "#0000ff"), (303.15, "#ff0000"))
        self.assertEqual(self.ask()["stops"], [[273.15, BLUE], [303.15, RED]])

        self.units("K", "degC")

        answer = self.ask()
        self.assertEqual(answer["stops"], [[0.0, BLUE], [30.0, RED]])
        self.assertEqual(answer["legend"]["ticks"], [[0.0, 0.0], [1.0, 30.0]])

    def test_a_sum_sets_the_fixed_style_aside_and_leaving_it_brings_it_back(self):
        self.ramp_style("#00ff00", "#0000ff")
        self.area_style((0, "#ff0000"), (100, "#ffffff"))

        self.change(area_statistic="sum")
        self.assertEqual(self.ask()["stops"], [[200.0, GREEN], [600.0, BLUE]])

        self.change(area_statistic="max")
        self.assertEqual(self.ask()["stops"], [[0, RED], [100, WHITE]])

    def test_a_sum_takes_the_ramp_and_direction_chosen_for_it(self):
        self.ramp_style("#00ff00", "#00ff00")
        self.area_style(sum_ramp=self.ramp("#ff0000", "#0000ff", name="Sum ramp"))
        self.change(area_statistic="sum")
        self.assertEqual(self.ask()["stops"], [[200.0, RED], [600.0, BLUE]])

        AreaStyle.objects.update(sum_reverse=True)

        self.assertEqual(self.ask()["stops"], [[200.0, BLUE], [600.0, RED]])

    def test_a_ramp_chosen_for_sum_leaves_the_mean_in_the_default_style(self):
        self.style((0, "#0000ff"), (50, "#ff0000"))
        self.area_style(sum_ramp=self.ramp("#00ff00", "#00ff00"))

        self.assertEqual(self.ask()["stops"], [[0, BLUE], [50, RED]])
