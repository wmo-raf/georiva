"""The area map's preview, its time arrows and "Fit to this item" on the Styling page (#993).

Both are asked of the page's own addresses, which compute areas as a viewer's
pick does. What the preview answers is compared with what a viewer is given
once the same settings are saved.
"""

import json
from datetime import UTC, datetime
from unittest import mock

import numpy as np
from adminboundarymanager.models import AdminBoundary
from django.contrib.gis.geos import MultiPolygon, Polygon
from django.core.cache import cache
from django.test import override_settings
from django.urls import reverse
from rasterio.transform import from_bounds

from georiva.analysis.zonal_stats import on_view, service
from georiva.analysis.zonal_stats.models import BoundaryZonalStats
from georiva.core.machine_plane import MARTIN_PREFIX, martin_boundary_stats_url
from georiva.core.models import AreaStyle, Asset, Item, Variable
from georiva.core.testing import make_style
from georiva.core.tests.test_area_style import BLACK, BLUE, RED, WHITE, AreaStyleCase
from georiva.core.tests.test_styling_surface import make_ramp
from georiva.organisations.testing import make_org_tree


class AreaPreviewCase(AreaStyleCase):
    """Two level 1 areas, one of ``west`` cells and one of ``east``. One level 2 area, half of each."""

    def setUp(self):
        super().setUp()
        cache.delete_pattern("area-statistics*")
        self.addCleanup(cache.delete_pattern, "area-statistics*")
        self.west, self.east = 1.0, 3.0
        AdminBoundary.objects.update(level=2)
        for west, east in ((-10, 0), (0, 10)):
            AdminBoundary.objects.create(
                name_0="Testland", gid_0="TST", level=1, geom=MultiPolygon(Polygon.from_bbox((west, -10, east, 10)))
            )
        self.offer(boundary_stats_levels=[1, 2])

    def read_band(self, location):
        data = np.full((40, 40), self.west, dtype="float32")
        data[:, 20:] = self.east
        return service.Band(data=data, transform=from_bounds(-20, -20, 20, 20, 40, 40), crs="EPSG:4326")

    def url(self, name):
        return reverse(name, args=[self.collection.pk, self.variable.pk])

    def preview(self, level=1, statistic="mean", **settings):
        return self.client.post(
            self.url("variable_area_preview"), {"level": level, "area_statistic": statistic, **settings}
        )

    def add_item(self, day):
        """An Item of March 2026 with a COG of the Variable."""
        item = Item.objects.create(collection=self.collection, time=datetime(2026, 3, day, 6, 0, tzinfo=UTC))
        Asset.objects.create(item=item, variable=self.variable, href=f"{day}.tif", format=Asset.Format.COG)
        return item

    def stops(self, *rows):
        return json.dumps([{"value": value, "color": color} for value, color in rows])


class PreviewTests(AreaPreviewCase):
    def test_unsaved_stops_and_statistic_are_drawn_as_a_viewer_would_see_them_saved(self):
        rows = ((0, "#0000ff"), (7, "#ff0000"))

        response = self.preview(statistic="max", stops=self.stops(*rows), under="transparent", over="clamp")

        self.assertEqual(response.status_code, 200, response.content)
        answer = response.json()
        self.assertEqual(answer["statistic"], "max")
        self.assertEqual(answer["stops"], [[0, [0, 0, 0, 0]], [0, BLUE], [7, RED]])
        self.assertTrue(answer["computed"])
        self.assertTrue(answer["has_values"])
        self.assertFalse(AreaStyle.objects.exists())
        self.assertEqual(Variable.objects.get(pk=self.variable.pk).area_statistic, "mean")

        self.choose("max")
        self.save_rows(*rows, under="transparent")
        viewed = self.drawn()
        self.assertFalse(viewed.pop("computed"))  # the preview's rows were kept
        self.assertEqual({key: answer[key] for key in viewed}, viewed)

    def test_a_sum_is_stretched_with_the_ramp_picked_and_not_saved(self):
        red_to_blue = make_ramp("Red to blue", self.org, ("#ff0000", "#0000ff"))

        answer = self.preview(statistic="sum", ramp=red_to_blue.pk, reverse="on").json()

        # 200 cells of 1, 200 cells of 3.
        self.assertEqual(answer["stops"], [[200.0, BLUE], [600.0, RED]])
        self.assertEqual(answer["legend"]["note"], "This scale is for this map only.")
        self.assertFalse(AreaStyle.objects.exists())

    def test_what_the_page_has_no_form_for_is_as_saved(self):
        self.from_ramp()
        self.post("save-area-sum", ramp=self.org_ramp.pk, reverse="on")

        self.assertEqual(self.preview().json()["stops"], [[0, BLACK], [200, WHITE]])
        self.assertEqual(self.preview(statistic="sum").json()["stops"], [[200.0, WHITE], [600.0, BLACK]])

    def test_without_an_area_style_it_is_the_default_styles(self):
        make_style(self.variable)

        self.assertEqual(self.preview().json()["stops"], self.drawn()["stops"])

    def test_each_level_is_computed_when_it_is_asked_for(self):
        self.preview(level=2)

        self.assertEqual(set(BoundaryZonalStats.objects.values_list("boundary__level", flat=True)), {2})
        self.assertEqual(self.preview(level=2, statistic="sum").json()["stops"][0][0], 800.0)

    def test_it_draws_the_latest_item(self):
        later = self.add_item(2)

        answer = self.preview().json()

        self.assertEqual(answer["time"], "2026-03-02T06:00:00Z")
        self.assertIsNone(answer["reference_time"])
        self.assertEqual(set(BoundaryZonalStats.objects.values_list("item", flat=True)), {later.pk})

    def test_it_draws_the_item_stepped_to_and_computes_no_other(self):
        self.add_item(3)
        earlier = self.add_item(2)

        answer = self.preview(item=earlier.pk).json()

        self.assertEqual(answer["time"], "2026-03-02T06:00:00Z")
        self.assertTrue(answer["computed"])
        self.assertEqual(set(BoundaryZonalStats.objects.values_list("item", flat=True)), {earlier.pk})
        self.assertFalse(self.preview(item=earlier.pk).json()["computed"])

    def test_it_says_where_the_areas_with_a_value_are(self):
        self.assertEqual(self.preview(level=1).json()["bounds"], [-10, -10, 10, 10])

        BoundaryZonalStats.objects.all().delete()
        self.west = np.nan

        self.assertEqual(self.preview(level=1).json()["bounds"], [0, -10, 10, 10])

    def test_with_no_value_anywhere_the_areas_are_nowhere(self):
        self.west = self.east = np.nan

        self.assertIsNone(self.preview().json()["bounds"])


class StoreAssetTests(AreaPreviewCase):
    """A virtual forecast's, as a COG's (#984)."""

    def setUp(self):
        super().setUp()
        Asset.objects.filter(variable=self.variable).update(
            format=Asset.Format.ZARR, store_array="t2m", href="https://data.example.com/gfs.icechunk"
        )

    def test_it_is_previewed_and_fitted(self):
        self.assertEqual(self.preview().status_code, 200)

        fitted = self.client.post(self.url("variable_area_fit"), {"area_statistic": "mean"})
        self.assertEqual((fitted.json()["min"], fitted.json()["max"]), (1.0, 3.0))

    def test_the_page_explains_the_wait(self):
        page = self.client.get(self.url("variable_styling"), {"view": "areas"})

        self.assertContains(page, "read from their source")


class RefusalTests(AreaPreviewCase):
    def assert_told(self, response, status, words):
        self.assertEqual(response.status_code, status, response.content)
        self.assertIn(words, response.json()["detail"])

    @override_settings(GEORIVA_AREA_STATISTICS_MAX_CONCURRENT=1)
    def test_a_busy_server_says_so_and_can_be_asked_again(self):
        with on_view._a_slot():
            response = self.preview()

        self.assert_told(response, 503, "Try again")
        self.assertEqual(response.headers["Retry-After"], "5")
        self.assertEqual(self.preview().status_code, 200)

    def test_a_failure_says_so_and_can_be_asked_again(self):
        with (
            mock.patch.object(service, "read_band", side_effect=OSError("storage down")),
            self.assertLogs("georiva.analysis.zonal_stats.on_view", level="ERROR"),
        ):
            response = self.preview()

        self.assert_told(response, 500, "could not be computed")
        self.assertNotIn("storage down", response.json()["detail"])
        self.assertEqual(self.preview().status_code, 200)

    def test_with_no_item_there_is_nothing_to_draw(self):
        Item.objects.all().delete()

        self.assert_told(self.preview(), 400, "no item")

    def test_an_item_that_is_not_this_collections_is_not_found(self):
        theirs = make_org_tree(self.other_org)["item"]
        for item in (theirs.pk, "x"):
            for name in ("variable_area_preview", "variable_area_fit"):
                with self.subTest(name, item=item):
                    posted = {"level": 1, "area_statistic": "mean", "item": item}
                    self.assertEqual(self.client.post(self.url(name), posted).status_code, 404)
        self.assertFalse(BoundaryZonalStats.objects.exists())

    def test_an_item_without_this_variable_has_nothing_to_draw(self):
        bare = Item.objects.create(collection=self.collection, time=datetime(2026, 3, 2, 6, 0, tzinfo=UTC))

        self.assert_told(self.preview(item=bare.pk), 400, "nothing to draw at that time")

    def test_a_level_the_collection_does_not_offer_is_refused(self):
        for level in (3, "", "x"):
            with self.subTest(level=level):
                self.assert_told(self.preview(level=level), 400, "no area map")
        self.offer(boundary_stats_timing="off")
        self.assert_told(self.preview(), 400, "no area map")
        self.assertFalse(BoundaryZonalStats.objects.exists())

    def test_a_variable_that_is_off_is_refused_a_preview_and_a_fit(self):
        Variable.objects.filter(pk=self.variable.pk).update(has_area_map=False)

        self.assert_told(self.preview(), 400, "This variable has no area map")
        fit = self.client.post(self.url("variable_area_fit"), {"area_statistic": "mean"})
        self.assert_told(fit, 400, "This variable has no area map")
        self.assertFalse(BoundaryZonalStats.objects.exists())

    def test_settings_a_save_would_refuse_are_refused_before_anything_is_computed(self):
        self.assertEqual(self.preview(stops='[{"value": "x"}]').status_code, 400)
        self.assert_told(self.preview(statistic="sum", ramp=self.foreign_ramp.pk), 400, "Pick a ramp")
        self.assertEqual(self.preview(statistic="std").status_code, 400)
        self.units("K", "degC")
        self.assert_told(self.preview(statistic="sum"), 400, "Sum is not offered")
        self.assertFalse(BoundaryZonalStats.objects.exists())


class FitTests(AreaPreviewCase):
    def fit(self, statistic="mean", **posted):
        return self.client.post(self.url("variable_area_fit"), {"area_statistic": statistic, **posted})

    def fitted(self, statistic="mean"):
        response = self.fit(statistic)
        self.assertEqual(response.status_code, 200, response.content)
        return response.json()["min"], response.json()["max"]

    def assert_told(self, response, status, words):
        self.assertEqual(response.status_code, status, response.content)
        self.assertEqual(set(response.json()), {"detail"})
        self.assertIn(words, response.json()["detail"])

    def test_the_lowest_and_highest_of_the_statistic_over_every_level(self):
        # Level 1 keeps only the east, of 3; level 2 is half 1 and half 3.
        AdminBoundary.objects.filter(level=1).first().delete()

        self.assertEqual(self.fitted("mean"), (2.0, 3.0))
        self.assertEqual(self.fitted("min"), (1.0, 3.0))

    def test_it_fits_the_item_on_screen_and_the_latest_without_one(self):
        earlier, latest = self.add_item(2), self.add_item(3)
        self.offer(time_resolution="dekadal")

        for posted, fitted in (({"item": earlier.pk}, earlier), ({}, latest)):
            with self.subTest(**posted):
                BoundaryZonalStats.objects.all().delete()
                response = self.fit(**posted)
                self.assertEqual(response.status_code, 200, response.content)
                self.assertEqual(response.json()["item_label"], f"0{fitted.time.day} Mar 2026")
                self.assertEqual(set(BoundaryZonalStats.objects.values_list("item", flat=True)), {fitted.pk})

    def test_the_range_is_rounded_outwards_to_a_few_digits(self):
        for west, east, expected in (
            (0.0608937963843, 5.23712, (0.0608, 5.24)),
            (-12.3456, -0.0123456, (-12.4, -0.0123)),
            (1234.5, 56789.0, (1230.0, 56800.0)),
            # Three digits would put all of these in one colour.
            (101300.26, 101320.71, (101300.2, 101320.8)),
            (2.0, 3.5, (2.0, 3.5)),
        ):
            with self.subTest(west=west, east=east):
                BoundaryZonalStats.objects.all().delete()
                self.west, self.east = west, east

                self.assertEqual(self.fitted("min"), expected)

    def test_one_value_everywhere_is_no_range(self):
        self.west = self.east = 4.0

        self.assert_told(self.fit(), 400, "same value in this item, 4.0")

    def test_missing_levels_are_computed_and_kept_and_nothing_is_saved(self):
        self.from_ramp()
        before = AreaStyle.objects.values().get()

        self.fitted("max")

        self.assertEqual(set(BoundaryZonalStats.objects.values_list("boundary__level", flat=True)), {1, 2})
        self.assertEqual(AreaStyle.objects.values().get(), before)
        self.assertEqual(Variable.objects.get(pk=self.variable.pk).area_statistic, "mean")
        self.assertFalse(self.preview(level=2).json()["computed"])

    def test_it_is_in_the_served_unit(self):
        self.units("K", "degC")
        self.west, self.east = 273.15, 303.15

        low, high = self.fitted()

        self.assertAlmostEqual(low, 0, places=4)
        self.assertAlmostEqual(high, 30, places=4)

    def test_a_sum_has_no_range_to_fit(self):
        self.assert_told(self.fit("sum"), 400, "stretched to each map")
        self.assertFalse(BoundaryZonalStats.objects.exists())

    @override_settings(GEORIVA_AREA_STATISTICS_MAX_CONCURRENT=1)
    def test_one_level_that_cannot_be_computed_gives_no_range(self):
        self.preview(level=1)

        with on_view._a_slot():
            self.assert_told(self.fit(), 503, "Try again")
        with (
            mock.patch.object(service, "read_band", side_effect=OSError("storage down")),
            self.assertLogs("georiva.analysis.zonal_stats.on_view", level="ERROR"),
        ):
            self.assert_told(self.fit(), 500, "could not be computed")

        self.assertEqual(self.fitted(), (1.0, 3.0))

    def test_there_must_be_values_to_fit_to(self):
        self.west = self.east = np.nan
        self.assert_told(self.fit(), 400, "No area has a value")
        self.offer(boundary_stats_timing="off")
        self.assert_told(self.fit(), 400, "no area map")
        self.offer(boundary_stats_timing="on_view")
        Item.objects.all().delete()
        self.assert_told(self.fit(), 400, "no item")


class PageTests(AreaPreviewCase):
    def panel(self, **params):
        return self.page(view="areas", **params).find(id="vs-areas-panel")

    def gate(self):
        """What Martin's gate tells this operator's browser about the tiles."""
        tiles = martin_boundary_stats_url(self.collection, MARTIN_PREFIX).format(z=0, x=0, y=0)
        tiles = f"{tiles}&variable={self.variable.slug}"
        return self.client.get("/internal/tile-auth/", headers={"X-Original-URI": tiles}).status_code

    def test_the_page_itself_computes_nothing(self):
        """The Raster view asks for no areas. The Area map view's script asks, once the page is there."""
        self.from_ramp()
        with mock.patch.object(service, "read_band", side_effect=AssertionError("computed")):
            self.assertIsNone(self.page().find(attrs={"data-url": self.url("variable_area_preview")}))
            for params in ({}, {"area": "start"}, {"area": "scratch"}):
                self.assertIsNotNone(self.panel(**params))
        self.assertFalse(BoundaryZonalStats.objects.exists())

    def test_it_is_shown_with_a_switch_for_the_levels_offered(self):
        self.offer(boundary_stats_levels=[1, 2, 3], visibility="public")  # nothing is loaded at 3

        panel = self.panel()

        self.assertFalse(panel.has_attr("hidden"))
        self.assertEqual(panel["data-url"], self.url("variable_area_preview"))
        self.assertEqual([button["data-level"] for button in panel.select("[data-level]")], ["1", "2"])
        self.assertIn(f"org={self.org.slug}", panel["data-tiles-url"])

    def test_its_arrows_start_at_the_latest_item_and_know_their_ends(self):
        self.add_item(2)
        latest = self.add_item(3)

        steps = self.panel().find(id="vs-step")

        self.assertEqual(steps["data-item"], str(latest.pk))
        self.assertEqual(steps["data-url"], self.url("variable_preview_step"))
        self.assertIn("03 Mar 2026 06:00 UTC", self.text(steps))
        self.assertFalse(steps.find(id="vs-step-prev").has_attr("disabled"))
        self.assertTrue(steps.find(id="vs-step-next").has_attr("disabled"))

    def test_the_fit_says_which_item_it_reads(self):
        for visibility, label in (("public", "Fit to this item"), ("internal", "Fit to latest item")):
            with self.subTest(visibility):
                self.offer(visibility=visibility)
                button = self.section(area="start").select_one("[data-area-fit]")
                self.assertEqual(button.get_text(strip=True), label)
                self.assertIn(f"use {label}", self.text(self.section(area="start").select_one("[data-raster-range]")))

    def test_the_caption_says_the_default_style_is_drawn_as_saved(self):
        caption = self.text(self.panel())

        self.assertIn("Drawn with the settings beside it, saved or not", caption)
        self.assertIn("this variable's default style are drawn as last saved", caption)

    def test_the_page_names_the_statistic_that_has_no_range(self):
        self.assertEqual(self.section().select_one("[data-sum]")["data-sum"], "sum")

    def test_with_no_item_it_says_so(self):
        Item.objects.all().delete()

        panel = self.panel()

        self.assertIn("Nothing to preview yet", self.text(panel))
        self.assertEqual(panel.select("[data-level]"), [])

    def test_a_switched_off_variable_s_areas_are_not_drawn(self):
        self.offer(visibility="public")
        self.assertEqual(self.gate(), 204)
        self.variable.refresh_from_db()
        self.variable.is_active = False
        self.variable.save()

        self.assertEqual(self.gate(), 403)
        panel = self.panel()
        self.assertIn("this variable is switched off", self.text(panel))
        self.assertFalse(panel.has_attr("data-tiles-url"))

    def test_there_is_none_where_there_is_no_area_map(self):
        self.offer(boundary_stats_timing="off")

        self.assertIsNone(self.panel())

    def test_it_is_drawn_for_exactly_the_collections_whose_tiles_the_operator_is_served(self):
        for visibility, served in (("public", True), ("private", True), ("internal", False)):
            with self.subTest(visibility):
                self.offer(visibility=visibility)
                self.assertEqual(self.gate(), 204 if served else 403)

                panel = self.panel()

                self.assertEqual(bool(panel.select("[data-level]")), served)
                self.assertEqual("internal" in self.text(panel), not served)

    def test_a_fit_is_offered_beside_a_range_and_never_for_a_sum(self):
        def fits(**params):
            return [button["data-url"] for button in self.section(**params).select("[data-area-fit]")]

        self.assertEqual(fits(), [])
        self.assertEqual(fits(area="start"), [self.url("variable_area_fit")])
        self.from_ramp()
        self.assertEqual(fits(), [self.url("variable_area_fit")])
        self.choose("sum")
        self.assertEqual(fits(), [])


class WhoMayAskTests(AreaPreviewCase):
    addresses = ("variable_area_preview", "variable_area_fit")

    def test_another_organisations_variable_is_not_found(self):
        theirs = make_org_tree(self.other_org)
        for name in self.addresses:
            with self.subTest(name):
                url = reverse(name, args=[theirs["collection"].pk, theirs["variable"].pk])
                response = self.client.post(url, {"level": 1, "area_statistic": "mean"})
                self.assertEqual(response.status_code, 404)
        self.assertFalse(BoundaryZonalStats.objects.exists())

    def test_only_a_post_from_the_admin_computes(self):
        for name in self.addresses:
            with self.subTest(name):
                self.assertEqual(self.client.get(self.url(name)).status_code, 405)
        self.client.logout()
        for name in self.addresses:
            with self.subTest(name):
                response = self.client.post(self.url(name), {"level": 1, "area_statistic": "mean"})
                self.assertRedirects(
                    response, f"{reverse('wagtailadmin_login')}?next={self.url(name)}", fetch_redirect_response=False
                )
        self.assertFalse(BoundaryZonalStats.objects.exists())
