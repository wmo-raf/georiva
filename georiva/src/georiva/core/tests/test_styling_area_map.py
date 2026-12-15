"""The Styling page's Area map view (#991): which statistic a Variable's area map shows.

What is offered, refused, saved and kept, and the one line shown where there is
no area map to set up. What a viewer then gets is
``analysis/zonal_stats/test_area_map.py``'s.
"""

from urllib.parse import urlencode

from adminboundarymanager.models import AdminBoundary
from bs4 import BeautifulSoup
from django.contrib.gis.geos import MultiPolygon, Polygon
from django.urls import reverse

from georiva.core.models import Asset, Collection, Unit, Variable
from georiva.core.testing import make_style, sign_in_member
from georiva.core.tests.test_styling_surface import StylingSurfaceTestCase
from georiva.harvest.models import HarvestFeed, UpstreamShape
from georiva.organisations.testing import SHARED_TREE_SLUG, make_org_tree
from georiva.wmts.testing import clear_capabilities_cache


def unit(symbol):
    found, _ = Unit.objects.get_or_create(symbol=symbol, defaults={"name": f"test {symbol}"})
    return found


class AreaMapSectionCase(StylingSurfaceTestCase):
    def setUp(self):
        super().setUp()
        AdminBoundary.objects.create(
            name_0="Testland", gid_0="TST", level=1, geom=MultiPolygon(Polygon.from_bbox((-10, -10, 10, 10)))
        )
        self.offer(boundary_stats_timing="on_view", boundary_stats_levels=[1])

    def offer(self, **fields):
        Collection.objects.filter(pk=self.collection.pk).update(**fields)

    def units(self, source, served):
        variable = Variable.objects.get(pk=self.variable.pk)
        variable.unit = unit(served)
        variable.correct_source_unit(unit(source))
        variable.save()

    @property
    def area_url(self):
        """The Styling page's Area map view; ``form_url`` is its Raster view."""
        return f"{self.form_url}?view=areas"

    def page(self, response=None, **params):
        response = response or self.client.get(self.form_url, params)
        self.assertEqual(response.status_code, 200)
        return BeautifulSoup(response.content, "html.parser")

    def section(self, response=None, **params):
        response = response or self.client.get(self.form_url, {"view": "areas", **params})
        self.assertEqual(response.status_code, 200)
        section = BeautifulSoup(response.content, "html.parser").find(id="vs-area-map")
        self.assertIsNotNone(section, "no Area map section")
        return section

    def text(self, section):
        return " ".join(section.get_text(" ").split())

    def choose(self, statistic, **fields):
        return self.client.post(self.form_url, {"action": "save-area-statistic", "area_statistic": statistic, **fields})

    def saved(self):
        return Variable.objects.get(pk=self.variable.pk).area_statistic

    def offered(self, section):
        return [option["value"] for option in section.select('select[name="area_statistic"] option')]

    def chosen(self, section):
        return section.select_one('select[name="area_statistic"] option[selected]')["value"]


class ViewTests(AreaMapSectionCase):
    """Raster and Area map: one page, each view with its own address and nothing of the other's (#990)."""

    raster_only = ("vs-style-form", "vs-range", "vs-raster-preview", "vs-preview-config")
    areas_only = ("vs-area-map", "vs-areas-panel")

    def switch(self, page):
        links = page.select('nav[aria-label="Styling of"] a')
        return {link.get_text(strip=True): (link["href"], link.get("aria-current")) for link in links}

    def assert_shows(self, page, shown, hidden):
        for element in shown:
            self.assertIsNotNone(page.find(id=element), element)
        for element in hidden:
            self.assertIsNone(page.find(id=element), element)

    def test_the_page_opens_on_the_raster_with_nothing_about_areas(self):
        make_style(self.variable)

        page = self.page()

        self.assert_shows(page, self.raster_only, self.areas_only)
        self.assertEqual(self.switch(page), {"Raster": (self.form_url, "page"), "Area map": (self.area_url, None)})

    def test_the_area_map_view_has_nothing_of_the_rasters(self):
        make_style(self.variable)

        page = self.page(view="areas")

        self.assert_shows(page, self.areas_only, self.raster_only)
        self.assertEqual(page.select(".vs-style-tabs"), [])
        self.assertEqual(self.switch(page), {"Raster": (self.form_url, None), "Area map": (self.area_url, "page")})

    def test_switching_asks_about_unsaved_changes(self):
        for view in ("", "areas"):
            with self.subTest(view):
                switch = self.page(view=view).select_one('nav[aria-label="Styling of"]')
                self.assertTrue(switch.has_attr("data-unsaved-guard"))

    def test_the_switch_and_a_save_keep_where_the_page_was_opened_from(self):
        back = reverse("catalog:index")

        page = self.page(view="areas", next=back)

        self.assertEqual(
            [address for address, _ in self.switch(page).values()],
            [f"{self.form_url}?next={back}", f"{self.area_url}&next={back}"],
        )
        action = page.select_one("#vs-area-map form")["action"]
        self.assertEqual(action, f"{self.area_url}&next={back}")
        response = self.client.post(action, {"action": "save-area-statistic", "area_statistic": "max"})
        self.assertRedirects(response, f"{self.area_url}&next={back}")

    def test_a_save_and_a_refused_one_stay_in_the_view(self):
        self.assertRedirects(self.choose("max"), self.area_url)

        self.assert_shows(self.page(self.choose("std")), self.areas_only, self.raster_only)

    def test_with_no_area_map_the_view_is_the_reason_alone(self):
        self.offer(boundary_stats_timing="off")

        page = self.page(view="areas")

        self.assertEqual(list(self.switch(page)), ["Raster", "Area map"])
        self.assertIn("area statistics are off", self.text(page.find(id="vs-area-map")))
        self.assertIsNone(page.find(id="vs-areas-panel"))


class ChoosingTests(AreaMapSectionCase):
    def test_mean_is_chosen_until_told_otherwise(self):
        section = self.section()

        self.assertEqual(self.offered(section), ["mean", "min", "max", "sum"])
        self.assertEqual(self.chosen(section), "mean")

    def test_a_choice_is_saved_and_shown(self):
        for statistic in ("min", "max", "sum", "mean"):
            with self.subTest(statistic):
                response = self.choose(statistic)

                self.assertEqual(response.status_code, 302)
                self.assertEqual(self.saved(), statistic)
                self.assertEqual(self.chosen(self.section()), statistic)

    def test_nothing_else_of_the_variable_changes(self):
        before = Variable.objects.filter(pk=self.variable.pk).values("value_min", "value_max", "scale_type").get()

        self.choose("max", value_min="5", value_max="9")

        after = Variable.objects.filter(pk=self.variable.pk).values("value_min", "value_max", "scale_type").get()
        self.assertEqual(after, before)

    def test_an_unknown_statistic_is_refused(self):
        self.assertEqual(self.choose("std").status_code, 200)
        self.assertEqual(self.saved(), "mean")

    def test_the_section_says_what_a_sum_grows_with(self):
        self.assertIn(
            "A sum adds up grid cells, so it grows with the size of an area and with how fine the grid is.",
            self.text(self.section()),
        )


class SumAndUnitsTests(AreaMapSectionCase):
    def test_a_scale_alone_allows_a_sum(self):
        self.units("m", "mm")

        self.assertIn("sum", self.offered(self.section()))
        self.choose("sum")
        self.assertEqual(self.saved(), "sum")

    def test_an_offset_rules_a_sum_out_and_the_section_says_why(self):
        self.units("K", "degC")

        section = self.section()

        self.assertEqual(self.offered(section), ["mean", "min", "max"])
        self.assertIn("Sum is not offered: converting K to degC shifts every value", self.text(section))

    def test_a_posted_sum_is_refused_with_the_reason(self):
        self.units("K", "degC")

        section = self.section(self.choose("sum"))

        self.assertEqual(self.saved(), "mean")
        self.assertIn("converting K to degC shifts every value", self.text(section.select_one(".vs-errors")))

    def test_a_unit_change_shows_the_mean_and_keeps_the_choice(self):
        self.choose("sum")
        self.units("K", "degC")

        section = self.section()

        self.assertEqual(self.chosen(section), "mean")
        self.assertIn("This area map shows the mean, not the sum chosen for it", self.text(section))
        self.assertEqual(self.saved(), "sum")

        self.units("K", "K")
        section = self.section()
        self.assertEqual(self.chosen(section), "sum")
        self.assertNotIn("not the sum chosen", self.text(section))


class NoAreaMapTests(AreaMapSectionCase):
    def assert_one_line(self, section, reason):
        self.assertIsNone(section.find("form"))
        self.assertIsNone(section.find("select"))
        self.assertEqual(len(section.find_all("p")), 1)
        self.assertIn(reason, self.text(section))

    def test_a_collection_that_is_off_says_so_and_links_its_tab(self):
        self.offer(boundary_stats_timing="off")

        section = self.section()

        self.assert_one_line(section, "area statistics are off")
        tab = reverse("collection_settings", kwargs={"collection_pk": self.collection.pk, "tab": "area-statistics"})
        self.assertEqual(section.find("a")["href"], f"{tab}?{urlencode({'next': self.area_url}, safe='/')}")

    def test_who_may_not_open_that_tab_is_given_no_link_to_it(self):
        self.offer(boundary_stats_timing="off")
        sign_in_member(self.client, "view_collection")

        section = self.section()

        self.assert_one_line(section, "area statistics are off")
        self.assertIsNone(section.find("a"))

    def turn_off(self):
        Variable.objects.filter(pk=self.variable.pk).update(has_area_map=False)

    def test_a_variable_that_is_off_says_so_and_links_the_tab(self):
        self.turn_off()

        page = self.page(view="areas")

        section = page.find(id="vs-area-map")
        self.assert_one_line(section, "area map is turned off")
        tab = reverse("collection_settings", kwargs={"collection_pk": self.collection.pk, "tab": "area-statistics"})
        self.assertEqual(section.find("a")["href"], f"{tab}?{urlencode({'next': self.area_url}, safe='/')}")
        self.assertIsNone(page.find(id="vs-areas-panel"))

    def test_a_collection_that_is_off_is_said_before_its_variable_is(self):
        self.turn_off()
        self.offer(boundary_stats_timing="off")

        self.assert_one_line(self.section(), "area statistics are off")

    def test_turned_on_again_it_has_the_statistic_it_had(self):
        self.choose("max")
        self.turn_off()
        self.section()
        Variable.objects.filter(pk=self.variable.pk).update(has_area_map=True)

        self.assertEqual(self.chosen(self.section()), "max")

    def test_levels_without_boundaries_say_so(self):
        self.offer(boundary_stats_levels=[2])

        self.assert_one_line(self.section(), "no boundaries are loaded")

    def test_an_upstream_store_says_so_whether_or_not_it_is_off(self):
        feed = HarvestFeed.objects.create(
            name="Store",
            catalog=self.tree["catalog"],
            upstream_url="https://data.upstream.example/gfs.icechunk",
            upstream_shape=UpstreamShape.STORE,
        )
        for timing in ("on_view", "off"):
            with self.subTest(timing):
                self.offer(harvested_by=feed, boundary_stats_timing=timing)

                self.assert_one_line(self.section(), "read from an Upstream store")


class WhoMayChooseTests(AreaMapSectionCase):
    def test_another_organisations_variable_is_not_found(self):
        theirs = make_org_tree(self.other_org)
        url = reverse("variable_styling", args=[theirs["collection"].pk, theirs["variable"].pk])

        response = self.client.post(url, {"action": "save-area-statistic", "area_statistic": "max"})

        self.assertEqual(response.status_code, 404)
        self.assertEqual(Variable.objects.get(pk=theirs["variable"].pk).area_statistic, "mean")

    def test_a_visitor_who_is_not_signed_in_chooses_nothing(self):
        self.client.logout()

        self.assertEqual(self.choose("max").status_code, 302)
        self.assertEqual(self.saved(), "mean")


class NotPublishedTests(AreaMapSectionCase):
    """The choice is the area map's alone: tiles, STAC and WMTS answer as they did."""

    def setUp(self):
        super().setUp()
        clear_capabilities_cache()
        self.addCleanup(clear_capabilities_cache)
        self.offer(visibility="public")
        Asset.objects.filter(pk=self.tree["asset"].pk).update(format=Asset.Format.COG)
        make_style(self.variable)

    def published(self):
        clear_capabilities_cache()
        addresses = {
            "tile-config": reverse("tile_config", args=[self.org.slug, *[SHARED_TREE_SLUG] * 3]),
            "STAC collection": reverse("stac:collection-detail", args=[SHARED_TREE_SLUG] * 3),
            "STAC item": reverse("stac:item-detail", args=[*[SHARED_TREE_SLUG] * 3, "20260301T120000Z"]),
            "WMTS": reverse("wmts:capabilities", args=[self.org.slug]),
        }
        answers = {name: self.client.get(address) for name, address in addresses.items()}
        self.assertEqual({name: answer.status_code for name, answer in answers.items()}, dict.fromkeys(addresses, 200))
        return {name: answer.content for name, answer in answers.items()}

    def test_choosing_a_statistic_changes_nothing_published(self):
        before = self.published()
        self.assertIn(SHARED_TREE_SLUG, before["WMTS"].decode())

        self.choose("sum")

        self.assertEqual(self.saved(), "sum")
        self.assertEqual(self.published(), before)
