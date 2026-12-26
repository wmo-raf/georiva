"""The area map's own style on the Styling page (#992): made, edited, set aside and dropped.

What an operator is offered and what their saves leave behind, read through the
page and through the area map's own request: what a viewer then sees.
"""

import json
from unittest import mock

import numpy as np
from django.urls import reverse
from rasterio.transform import from_bounds

from georiva.analysis.zonal_stats import service
from georiva.core import style_application
from georiva.core.models import AreaStyle, Asset, OutOfRange, StyleTemplate, Variable, VariableStyle
from georiva.core.testing import make_style
from georiva.core.tests.test_styling_area_map import AreaMapSectionCase, NotPublishedTests, unit
from georiva.core.tests.test_styling_surface import make_ramp
from georiva.organisations.testing import make_org_tree

BLACK, WHITE = [0, 0, 0, 255], [255, 255, 255, 255]
RED, GREEN, BLUE = [255, 0, 0, 255], [0, 255, 0, 255], [0, 0, 255, 255]


class AreaStyleCase(AreaMapSectionCase):
    @classmethod
    def setUpTestData(cls):
        super().setUpTestData()
        cls.template = StyleTemplate.objects.create(
            organisation=cls.org,
            name="Warm bands",
            slug="warm-bands",
            levels=[0, 20, 100],
            colors=["#0000ff", "#ff0000"],
            unit=unit("degC"),
            scale_type="sqrt",
            under=OutOfRange.TRANSPARENT,
        )
        cls.other_template = StyleTemplate.objects.create(
            organisation=cls.org,
            name="Cool bands",
            slug="cool-bands",
            levels=[-10, 0, 10],
            colors=["#00ff00", "#ffffff"],
            unit=unit("degC"),
        )

    def setUp(self):
        super().setUp()
        self.units("degC", "degC")
        Asset.objects.filter(pk=self.tree["asset"].pk).update(format=Asset.Format.COG)
        self.addCleanup(service._shapes_held.clear)
        service._shapes_held.clear()
        patcher = mock.patch.object(service, "read_band", side_effect=self.read_band)
        patcher.start()
        self.addCleanup(patcher.stop)

    def read_band(self, location):
        data = np.ones((40, 40), dtype="float32")
        return service.Band(data=data, transform=from_bounds(-20, -20, 20, 20, 40, 40), crs="EPSG:4326")

    def drawn(self):
        """What a viewer's area map is given."""
        response = self.client.post(
            reverse("area-statistics"), {"asset": self.tree["asset"].pk, "level": 1}, content_type="application/json"
        )
        self.assertEqual(response.status_code, 200, response.content)
        return response.json()

    def post(self, action, **fields):
        return self.client.post(self.form_url, {"action": action, **fields})

    def from_ramp(self, **fields):
        fields = {"ramp": self.org_ramp.pk, "mode": "continuous", "area_min": "0", "area_max": "200", **fields}
        return self.post("start-area-from-ramp", **fields)

    def from_template(self, template=None):
        return self.post("apply-area-template", template=(template or self.template).pk)

    def save_rows(self, *rows, **fields):
        fields = {"under": "clamp", "over": "clamp", **fields}
        return self.post(
            "save-area-style",
            stop_value=[str(value) for value, _ in rows],
            stop_color=[color for _, color in rows],
            **fields,
        )

    def raster(self):
        """Everything of the Variable that draws its raster."""
        return (
            Variable.objects.filter(pk=self.variable.pk).values("value_min", "value_max", "scale_type").get(),
            list(VariableStyle.objects.filter(variable=self.variable).order_by("pk").values()),
        )


class TurnedOffAndOnTests(AreaStyleCase):
    def test_its_own_colours_are_kept(self):
        self.from_template()
        before = self.drawn()
        variable = Variable.objects.filter(pk=self.variable.pk)

        variable.update(has_area_map=False)
        variable.update(has_area_map=True)

        self.assertEqual(self.drawn(), {**before, "computed": False})
        self.assertIsNotNone(self.section().find(id="vs-area-style-form"))


class MakingTests(AreaStyleCase):
    def test_the_default_styles_colours_are_used_until_one_is_made(self):
        make_style(self.variable)

        section = self.section()

        self.assertIn("default style", self.text(section))
        self.assertIsNone(section.find(id="vs-area-style-form"))
        self.assertIsNotNone(section.find("a", href=f"{self.area_url}&area=start"))

    def starts(self, chooser):
        """``(title, label, open)`` of each way to start, in the order shown."""
        return [
            (
                option.select_one(".vs-chooser-title").get_text(strip=True),
                label.get_text(strip=True) if (label := option.select_one("summary .w-status")) else "",
                option.has_attr("open"),
            )
            for option in chooser.select(".vs-chooser-option")
        ]

    def test_a_ramp_is_recommended_for_an_area_map_and_a_template_for_the_raster(self):
        ramp_first = [
            ("From a color ramp", "Recommended", True),
            ("From a template", "", False),
            ("From scratch", "Advanced", False),
        ]
        self.assertEqual(self.starts(self.section(area="start").find(id="vs-area-chooser")), ramp_first)
        self.from_template()
        self.assertEqual(self.starts(self.section(area="start").find(id="vs-area-chooser")), ramp_first)

        self.assertEqual(
            self.starts(self.page(style="__new__").find(id="vs-chooser")),
            [
                ("From a template", "Recommended", True),
                ("From a color ramp", "", False),
                ("From scratch", "Advanced", False),
            ],
        )

    def test_a_range_that_is_still_the_rasters_says_so(self):
        note = self.section(area="start").select_one("[data-raster-range]")
        self.assertIn("This is the raster's range", self.text(note))

        self.from_ramp()

        self.assertIsNone(self.section(area="start").select_one("[data-raster-range]"))
        self.assertIsNone(self.section().select_one("[data-raster-range]"))

    def test_it_starts_as_the_rasters_styles_do(self):
        section = self.section(area="start")

        actions = [field["value"] for field in section.select('input[name="action"]')]
        self.assertIn("apply-area-template", actions)
        self.assertIn("start-area-from-ramp", actions)
        self.assertIn("Warm bands", self.text(section))
        # The range to lay a ramp over starts as the Variable's, in the served unit.
        self.assertEqual(section.select_one('[name="area_min"]')["value"], "0.0")
        self.assertEqual(section.select_one('[name="area_max"]')["value"], "50.0")
        # It sets nothing the raster shares, so it offers to set nothing of it.
        self.assertIsNone(section.select_one('[name="accept_encoding"]'))

    def test_a_ramp_over_a_range_of_its_own_colours_the_area_map(self):
        self.assertEqual(self.from_ramp().status_code, 302)

        for statistic in ("mean", "min", "max"):
            with self.subTest(statistic):
                self.choose(statistic)
                drawn = self.drawn()
                self.assertEqual(drawn["stops"], [[0, BLACK], [200, WHITE]])
                self.assertEqual(drawn["legend"]["ticks"], [[0.0, 0.0], [1.0, 200.0]])

    def test_a_ramp_is_laid_evenly_whatever_curve_the_raster_has(self):
        Variable.objects.filter(pk=self.variable.pk).update(scale_type="sqrt")

        self.from_ramp(mode="stepped", steps="2")

        self.assertEqual([stop[0] for stop in self.drawn()["stops"]], [0, 100, 100, 200])

    def test_a_template_colours_the_area_map(self):
        self.assertEqual(self.from_template().status_code, 302)

        drawn = self.drawn()
        self.assertEqual(drawn["stops"], [[0, [0, 0, 0, 0]], [0, BLUE], [20, BLUE], [20, RED], [100, RED]])
        self.assertTrue(drawn["legend"]["stepped"])

    def test_custom_stops_colour_the_area_map(self):
        section = self.section(area="scratch")
        form = section.find(id="vs-area-style-form")
        self.assertEqual(form["data-origin"], "custom")

        self.assertEqual(self.save_rows((0, "#0000ff"), (7, "#00ff00"), (90, "#ff0000")).status_code, 302)

        self.assertEqual(self.drawn()["stops"], [[0, BLUE], [7, GREEN], [90, RED]])

    def test_stops_are_typed_in_the_served_unit(self):
        self.units("K", "degC")

        self.save_rows((0, "#0000ff"), (30, "#ff0000"))

        self.assertEqual(AreaStyle.objects.get().stops[0]["value"], 273.15)
        self.assertEqual(self.drawn()["stops"], [[0, BLUE], [30, RED]])
        rows = [field["value"] for field in self.section().select('#vs-area-stops-body [name="stop_value"]')]
        self.assertEqual(rows, ["0.0", "30.0"])

    def test_a_range_upside_down_a_ramp_unseen_and_no_stops_are_refused(self):
        self.from_ramp(area_min="10", area_max="10")
        self.from_ramp(area_min="")
        self.from_ramp(ramp=self.foreign_ramp.pk)
        refused = self.save_rows()

        self.assertIn("Add at least one stop", self.text(self.section(refused)))
        self.assertFalse(AreaStyle.objects.exists())

    def test_a_ramp_with_no_colours_is_refused(self):
        empty = make_ramp("Empty", self.org, ())

        response = self.client.post(
            self.form_url,
            {
                "action": "start-area-from-ramp",
                "ramp": empty.pk,
                "mode": "continuous",
                "area_min": "0",
                "area_max": "9",
            },
            follow=True,
        )

        self.assertContains(response, "This ramp has no colors.")
        self.assertFalse(AreaStyle.objects.exists())

    def test_a_single_stop_is_one_colour_across_the_legend(self):
        self.save_rows((5, "#ff0000"))

        drawn = self.drawn()
        self.assertEqual(drawn["stops"], [[5, RED]])
        self.assertEqual(drawn["legend"]["gradient"], [[0.0, RED], [1.0, RED]])


class EditingTests(AreaStyleCase):
    def test_the_editor_is_the_rasters(self):
        self.from_ramp()

        section = self.section()

        form = section.find(id="vs-area-style-form")
        self.assertEqual(form["data-origin"], "ramp")
        self.assertEqual(section.select_one('[name="area_max"]')["value"], "200.0")

    def test_either_view_has_the_origins_its_editors_script_reads(self):
        self.from_ramp()
        for params in ({}, {"view": "areas"}):
            with self.subTest(**params):
                origins = self.page(**params).find(id="vs-origin-values")
                self.assertEqual(json.loads(origins.string)["RAMP"], "ramp")

    def test_no_element_id_is_on_the_page_twice(self):
        from bs4 import BeautifulSoup

        pages = {"none": lambda: None, "ramp": self.from_ramp, "template": self.from_template}
        pages["custom"] = lambda: self.post("customise-area-stops")
        for name, make in pages.items():
            make()
            for params in ({}, {"style": "__new__"}, {"view": "areas"}, {"view": "areas", "area": "start"}):
                with self.subTest(name, **params):
                    page = BeautifulSoup(self.client.get(self.form_url, params).content, "html.parser")
                    ids = [tag["id"] for tag in page.find_all(id=True) if tag["id"].startswith(("vs-", "id_"))]
                    self.assertEqual(sorted(ids), sorted(set(ids)))

    def test_a_ramp_styles_range_ramp_and_direction_are_saved(self):
        self.from_ramp()

        response = self.post(
            "save-area-style",
            ramp=self.org_ramp.pk,
            mode="continuous",
            reverse="on",
            area_min="10",
            area_max="60",
            under="clamp",
            over="transparent",
        )

        self.assertEqual(response.status_code, 302)
        self.assertEqual(self.drawn()["stops"], [[10, WHITE], [60, BLACK], [60, [0, 0, 0, 0]]])
        self.assertEqual(self.section().select_one('[name="area_min"]')["value"], "10.0")

    def test_a_refused_range_keeps_what_was_typed_and_changes_nothing(self):
        self.from_ramp()

        response = self.post("save-area-style", ramp=self.org_ramp.pk, mode="continuous", area_min="80", area_max="60")

        section = self.section(response)
        self.assertIn("greater than", self.text(section.select_one(".vs-errors")))
        self.assertEqual(section.select_one('[name="area_min"]')["value"], "80")
        self.assertEqual(self.drawn()["stops"], [[0, BLACK], [200, WHITE]])

    def test_a_template_is_changed_in_place(self):
        self.from_template()
        section = self.section()
        self.assertEqual(section.find(id="vs-area-style-form")["data-origin"], "template")
        checked = section.select_one('[name="template"][checked]')
        self.assertEqual(checked["value"], str(self.template.pk))

        self.post("save-area-style", template=self.other_template.pk, under="clamp", over="clamp")

        self.assertEqual(self.drawn()["stops"], [[-10, GREEN], [0, GREEN], [0, WHITE], [10, WHITE]])

    def test_its_stops_can_be_customised(self):
        self.from_ramp()
        self.post("customise-area-stops")

        self.assertEqual(self.section().find(id="vs-area-style-form")["data-origin"], "custom")
        self.save_rows((0, "#ff0000"), (200, "#0000ff"))

        self.assertEqual(self.drawn()["stops"], [[0, RED], [200, BLUE]])

    def test_it_can_be_started_over(self):
        self.from_ramp()
        section = self.section()
        self.assertIsNotNone(section.find("a", href=f"{self.area_url}&area=start"))

        self.from_template(self.other_template)

        self.assertEqual(AreaStyle.objects.count(), 1)
        self.assertEqual(self.drawn()["stops"][0], [-10, GREEN])

    def test_starting_over_from_scratch_replaces_it_only_once_saved(self):
        self.from_ramp()
        form = self.section(area="scratch").find(id="vs-area-style-form")
        self.assertEqual(form["data-origin"], "custom")
        self.assertEqual(form.select("#vs-area-stops-body tr"), [])
        self.assertEqual(self.drawn()["stops"][-1], [200, WHITE])

        self.save_rows((3, "#ff0000"), (4, "#0000ff"), start_over=form.select_one('[name="start_over"]')["value"])

        self.assertEqual(self.drawn()["stops"], [[3, RED], [4, BLUE]])


class LeavingTheRasterAloneTests(AreaStyleCase):
    def test_no_save_of_it_touches_the_variables_range_curve_or_styles(self):
        make_style(self.variable)
        make_style(self.variable, "analyst", is_default=False)
        before = self.raster()
        saves = {
            "template": lambda: self.post("apply-area-template", template=self.template.pk, accept_encoding="on"),
            "template in place": lambda: self.post(
                "save-area-style", template=self.other_template.pk, accept_encoding="on"
            ),
            "customise": lambda: self.post("customise-area-stops"),
            "ramp": self.from_ramp,
            "stops": lambda: self.save_rows((0, "#ff0000"), (500, "#0000ff"), start_over="scratch"),
            "sum's ramp": lambda: self.post("save-area-sum", ramp=self.org_ramp.pk),
            "the raster's again": lambda: self.post("use-default-style"),
        }
        for name, save in saves.items():
            with self.subTest(name):
                self.assertEqual(save().status_code, 302)
                self.assertEqual(self.raster(), before)

    def test_the_rasters_editor_lists_none_of_it(self):
        self.from_ramp()

        self.assertContains(self.client.get(self.form_url), "No styles yet")


class GoingBackTests(AreaStyleCase):
    def test_the_area_map_goes_back_to_the_rasters_style(self):
        make_style(self.variable)
        self.from_ramp()
        self.assertIn("use-default-style", [field["value"] for field in self.section().select('[name="action"]')])

        self.post("use-default-style")

        self.assertEqual(self.drawn()["stops"], [[0, BLACK], [50, RED]])
        self.assertIsNone(self.section().find(id="vs-area-style-form"))

    def test_the_sums_ramp_stays(self):
        self.post("save-area-sum", ramp=self.org_ramp.pk, reverse="on")
        self.from_ramp()

        self.post("use-default-style")

        own = AreaStyle.objects.get()
        self.assertEqual((own.sum_ramp, own.sum_reverse, own.stops), (self.org_ramp, True, []))


class SwitchingStatisticTests(AreaStyleCase):
    def test_mean_min_and_max_share_the_style_and_its_range_is_to_be_checked(self):
        self.from_ramp()

        response = self.client.post(
            self.form_url, {"action": "save-area-statistic", "area_statistic": "max"}, follow=True
        )

        self.assertContains(response, "Check that its range still suits the maximum.")
        self.assertEqual(self.drawn()["stops"], [[0, BLACK], [200, WHITE]])

    def test_there_is_nothing_to_check_without_a_style_or_a_change(self):
        quiet = {"action": "save-area-statistic", "area_statistic": "max"}
        self.assertNotContains(self.client.post(self.form_url, quiet, follow=True), "Check that its range")
        self.from_ramp()

        self.assertNotContains(self.client.post(self.form_url, quiet, follow=True), "Check that its range")

    def test_sum_offers_a_ramp_and_its_direction_only(self):
        self.from_template()
        self.choose("sum")

        for params in ({}, {"area": "start"}, {"area": "scratch"}):
            with self.subTest(**params):
                section = self.section(**params)

                form = section.find(id="vs-area-sum-form")
                names = {field["name"] for field in form.select("input, select") if field.get("name")}
                self.assertEqual(names - {"csrfmiddlewaretoken"}, {"action", "ramp", "reverse"})
                self.assertEqual(section.select('[name="template"], [name="stop_value"], [name="area_min"]'), [])
                self.assertIn("set aside", self.text(section))

    def test_the_fixed_style_and_the_sums_ramp_are_each_kept_while_the_other_shows(self):
        self.from_template()
        fixed = self.drawn()["stops"]

        self.choose("sum")
        self.post("save-area-sum", ramp=make_ramp("Blues", self.org, ("#0000ff", "#0000ff")).pk)
        # One area, so one sum: its one colour is the ramp's first.
        self.assertEqual([colour for _, colour in self.drawn()["stops"]], [BLUE])

        self.choose("mean")
        self.assertEqual(self.drawn()["stops"], fixed)

        self.choose("sum")
        self.assertEqual([colour for _, colour in self.drawn()["stops"]], [BLUE])
        self.assertEqual(self.section().select_one(".vs-ramp-toggle-name").get_text(strip=True), "Blues")

    def test_the_sum_runs_the_way_chosen_and_goes_back_to_the_default_styles_ramp(self):
        self.choose("sum")
        self.post("save-area-sum", ramp=self.org_ramp.pk, reverse="on")
        self.assertEqual(self.drawn()["stops"][0][1], WHITE)
        self.assertTrue(self.section().select_one('[name="reverse"]').has_attr("checked"))

        self.post("use-default-ramp")

        self.assertEqual(self.drawn()["stops"][0][1], BLACK)
        self.assertFalse(AreaStyle.objects.exists())

    def test_a_sum_needs_a_ramp_the_organisation_may_use(self):
        self.choose("sum")

        for ramp in ("", self.foreign_ramp.pk):
            with self.subTest(ramp=ramp):
                response = self.post("save-area-sum", ramp=ramp)
                self.assertIn("Pick a ramp", self.text(self.section(response).select_one(".vs-errors")))
        self.assertFalse(AreaStyle.objects.exists())


class UnitTests(AreaStyleCase):
    def test_changing_the_served_unit_keeps_what_a_colour_means(self):
        self.units("K", "K")
        self.from_ramp(area_min="273.15", area_max="303.15")

        self.units("K", "degC")

        self.assertEqual(self.drawn()["stops"], [[0, BLACK], [30, WHITE]])
        section = self.section()
        self.assertEqual(section.select_one('[name="area_min"]')["value"], "0.0")
        self.assertEqual(section.select_one('[name="area_max"]')["value"], "30.0")
        self.assertTrue(section.find(id="vs-area-unsaved").has_attr("hidden"))

    def test_correct_source_unit_reinterprets_its_stops_and_counts_them(self):
        make_style(self.variable)
        self.save_rows((1, "#ff0000"), (2, "#00ff00"), (3, "#0000ff"))
        url = reverse("variable_correct_source_unit", args=[self.collection.pk, self.variable.pk])

        self.assertContains(self.client.get(url), "Its style stops: 5 in 2 style(s).")
        self.client.post(url, {"source_unit": unit("K").pk})

        self.assertEqual([stop["value"] for stop in AreaStyle.objects.get().stops], [1, 2, 3])
        self.assertEqual(self.drawn()["stops"][0], [-272.15, RED])


class UnsavedColoursTests(AreaStyleCase):
    """The two answers the editor's script asks for; neither saves anything."""

    def ask(self, name, **params):
        return self.client.get(reverse(name, args=[self.collection.pk, self.variable.pk]), params)

    def test_a_ramps_stops_over_the_range_typed(self):
        params = {"ramp": self.org_ramp.pk, "area_min": "10", "area_max": "20", "reverse": "1"}

        answer = self.ask("variable_area_style_stops", **params)

        self.assertEqual(
            answer.json()["stops"], [{"value": 10.0, "color": "#ffffff"}, {"value": 20.0, "color": "#000000"}]
        )
        refused = self.ask("variable_area_style_stops", **{**params, "area_max": "5"})
        self.assertEqual(refused.status_code, 400)
        self.assertIn("greater than", refused.json()["error"])
        self.assertFalse(AreaStyle.objects.exists())

    def test_the_stops_and_legend_unsaved_rows_would_be_drawn_with(self):
        self.units("K", "degC")
        rows = [{"value": 0, "color": "#0000ff"}, {"value": 200, "color": "#ff0000"}]

        answer = self.ask("variable_area_style_colours", stops=json.dumps(rows), under="transparent").json()

        self.assertEqual(answer["stops"], [[0, [0, 0, 0, 0]], [0, BLUE], [200, RED]])
        self.assertEqual(answer["legend"]["ticks"], [[0.0, 0.0], [1.0, 200.0]])
        self.assertFalse(AreaStyle.objects.exists())
        self.assertEqual(self.ask("variable_area_style_colours", stops='[{"value": "x"}]').status_code, 400)


class TenancyTests(AreaStyleCase):
    def test_another_organisations_area_style_is_neither_seen_nor_changed(self):
        theirs = make_org_tree(self.other_org)["variable"]
        own = style_application.area_style_of(theirs)
        style_application.start_area_from_ramp(own, self.foreign_ramp, value_min=0, value_max=9)
        before = AreaStyle.objects.values().get()
        args = [theirs.collection_id, theirs.pk]
        page = reverse("variable_styling", args=args)

        self.assertEqual(self.client.get(page).status_code, 404)
        for action in (
            "save-area-style",
            "apply-area-template",
            "start-area-from-ramp",
            "customise-area-stops",
            "use-default-style",
            "save-area-sum",
            "use-default-ramp",
        ):
            with self.subTest(action):
                self.assertEqual(self.client.post(page, {"action": action}).status_code, 404)
        for name in ("variable_area_style_stops", "variable_area_style_colours"):
            self.assertEqual(self.client.get(reverse(name, args=args)).status_code, 404)
        self.assertEqual(AreaStyle.objects.values().get(), before)

    def test_a_visitor_who_is_not_signed_in_changes_nothing(self):
        self.client.logout()

        self.assertEqual(self.from_ramp().status_code, 302)
        self.assertFalse(AreaStyle.objects.exists())


class AreaStyleNotPublishedTests(NotPublishedTests):
    """With an area style, tiles, STAC and WMTS answer as they did without it."""

    def test_an_area_style_changes_nothing_published(self):
        before = self.published()

        self.client.post(
            self.form_url,
            {
                "action": "start-area-from-ramp",
                "ramp": self.org_ramp.pk,
                "mode": "stepped",
                "steps": "4",
                "area_min": "7",
                "area_max": "777",
            },
        )
        self.client.post(self.form_url, {"action": "save-area-sum", "ramp": self.global_ramp.pk})

        own = AreaStyle.objects.get()
        self.assertEqual((own.is_fixed, own.sum_ramp), (True, self.global_ramp))
        self.assertEqual(self.published(), before)

    def test_it_never_warms_the_palette_cache(self):
        with (
            mock.patch("georiva.core.machine_plane.palette_cache.warm_variable") as warm,
            self.captureOnCommitCallbacks(execute=True),
        ):
            self.client.post(
                self.form_url,
                {
                    "action": "start-area-from-ramp",
                    "ramp": self.org_ramp.pk,
                    "mode": "continuous",
                    "area_min": "7",
                    "area_max": "777",
                },
            )
            self.assertTrue(AreaStyle.objects.exists())
            self.client.post(self.form_url, {"action": "use-default-style"})
        warm.assert_not_called()
