"""The Styling surface (ADR 0022, issue #321): one place where styling is tuned.

Three seams:

* the model — stop ordering on ``VariableStyle.clean()`` and the atomic
  default-promotion helper, neither of which the earlier slices needed;
* the admin surface — the collection Styling page and the canonical
  per-variable form, driven through the admin test client: listing with
  swatches, ramp application, stop fine-tuning, default promotion, deletion
  guards, and org scoping of ramp choices;
* the map preview (#382) — which item it draws and what the panel says when
  there is nothing to draw. The map itself is JavaScript and is verified by
  hand, as ``item_preview.html``'s already is; what is tested here is the
  contract the page hands it.
"""

import json
from datetime import UTC, datetime

from django.core.exceptions import ValidationError
from django.test import TestCase
from django.urls import reverse

from georiva.core import style_application
from georiva.core.machine_plane import titiler_encoded_preview_url
from georiva.core.models import (
    Asset,
    Collection,
    ColorRamp,
    ColorRampStop,
    Item,
    OutOfRange,
    Variable,
    VariableStyle,
)
from georiva.organisations.models import OrganisationMembership
from georiva.organisations.testing import dial_org, make_org_tree, make_organisation
from georiva.organisations.tests.factories import (
    PASSWORD,
    grant_everything,
    make_user,
)

STORE = "https://data.upstream.example/gfs/v0.1.0.icechunk"


def make_ramp(name="Test ramp", organisation=None, hexes=("#000000", "#ffffff")):
    ramp = ColorRamp.objects.create(name=name, organisation=organisation)
    for i, hex_value in enumerate(hexes):
        ColorRampStop.objects.create(ramp=ramp, hex_value=hex_value, sort_order=i)
    return ramp


class VariableStyleOrderingTests(TestCase):
    """Stop ordering is validated on the model — the single home of the rule."""

    @classmethod
    def setUpTestData(cls):
        cls.tree = make_org_tree(make_organisation())

    def _style(self, stops):
        return VariableStyle(
            variable=self.tree["variable"],
            name="Default",
            slug="default",
            stops=stops,
        )

    def test_descending_stop_values_are_rejected(self):
        style = self._style(
            [
                {"value": 10.0, "color": "#000000"},
                {"value": 5.0, "color": "#ffffff"},
            ]
        )
        with self.assertRaises(ValidationError) as caught:
            style.full_clean()
        self.assertIn("stops", caught.exception.error_dict)

    def test_equal_neighbouring_values_are_allowed(self):
        # Stepped snapshots share class-boundary values by construction.
        style = self._style(
            [
                {"value": 0.0, "color": "#000000"},
                {"value": 5.0, "color": "#000000"},
                {"value": 5.0, "color": "#ffffff"},
                {"value": 10.0, "color": "#ffffff"},
            ]
        )
        style.full_clean()

    def test_ascending_stop_values_are_allowed(self):
        style = self._style(
            [
                {"value": 0.0, "color": "#000000"},
                {"value": 50.0, "color": "#ffffff"},
            ]
        )
        style.full_clean()


class PromoteToDefaultTests(TestCase):
    """The atomic demote-then-promote the partial unique constraint demands."""

    @classmethod
    def setUpTestData(cls):
        cls.tree = make_org_tree(make_organisation())
        cls.official = VariableStyle.objects.create(
            variable=cls.tree["variable"],
            name="Official",
            slug="official",
            is_default=True,
        )
        cls.analyst = VariableStyle.objects.create(
            variable=cls.tree["variable"],
            name="Analyst",
            slug="analyst",
        )

    def test_promoting_flips_the_default_in_one_gesture(self):
        self.analyst.promote_to_default()
        self.official.refresh_from_db()
        self.analyst.refresh_from_db()
        self.assertFalse(self.official.is_default)
        self.assertTrue(self.analyst.is_default)

    def test_promoting_the_current_default_is_a_no_op(self):
        self.official.promote_to_default()
        self.official.refresh_from_db()
        self.assertTrue(self.official.is_default)
        self.assertEqual(
            VariableStyle.objects.filter(variable=self.tree["variable"], is_default=True).count(),
            1,
        )


class StylingSurfaceTestCase(TestCase):
    """Shared fixture: one org tree, ramps in every tier, a signed-in member."""

    @classmethod
    def setUpTestData(cls):
        cls.org = make_organisation()
        cls.other_org = make_organisation("other-org")
        cls.tree = make_org_tree(cls.org)
        cls.collection = cls.tree["collection"]
        cls.variable = cls.tree["variable"]
        cls.global_ramp = ColorRamp.objects.get(organisation__isnull=True, name="viridis")
        cls.org_ramp = make_ramp("House Rainfall", organisation=cls.org)
        cls.foreign_ramp = make_ramp("Foreign Rainfall", organisation=cls.other_org)

    def setUp(self):
        self.user = grant_everything(make_user("amina"))
        OrganisationMembership.objects.create(
            user=self.user,
            organisation=self.org,
            role=OrganisationMembership.Role.ADMIN,
        )
        dial_org(self.client)
        self.client.login(username="amina", password=PASSWORD)

    @property
    def page_url(self):
        return reverse("collection_styling", args=[self.collection.pk])

    @property
    def form_url(self):
        return reverse("variable_styling", args=[self.collection.pk, self.variable.pk])

    @property
    def stops_url(self):
        return reverse("variable_style_stops", args=[self.collection.pk, self.variable.pk])


class StylingPageTests(StylingSurfaceTestCase):
    """The collection-level listing: every variable, range, default swatch."""

    def test_lists_every_variable_with_its_range(self):
        response = self.client.get(self.page_url)
        self.assertEqual(response.status_code, 200)
        self.assertContains(response, self.variable.name)
        self.assertContains(response, "0")
        self.assertContains(response, "50")
        self.assertContains(response, self.form_url)

    def test_a_styleless_variable_shows_the_grayscale_default(self):
        response = self.client.get(self.page_url)
        self.assertContains(response, "Grayscale")

    def test_a_styled_variable_shows_its_default_swatch(self):
        VariableStyle.objects.create(
            variable=self.variable,
            name="Official",
            slug="official",
            is_default=True,
            stops=[
                {"value": 0.0, "color": "#123456"},
                {"value": 50.0, "color": "#654321"},
            ],
        )
        response = self.client.get(self.page_url)
        self.assertContains(response, "#123456")

    def test_another_organisations_collection_is_not_found(self):
        foreign = make_org_tree(self.other_org)["collection"]
        response = self.client.get(reverse("collection_styling", args=[foreign.pk]))
        self.assertEqual(response.status_code, 404)

    def test_the_collection_items_page_links_here(self):
        response = self.client.get(reverse("collection_items_list", args=[self.collection.pk]))
        self.assertContains(response, self.page_url)


class VariableStylingFormTests(StylingSurfaceTestCase):
    """The canonical per-variable form."""

    def test_the_form_renders_with_range_and_ramp_choices(self):
        response = self.client.get(self.form_url)
        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "viridis")
        self.assertContains(response, "House Rainfall")

    def test_ramp_choices_do_not_include_another_organisations(self):
        response = self.client.get(self.form_url)
        self.assertNotContains(response, "Foreign Rainfall")

    # -- the ramp picker (#383) --------------------------------------------

    def test_ramps_reach_the_page_grouped_by_type(self):
        """Grouping is the picker's one piece of teaching: an anomaly field
        wants a diverging ramp and a total wants a sequential one, and a flat
        list leaves that to memory."""
        diverging = make_ramp("House Anomaly", organisation=self.org)
        diverging.ramp_type = ColorRamp.RampType.DIVERGING
        diverging.save()

        response = self.client.get(self.form_url)
        groups = response.context["ramp_groups"]

        self.assertEqual([group["label"] for group in groups], ["Sequential", "Diverging"])
        names = {group["label"]: [ramp["name"] for ramp in group["ramps"]] for group in groups}
        self.assertIn("viridis", names["Sequential"])
        self.assertIn("RdBu", names["Diverging"])
        # Each ramp appears under its own type and nowhere else.
        self.assertIn("House Anomaly", names["Diverging"])
        self.assertNotIn("House Anomaly", names["Sequential"])

    def test_every_ramp_carries_its_own_gradient(self):
        # The markup needs no lookup table beside it, and the browser repaints
        # the toggle from the row it was handed.
        response = self.client.get(self.form_url)
        ramps = [ramp for group in response.context["ramp_groups"] for ramp in group["ramps"]]
        self.assertTrue(ramps)
        self.assertTrue(all(ramp["gradient"].startswith("linear-gradient") for ramp in ramps))

    def test_another_organisations_ramp_is_in_no_group(self):
        response = self.client.get(self.form_url)
        names = [ramp["name"] for group in response.context["ramp_groups"] for ramp in group["ramps"]]
        self.assertIn("House Rainfall", names)
        self.assertNotIn("Foreign Rainfall", names)

    def test_the_saved_ramp_comes_back_marked_selected(self):
        VariableStyle.objects.create(
            variable=self.variable,
            name="Official",
            slug="official",
            is_default=True,
            ramp=self.org_ramp,
        )
        response = self.client.get(self.form_url)
        self.assertEqual(response.context["selected_ramp"]["name"], "House Rainfall")

    def test_a_styleless_variable_has_no_selected_ramp(self):
        response = self.client.get(self.form_url)
        self.assertIsNone(response.context["selected_ramp"])

    def test_the_ramp_still_saves_through_the_hidden_input(self):
        """The picker is presentation: the field is still a scoped
        ModelChoiceField named `ramp`, so nothing about saving moved."""
        style = style_application.start_from_ramp(self.global_ramp, self.variable)
        response = self.client.post(
            self.form_url,
            {
                "action": "save-style",
                "style_slug": style.slug,
                "name": "Official",
                "ramp": str(self.org_ramp.pk),
                "mode": VariableStyle.Mode.CONTINUOUS,
                "steps": "",
            },
        )
        self.assertEqual(response.status_code, 302)
        self.assertEqual(VariableStyle.objects.get(variable=self.variable).ramp, self.org_ramp)

    # -- range -------------------------------------------------------------

    def test_saving_the_range_updates_the_variable(self):
        response = self.client.post(
            self.form_url,
            {
                "action": "save-range",
                "value_min": "-10",
                "value_max": "45",
                "scale_type": Variable.ScaleType.LINEAR,
            },
        )
        self.assertEqual(response.status_code, 302)
        self.variable.refresh_from_db()
        self.assertEqual(self.variable.value_range, (-10.0, 45.0))

    def test_an_inverted_range_is_rejected_with_the_models_message(self):
        response = self.client.post(
            self.form_url,
            {
                "action": "save-range",
                "value_min": "45",
                "value_max": "10",
                "scale_type": Variable.ScaleType.LINEAR,
            },
        )
        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "Maximum value must be greater than minimum value.")
        self.variable.refresh_from_db()
        self.assertEqual(self.variable.value_range, (0.0, 50.0))

    def test_a_range_edit_alone_never_rewrites_stops(self):
        tuned = [
            {"value": 0.0, "color": "#111111"},
            {"value": 50.0, "color": "#222222"},
        ]
        style = VariableStyle.objects.create(
            variable=self.variable,
            name="Official",
            slug="official",
            is_default=True,
            ramp=self.org_ramp,
            stops=tuned,
        )
        response = self.client.post(
            self.form_url,
            {
                "action": "save-range",
                "value_min": "-20",
                "value_max": "60",
                "scale_type": Variable.ScaleType.LINEAR,
            },
        )
        self.assertEqual(response.status_code, 302)
        style.refresh_from_db()
        self.assertEqual(style.stops, tuned)

    # -- style creation ----------------------------------------------------

    def test_creating_a_style_with_a_ramp_generates_stops_over_the_range(self):
        response = self.client.post(
            self.form_url,
            {
                "action": "start-from-ramp",
                "ramp": str(self.org_ramp.pk),
                "mode": VariableStyle.Mode.CONTINUOUS,
                "steps": "",
            },
        )
        self.assertEqual(response.status_code, 302)
        style = VariableStyle.objects.get(variable=self.variable)
        self.assertEqual(style.name, "House Rainfall")
        self.assertEqual(style.slug, "house-rainfall")
        self.assertEqual(
            style.stops,
            [
                {"value": 0.0, "color": "#000000"},
                {"value": 50.0, "color": "#ffffff"},
            ],
        )

    def test_the_first_style_becomes_the_default(self):
        self.client.post(
            self.form_url,
            {
                "action": "start-from-ramp",
                "ramp": str(self.org_ramp.pk),
                "mode": VariableStyle.Mode.CONTINUOUS,
                "steps": "",
            },
        )
        self.assertTrue(VariableStyle.objects.get(variable=self.variable).is_default)

    def test_a_second_style_does_not_steal_the_default(self):
        VariableStyle.objects.create(
            variable=self.variable,
            name="Official",
            slug="official",
            is_default=True,
        )
        self.client.post(
            self.form_url,
            {
                "action": "start-from-ramp",
                "ramp": str(self.org_ramp.pk),
                "mode": VariableStyle.Mode.CONTINUOUS,
                "steps": "",
            },
        )
        analyst = VariableStyle.objects.get(variable=self.variable, slug="house-rainfall")
        self.assertFalse(analyst.is_default)

    def test_stepped_mode_produces_n_discrete_classes(self):
        response = self.client.post(
            self.form_url,
            {
                "action": "start-from-ramp",
                "ramp": str(self.org_ramp.pk),
                "mode": VariableStyle.Mode.STEPPED,
                "steps": "7",
            },
        )
        self.assertEqual(response.status_code, 302)
        style = VariableStyle.objects.get(variable=self.variable)
        # Two stops per class keep the edges hard through interpolation.
        self.assertEqual(len(style.stops), 14)
        self.assertEqual(style.steps, 7)

    def test_a_foreign_ramp_is_not_accepted(self):
        response = self.client.post(
            self.form_url,
            {
                "action": "save-style",
                "style_slug": "",
                "name": "Official",
                "ramp": str(self.foreign_ramp.pk),
                "mode": VariableStyle.Mode.CONTINUOUS,
                "steps": "",
            },
        )
        self.assertEqual(response.status_code, 200)
        self.assertFalse(VariableStyle.objects.filter(variable=self.variable).exists())

    # -- fine-tuning -------------------------------------------------------

    def test_submitted_stops_are_saved_verbatim(self):
        style = VariableStyle.objects.create(
            variable=self.variable,
            name="Official",
            slug="official",
            is_default=True,
            ramp=self.org_ramp,
            stops=[
                {"value": 0.0, "color": "#000000"},
                {"value": 50.0, "color": "#ffffff"},
            ],
        )
        response = self.client.post(
            self.form_url,
            {
                "action": "save-style",
                "style_slug": "official",
                "name": "Official",
                "ramp": str(self.org_ramp.pk),
                "mode": VariableStyle.Mode.CONTINUOUS,
                "steps": "",
                "stop_value": ["0", "0", "50"],
                "stop_color": ["#0000ff", "#ffffff", "#ff0000"],
            },
        )
        self.assertEqual(response.status_code, 302)
        style.refresh_from_db()
        self.assertEqual(
            style.stops,
            [
                {"value": 0.0, "color": "#0000ff"},
                {"value": 0.0, "color": "#ffffff"},
                {"value": 50.0, "color": "#ff0000"},
            ],
        )

    def test_out_of_order_stops_are_rejected(self):
        VariableStyle.objects.create(
            variable=self.variable,
            name="Official",
            slug="official",
            is_default=True,
        )
        response = self.client.post(
            self.form_url,
            {
                "action": "save-style",
                "style_slug": "official",
                "name": "Official",
                "ramp": "",
                "mode": VariableStyle.Mode.CONTINUOUS,
                "steps": "",
                "stop_value": ["50", "0"],
                "stop_color": ["#000000", "#ffffff"],
            },
        )
        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "ascending")

    def test_a_stop_value_that_is_not_finite_is_rejected(self):
        style = VariableStyle.objects.create(
            variable=self.variable, name="Official", slug="official", stops=[{"value": 0, "color": "#000000"}]
        )
        for typed in ("inf", "nan", "1e999"):
            with self.subTest(typed=typed):
                response = self.client.post(
                    self.form_url,
                    {
                        "action": "save-style",
                        "style_slug": "official",
                        "name": "Official",
                        "mode": "continuous",
                        "stop_value": ["0", typed],
                        "stop_color": ["#000000", "#ffffff"],
                    },
                )
                self.assertEqual(response.status_code, 200)
                self.assertContains(response, f"Not a number: {typed}")
                # The row is still there to correct.
                self.assertIn({"value": typed, "color": "#ffffff"}, response.context["stop_rows"])
                style.refresh_from_db()
                self.assertEqual(style.stops, [{"value": 0, "color": "#000000"}])

    def test_a_non_numeric_stop_value_is_rejected(self):
        VariableStyle.objects.create(
            variable=self.variable,
            name="Official",
            slug="official",
            is_default=True,
        )
        response = self.client.post(
            self.form_url,
            {
                "action": "save-style",
                "style_slug": "official",
                "name": "Official",
                "ramp": "",
                "mode": VariableStyle.Mode.CONTINUOUS,
                "steps": "",
                "stop_value": ["zero"],
                "stop_color": ["#000000"],
            },
        )
        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "Not a number")

    def test_a_non_hex_color_is_rejected(self):
        VariableStyle.objects.create(
            variable=self.variable,
            name="Official",
            slug="official",
            is_default=True,
        )
        response = self.client.post(
            self.form_url,
            {
                "action": "save-style",
                "style_slug": "official",
                "name": "Official",
                "ramp": "",
                "mode": VariableStyle.Mode.CONTINUOUS,
                "steps": "",
                "stop_value": ["0"],
                "stop_color": ["red;}"],
            },
        )
        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "hex color")

    # -- applying a ramp ---------------------------------------------------

    def test_applying_a_ramp_writes_nothing(self):
        """Applying is a form gesture now (#382), not a database write.

        The endpoint hands back stops the browser fills the form with; only
        Save persists them. A saved snapshot the operator has not saved over
        must therefore come back untouched.
        """
        tuned = [
            {"value": 0.0, "color": "#111111"},
            {"value": 25.0, "color": "#123123"},
            {"value": 50.0, "color": "#222222"},
        ]
        style = VariableStyle.objects.create(
            variable=self.variable,
            name="Official",
            slug="official",
            is_default=True,
            ramp=self.org_ramp,
            stops=tuned,
        )
        response = self.client.get(self.stops_url, {"ramp": str(self.org_ramp.pk), "mode": "continuous"})
        self.assertEqual(response.status_code, 200)
        style.refresh_from_db()
        self.assertEqual(style.stops, tuned)

    def test_the_generated_stops_are_the_ramp_over_the_saved_range(self):
        response = self.client.get(self.stops_url, {"ramp": str(self.org_ramp.pk), "mode": "continuous"})
        self.assertEqual(
            response.json()["stops"],
            [
                {"value": 0.0, "color": "#000000"},
                {"value": 50.0, "color": "#ffffff"},
            ],
        )

    def test_stepped_generation_doubles_each_class_boundary(self):
        response = self.client.get(
            self.stops_url,
            {"ramp": str(self.org_ramp.pk), "mode": "stepped", "steps": "7"},
        )
        # Two stops per class keep the edges hard through interpolation.
        self.assertEqual(len(response.json()["stops"]), 14)

    def test_stepped_generation_without_classes_is_refused(self):
        response = self.client.get(self.stops_url, {"ramp": str(self.org_ramp.pk), "mode": "stepped"})
        self.assertEqual(response.status_code, 400)
        self.assertIn("classes", response.json()["error"])

    def test_an_unknown_rendering_mode_is_refused(self):
        response = self.client.get(self.stops_url, {"ramp": str(self.org_ramp.pk), "mode": "swirly"})
        self.assertEqual(response.status_code, 400)

    def test_generating_without_a_ramp_is_refused(self):
        response = self.client.get(self.stops_url, {"mode": "continuous"})
        self.assertEqual(response.status_code, 400)
        self.assertIn("ramp", response.json()["error"])

    def test_a_non_numeric_ramp_is_refused_rather_than_erroring(self):
        response = self.client.get(self.stops_url, {"ramp": "viridis", "mode": "continuous"})
        self.assertEqual(response.status_code, 400)

    def test_another_organisations_ramp_cannot_be_generated_from(self):
        response = self.client.get(
            self.stops_url,
            {"ramp": str(self.foreign_ramp.pk), "mode": "continuous"},
        )
        self.assertEqual(response.status_code, 400)

    def test_another_organisations_variable_is_not_found(self):
        foreign = make_org_tree(self.other_org)
        response = self.client.get(
            reverse(
                "variable_style_stops",
                args=[foreign["collection"].pk, foreign["variable"].pk],
            ),
            {"ramp": str(self.org_ramp.pk), "mode": "continuous"},
        )
        self.assertEqual(response.status_code, 404)


class PreviewColourTableTests(StylingSurfaceTestCase):
    """The map preview colours unsaved stops with the colour table they would
    get once saved (#785), asked of the server rather than worked out in the page."""

    STOPS = [
        {"value": 0.0, "color": "#2166ac"},
        {"value": 20.0, "color": "#2166ac"},
        {"value": 20.0, "color": "#b2182b"},
        {"value": 50.0, "color": "#b2182b"},
    ]

    @property
    def colours_url(self):
        return reverse("variable_style_colours", args=[self.collection.pk, self.variable.pk])

    def test_unsaved_stops_get_the_table_titiler_colours_them_with_once_saved(self):
        from georiva.core.machine_plane.palette_cache import build_variable_payload

        response = self.client.get(self.colours_url, {"stops": json.dumps(self.STOPS)})
        self.assertEqual(response.status_code, 200)

        VariableStyle.objects.create(variable=self.variable, name="S", slug="s", is_default=True, stops=self.STOPS)
        colormap = build_variable_payload(Variable.objects.get(pk=self.variable.pk))["colormap"]
        self.assertEqual(response.json()["colourTable"], [colormap[code] for code in range(256)])

    def test_unsaved_stops_get_the_legend_they_would_get_once_saved(self):
        # The Styling page's preview bar is drawn from it (#812), like every other legend.
        from georiva.core.machine_plane.render_contract import render_contract

        response = self.client.get(self.colours_url, {"stops": json.dumps(self.STOPS)})

        VariableStyle.objects.create(variable=self.variable, name="S", slug="s", is_default=True, stops=self.STOPS)
        self.assertEqual(response.json()["legend"], render_contract(Variable.objects.get(pk=self.variable.pk)).legend)

    def test_the_styling_page_draws_its_preview_bar_with_the_shared_legend(self):
        # Even with no data to map, the bar is the legend every other page draws.
        response = self.client.get(self.form_url)

        self.assertContains(response, "js/legend.js")
        self.assertContains(response, f'data-legend-url="{self.colours_url}"')

    def test_no_stops_is_grayscale(self):
        response = self.client.get(self.colours_url, {"stops": "[]"})
        self.assertEqual(response.json()["colourTable"][128], [128, 128, 128, 255])

    def test_malformed_stops_are_refused(self):
        for stops in (
            "not json",
            '[{"value": "x", "color": "#fff"}]',
            '[{"value": 1, "color": "red"}]',
            '[{"value": 1, "color": "#fff"}, {"value": Infinity, "color": "#fff"}]',
        ):
            with self.subTest(stops=stops):
                self.assertEqual(self.client.get(self.colours_url, {"stops": stops}).status_code, 400)

    def test_another_organisations_variable_is_not_found(self):
        foreign = make_org_tree(self.other_org)
        url = reverse("variable_style_colours", args=[foreign["collection"].pk, foreign["variable"].pk])
        self.assertEqual(self.client.get(url, {"stops": "[]"}).status_code, 404)


class UnderOverTests(StylingSurfaceTestCase):
    """Every style, hand-made ones included, says what values beyond its stops
    are drawn as (#788): the end colour, or nothing."""

    STOPS = [{"value": 0.5, "color": "#a0c8f0"}, {"value": 50.0, "color": "#08306b"}]

    def setUp(self):
        super().setUp()
        self.style = VariableStyle.objects.create(
            variable=self.variable, name="Rain", slug="rain", is_default=True, stops=self.STOPS
        )

    def post_style(self, **fields):
        return self.client.post(
            self.form_url,
            {
                "action": "save-style",
                "style_slug": "rain",
                "name": "Rain",
                "ramp": "",
                "mode": VariableStyle.Mode.CONTINUOUS,
                "steps": "",
                "stop_value": ["0.5", "50"],
                "stop_color": ["#a0c8f0", "#08306b"],
                **fields,
            },
        )

    def test_an_existing_style_clamps(self):
        self.assertEqual((self.style.under, self.style.over), (OutOfRange.CLAMP, OutOfRange.CLAMP))

    def test_the_form_shows_both_settings(self):
        response = self.client.get(self.form_url)
        self.assertContains(response, 'name="under"')
        self.assertContains(response, 'name="over"')

    def test_under_and_over_are_saved(self):
        response = self.post_style(under=OutOfRange.TRANSPARENT, over=OutOfRange.CLAMP)
        self.assertEqual(response.status_code, 302)
        self.style.refresh_from_db()
        self.assertEqual((self.style.under, self.style.over), (OutOfRange.TRANSPARENT, OutOfRange.CLAMP))

    def test_an_unknown_setting_is_refused(self):
        response = self.post_style(under="hidden", over=OutOfRange.CLAMP)
        self.assertEqual(response.status_code, 200)
        self.style.refresh_from_db()
        self.assertEqual(self.style.under, OutOfRange.CLAMP)

    def test_the_preview_colours_unsaved_settings_as_titiler_will_once_saved(self):
        from georiva.core.machine_plane.palette_cache import build_variable_payload

        url = reverse("variable_style_colours", args=[self.collection.pk, self.variable.pk])
        response = self.client.get(
            url, {"stops": json.dumps(self.STOPS), "under": OutOfRange.TRANSPARENT, "over": OutOfRange.TRANSPARENT}
        )
        self.assertEqual(response.status_code, 200)

        self.post_style(under=OutOfRange.TRANSPARENT, over=OutOfRange.TRANSPARENT)
        colormap = build_variable_payload(Variable.objects.get(pk=self.variable.pk))["colormap"]
        table = response.json()["colourTable"]
        self.assertEqual(table, [colormap[code] for code in range(256)])
        self.assertEqual(table[0][3], 0)

    def test_the_preview_refuses_an_unknown_setting(self):
        url = reverse("variable_style_colours", args=[self.collection.pk, self.variable.pk])
        response = self.client.get(url, {"stops": json.dumps(self.STOPS), "under": "hidden"})
        self.assertEqual(response.status_code, 400)


class StyleSetManagementTests(StylingSurfaceTestCase):
    """Named styles: promote-to-default and deletion guards."""

    def setUp(self):
        super().setUp()
        self.official = VariableStyle.objects.create(
            variable=self.variable,
            name="Official",
            slug="official",
            is_default=True,
        )
        self.analyst = VariableStyle.objects.create(
            variable=self.variable,
            name="Analyst",
            slug="analyst",
        )

    def test_promoting_a_style_flips_the_default(self):
        response = self.client.post(
            self.form_url,
            {
                "action": "promote",
                "style_slug": "analyst",
            },
        )
        self.assertEqual(response.status_code, 302)
        self.official.refresh_from_db()
        self.analyst.refresh_from_db()
        self.assertFalse(self.official.is_default)
        self.assertTrue(self.analyst.is_default)

    def test_deleting_a_style_is_the_styleguides_destructive_button(self):
        response = self.client.get(self.form_url)

        self.assertContains(response, 'class="button button-small no"')

    def test_a_non_default_style_can_be_deleted(self):
        response = self.client.post(
            self.form_url,
            {
                "action": "delete-style",
                "style_slug": "analyst",
            },
        )
        self.assertEqual(response.status_code, 302)
        self.assertFalse(VariableStyle.objects.filter(pk=self.analyst.pk).exists())

    def test_the_default_cannot_be_deleted_while_siblings_remain(self):
        response = self.client.post(
            self.form_url,
            {
                "action": "delete-style",
                "style_slug": "official",
            },
        )
        self.assertEqual(response.status_code, 302)
        self.assertTrue(VariableStyle.objects.filter(pk=self.official.pk).exists())

    def test_the_last_style_can_be_deleted_back_to_grayscale(self):
        self.analyst.delete()
        response = self.client.post(
            self.form_url,
            {
                "action": "delete-style",
                "style_slug": "official",
            },
        )
        self.assertEqual(response.status_code, 302)
        self.assertFalse(VariableStyle.objects.filter(variable=self.variable).exists())


class UnstyledVariableTests(StylingSurfaceTestCase):
    def test_a_variable_created_without_a_range_gets_the_grayscale_default(self):
        """The seeding fallback: a variable provisioned with no declared range
        comes up 0–1 grayscale, to be tuned on the Styling page."""
        variable = Variable.objects.create(
            collection=self.collection,
            name="Fresh",
            slug="fresh",
            source_unit=self.variable.unit,
            unit=self.variable.unit,
        )
        self.assertEqual((variable.value_min, variable.value_max), (0.0, 1.0))


class PreviewItemChoiceTests(TestCase):
    """Which item the map preview draws (#382).

    The rule is newest run, earliest horizon — because a forecast feed's newest
    *valid* time is its furthest horizon, and styling against a ten-day-out
    field judges a guess rather than the weather.
    """

    @classmethod
    def setUpTestData(cls):
        cls.tree = make_org_tree(make_organisation())
        cls.variable = cls.tree["variable"]
        cls.collection = cls.tree["collection"]
        # The fixture's own asset carries no format, so it is not a COG and
        # never stands in for one.
        cls.tree["item"].delete()

    def _item(
        self, time, reference_time=None, fmt=Asset.Format.COG, variable=None, bounds=(0, 0, 10, 10), href="x.tif"
    ):
        item = Item.objects.create(
            collection=self.collection,
            time=time,
            reference_time=reference_time,
            bounds=list(bounds),
        )
        Asset.objects.create(
            item=item,
            variable=variable or self.variable,
            href=href,
            format=fmt,
        )
        return item

    def test_a_forecast_feed_previews_the_newest_runs_earliest_horizon(self):
        old_run = datetime(2026, 3, 1, tzinfo=UTC)
        new_run = datetime(2026, 3, 2, tzinfo=UTC)
        self._item(datetime(2026, 3, 10, tzinfo=UTC), old_run)
        analysis = self._item(new_run, new_run)
        # The furthest horizon of the newest run: newest valid time overall,
        # and the wrong answer.
        self._item(datetime(2026, 3, 12, tzinfo=UTC), new_run)
        self.assertEqual(Item.objects.latest_for_variable(self.variable), analysis)

    def test_a_feed_without_reference_times_previews_the_newest_valid_time(self):
        self._item(datetime(2026, 3, 1, tzinfo=UTC))
        newest = self._item(datetime(2026, 3, 3, tzinfo=UTC))
        self.assertEqual(Item.objects.latest_for_variable(self.variable), newest)

    def test_an_item_carrying_no_cog_is_not_a_candidate(self):
        self._item(datetime(2026, 3, 3, tzinfo=UTC), fmt=Asset.Format.PNG)
        self.assertIsNone(Item.objects.latest_for_variable(self.variable))

    def test_another_variables_item_is_not_a_candidate(self):
        other = Variable.objects.create(
            collection=self.collection,
            name="Other",
            slug="other",
            source_unit=self.variable.unit,
            unit=self.variable.unit,
            value_min=0,
            value_max=1,
        )
        self._item(datetime(2026, 3, 3, tzinfo=UTC), variable=other)
        self.assertIsNone(Item.objects.latest_for_variable(self.variable))

    def test_a_variable_with_no_items_previews_nothing(self):
        self.assertIsNone(Item.objects.latest_for_variable(self.variable))

    def test_a_store_backed_variable_previews_its_newest_run(self):
        # Titiler draws a Store asset from its Upstream store (ADR 0044 §9, #686).
        run = datetime(2026, 3, 2, tzinfo=UTC)
        analysis = self._item(run, run, fmt=Asset.Format.ZARR, href=STORE)
        self._item(datetime(2026, 3, 3, tzinfo=UTC), run, fmt=Asset.Format.ZARR, href=STORE)
        self.assertEqual(Item.objects.latest_for_variable(self.variable), analysis)

    def test_a_zarr_kept_here_is_not_a_candidate(self):
        self._item(datetime(2026, 3, 3, tzinfo=UTC), fmt=Asset.Format.ZARR, href="kenya/x.zarr")
        self.assertIsNone(Item.objects.latest_for_variable(self.variable))


class PreviewStepTests(TestCase):
    """Stepping the map preview through time (#570).

    Neighbours are the variable's COG items ordered by valid time *within the
    run* — a forecast's horizons, or plain time order on a feed with no run.
    """

    @classmethod
    def setUpTestData(cls):
        cls.tree = make_org_tree(make_organisation())
        cls.variable = cls.tree["variable"]
        cls.collection = cls.tree["collection"]
        cls.tree["item"].delete()

    def _item(self, time, reference_time=None, fmt=Asset.Format.COG, variable=None, href="x.tif"):
        item = Item.objects.create(
            collection=self.collection, time=time, reference_time=reference_time, bounds=[0, 0, 10, 10]
        )
        Asset.objects.create(item=item, variable=variable or self.variable, href=href, format=fmt)
        return item

    def _step(self, item, direction):
        return Item.objects.neighbour_for_variable(self.variable, item, direction)

    def test_steps_in_valid_time_order_within_a_run(self):
        run = datetime(2026, 3, 1, tzinfo=UTC)
        a = self._item(datetime(2026, 3, 1, 0, tzinfo=UTC), run)
        b = self._item(datetime(2026, 3, 1, 3, tzinfo=UTC), run)
        c = self._item(datetime(2026, 3, 1, 6, tzinfo=UTC), run)
        self.assertEqual(self._step(a, "next"), b)
        self.assertEqual(self._step(b, "next"), c)
        self.assertEqual(self._step(c, "prev"), b)

    def test_the_ends_of_a_run_have_no_neighbour(self):
        run = datetime(2026, 3, 1, tzinfo=UTC)
        a = self._item(datetime(2026, 3, 1, 0, tzinfo=UTC), run)
        b = self._item(datetime(2026, 3, 1, 3, tzinfo=UTC), run)
        self.assertIsNone(self._step(a, "prev"))
        self.assertIsNone(self._step(b, "next"))

    def test_another_runs_items_are_never_stepped_to(self):
        run = datetime(2026, 3, 1, tzinfo=UTC)
        other_run = datetime(2026, 3, 2, tzinfo=UTC)
        a = self._item(datetime(2026, 3, 1, 0, tzinfo=UTC), run)
        self._item(datetime(2026, 3, 1, 3, tzinfo=UTC), other_run)
        self.assertIsNone(self._step(a, "next"))

    def test_a_feed_without_runs_steps_through_plain_time_order(self):
        a = self._item(datetime(2026, 3, 1, tzinfo=UTC))
        b = self._item(datetime(2026, 3, 2, tzinfo=UTC))
        self.assertEqual(self._step(a, "next"), b)
        self.assertEqual(self._step(b, "prev"), a)

    def test_a_store_backed_run_is_stepped_through(self):
        run = datetime(2026, 3, 1, tzinfo=UTC)
        a = self._item(datetime(2026, 3, 1, 0, tzinfo=UTC), run, fmt=Asset.Format.ZARR, href=STORE)
        b = self._item(datetime(2026, 3, 1, 3, tzinfo=UTC), run, fmt=Asset.Format.ZARR, href=STORE)
        self.assertEqual(self._step(a, "next"), b)
        self.assertEqual(self._step(b, "prev"), a)

    def test_items_without_a_cog_for_the_variable_are_skipped(self):
        a = self._item(datetime(2026, 3, 1, tzinfo=UTC))
        self._item(datetime(2026, 3, 2, tzinfo=UTC), fmt=Asset.Format.PNG)
        c = self._item(datetime(2026, 3, 3, tzinfo=UTC))
        self.assertEqual(self._step(a, "next"), c)

    def test_an_unknown_direction_is_refused(self):
        a = self._item(datetime(2026, 3, 1, tzinfo=UTC))
        with self.assertRaises(ValueError):
            self._step(a, "sideways")


class PreviewStepEndpointTests(StylingSurfaceTestCase):
    """The JSON the preview's prev / next buttons read."""

    def setUp(self):
        super().setUp()
        Item.objects.filter(collection=self.collection).delete()
        self.run = datetime(2026, 3, 1, tzinfo=UTC)
        self.first = self._item(datetime(2026, 3, 1, 0, tzinfo=UTC))
        self.second = self._item(datetime(2026, 3, 1, 3, tzinfo=UTC))

    def _item(self, time, collection=None):
        item = Item.objects.create(
            collection=collection or self.collection, time=time, reference_time=self.run, bounds=[0.0, 0.0, 10.0, 10.0]
        )
        Asset.objects.create(item=item, variable=self.variable, href="x.tif", format=Asset.Format.COG)
        return item

    @property
    def step_url(self):
        return reverse("variable_preview_step", args=[self.collection.pk, self.variable.pk])

    def test_returns_the_neighbour_and_what_the_map_needs_to_draw_it(self):
        response = self.client.get(self.step_url, {"item": self.first.pk, "direction": "next"})
        self.assertEqual(response.status_code, 200)
        data = response.json()
        self.variable.refresh_from_db()
        self.assertEqual(data["textureUrl"], titiler_encoded_preview_url(self.second, self.variable))
        self.assertEqual(data["bounds"], [0.0, 0.0, 10.0, 10.0])
        self.assertEqual(data["itemUrl"], reverse("item_preview", args=[self.second.pk]))
        self.assertEqual(data["itemPk"], self.second.pk)
        self.assertTrue(data["hasPrev"])
        self.assertFalse(data["hasNext"])

    def test_dates_are_the_public_pages_for_the_collections_resolution(self):
        from wagtail.users.models import UserProfile

        # A day behind at these hours: the dates are UTC's whoever asks.
        UserProfile.objects.update_or_create(user=self.user, defaults={"current_time_zone": "Pacific/Honolulu"})
        for resolution, expected in (
            ("annual", "2026"),
            ("monthly", "Mar 2026"),
            ("dekadal", "01 Mar 2026"),
            ("daily", "01 Mar 2026"),
            ("hourly", "01 Mar 2026 03:00 UTC"),
            ("", "01 Mar 2026 03:00 UTC"),
        ):
            with self.subTest(resolution):
                Collection.objects.filter(pk=self.collection.pk).update(time_resolution=resolution)

                frame = self.client.get(self.step_url, {"item": self.first.pk, "direction": "next"}).json()

                self.assertEqual(frame["time"], expected)
                self.assertEqual(frame["referenceTime"], "01 Mar 2026 00:00 UTC")

    def test_an_end_of_the_run_returns_nothing(self):
        response = self.client.get(self.step_url, {"item": self.second.pk, "direction": "next"})
        self.assertEqual(response.status_code, 200)
        self.assertIsNone(response.json()["item"])

    def test_a_bad_direction_or_item_is_a_400(self):
        self.assertEqual(self.client.get(self.step_url, {"item": self.first.pk, "direction": "x"}).status_code, 400)
        self.assertEqual(self.client.get(self.step_url, {"item": "nope", "direction": "next"}).status_code, 400)

    def test_an_item_of_another_collection_is_a_404(self):
        foreign = make_org_tree(self.other_org)["item"]
        response = self.client.get(self.step_url, {"item": foreign.pk, "direction": "next"})
        self.assertEqual(response.status_code, 404)

    def test_another_organisations_variable_is_a_404(self):
        foreign_variable = make_org_tree(self.other_org)["variable"]
        url = reverse("variable_preview_step", args=[foreign_variable.collection_id, foreign_variable.pk])
        self.assertEqual(self.client.get(url, {"item": self.first.pk, "direction": "next"}).status_code, 404)

    def test_the_panel_hands_the_page_its_starting_point(self):
        response = self.client.get(self.form_url)
        config = response.context["preview"]["config"]
        self.assertEqual(config["itemPk"], self.first.pk)
        self.assertEqual(config["stepUrl"], self.step_url)
        self.assertFalse(config["hasPrev"])
        self.assertTrue(config["hasNext"])


class PreviewPanelTests(StylingSurfaceTestCase):
    """What the styling form hands the map, and what it says when it cannot."""

    def _cog_item(self, bounds=(0.0, 0.0, 10.0, 10.0)):
        item = Item.objects.create(
            collection=self.collection,
            time=datetime(2026, 4, 1, tzinfo=UTC),
            bounds=list(bounds) if bounds else None,
        )
        Asset.objects.create(
            item=item,
            variable=self.variable,
            href="x.tif",
            format=Asset.Format.COG,
        )
        return item

    def test_the_texture_url_and_extent_reach_the_page(self):
        item = self._cog_item()
        response = self.client.get(self.form_url)
        config = response.context["preview"]["config"]
        # From the database, because the texture's ``v`` token hashes the
        # range's repr — the fixture's ints and the stored floats spell it
        # differently.
        self.variable.refresh_from_db()
        self.assertEqual(config["textureUrl"], titiler_encoded_preview_url(item, self.variable))
        self.assertEqual(config["bounds"], [0.0, 0.0, 10.0, 10.0])
        # The unscale is the variable's saved range — what the texture was
        # encoded against, and what the clipping warning measures against.
        self.assertEqual(config["imageUnscale"], [0.0, 50.0])

    def test_the_panel_links_to_the_full_item_preview(self):
        item = self._cog_item()
        response = self.client.get(self.form_url)
        self.assertContains(response, reverse("item_preview", args=[item.pk]))

    def test_a_variable_with_no_ingested_data_says_so(self):
        response = self.client.get(self.form_url)
        self.assertIsNone(response.context["preview"]["config"])
        self.assertEqual(response.context["preview"]["unavailable"], "no-data")
        self.assertContains(response, "no data has been ingested")

    def test_a_switched_off_variable_says_its_map_is_not_drawn(self):
        self._cog_item()
        self.variable.is_active = False
        self.variable.save()
        response = self.client.get(self.form_url)
        self.assertEqual(response.context["preview"], {"unavailable": "switched-off", "config": None})
        self.assertContains(response, "This variable is switched off")

    def test_an_item_without_an_extent_says_so_differently(self):
        self._cog_item(bounds=None)
        response = self.client.get(self.form_url)
        self.assertEqual(response.context["preview"]["unavailable"], "no-bounds")
        self.assertContains(response, "no spatial extent")


class FitRangeHintTests(StylingSurfaceTestCase):
    """The range hint's server half (#562): the span of each style's stops,
    handed to the page so it can name the styles a fitted range would clip.
    The hint itself — when it shows, the Fit button — is JavaScript, verified
    by hand like the map."""

    def _style(self, slug, stops, **kwargs):
        return VariableStyle.objects.create(
            variable=self.variable,
            name=slug.title(),
            slug=slug,
            stops=[{"value": v, "color": "#123456"} for v in stops],
            **kwargs,
        )

    def test_each_style_hands_over_the_span_of_its_stops(self):
        self._style("official", [0, 100], is_default=True)
        self._style("analyst", [-5, 40])
        response = self.client.get(self.form_url)
        spans = {s["slug"]: s for s in response.context["style_spans"]}
        self.assertEqual((spans["official"]["min"], spans["official"]["max"]), (0, 100))
        self.assertEqual((spans["analyst"]["min"], spans["analyst"]["max"]), (-5, 40))
        self.assertEqual(spans["analyst"]["name"], "Analyst")

    def test_a_style_without_stops_is_left_out(self):
        self._style("official", [0, 100], is_default=True)
        self._style("empty", [])
        response = self.client.get(self.form_url)
        self.assertEqual([s["slug"] for s in response.context["style_spans"]], ["official"])

    def test_the_spans_reach_the_page_as_json(self):
        self._style("official", [0, 100], is_default=True)
        response = self.client.get(self.form_url)
        self.assertContains(response, 'id="vs-style-spans"')
