"""The feed wizard's own forms: what a plugin's panels say of a field is kept, a fault in the form as a whole
is said, and a refused page comes back as it was sent. Core ships no feed of its own, so these drive the base
DataFeed as the model."""

from unittest.mock import patch

from bs4 import BeautifulSoup
from django import forms
from django.core.exceptions import ValidationError
from django.urls import reverse
from wagtail.admin.panels import FieldPanel, MultiFieldPanel

from georiva.core.models import Catalog
from georiva.sources.collection_definitions import CollectionDefinition, CollectionVariable
from georiva.sources.models import DataFeed
from georiva.sources.views import _global_config_form_class

from .test_wizard_catalog_scoping import MODEL_NAME, SESSION_KEY, Step1Base, WizardStepBase


class PanelWidgetTests(WizardStepBase):
    def test_a_field_is_asked_with_the_widget_its_panel_names(self):
        """A key asked as a password stays one: it was shown in the clear."""
        panels = [
            FieldPanel("is_active"),
            MultiFieldPanel([FieldPanel("name", widget=forms.PasswordInput(render_value=True))]),
        ]
        with patch.object(DataFeed, "panels", panels):
            form = _global_config_form_class(DataFeed, include_base=True)()

        self.assertIsInstance(form.fields["name"].widget, forms.PasswordInput)
        self.assertIsInstance(form.fields["is_active"].widget, forms.CheckboxInput)


class AreaForm(forms.Form):
    """As a plugin's: a fault of two fields together is the form's, not either field's."""

    north = forms.FloatField(required=False)
    south = forms.FloatField(required=False)

    def clean(self):
        if (self.cleaned_data.get("north") is None) != (self.cleaned_data.get("south") is None):
            raise ValidationError("A bounding box needs all its sides.")


class RefusedStepTests(WizardStepBase):
    def setUp(self):
        super().setUp()
        self.hold({"catalog_mode": "select", "catalog_id": self.catalog.pk})
        patcher = patch("georiva.sources.views.get_child_model_by_name", return_value=DataFeed)
        patcher.start()
        self.addCleanup(patcher.stop)

    def hold(self, state):
        session = self.client.session
        session[SESSION_KEY] = state
        session.save()

    def test_a_fault_of_the_form_as_a_whole_is_said(self):
        url = reverse("wizard_step2_feed", kwargs={"model_name": MODEL_NAME})
        with patch("georiva.sources.views._global_config_form_class", return_value=AreaForm):
            response = self.client.post(url, {"new_feed_name": "Rain", "north": "5"})
            wrong = self.client.post(url, {"new_feed_name": "Rain", "north": "up"})

        self.assertContains(response, "A bounding box needs all its sides.")
        self.assertContains(wrong, "North: Enter a number.")

    def collections_page(self, posted=None):
        definitions = [
            CollectionDefinition(
                key=key,
                name=key.title(),
                time_resolution="daily",
                variables=[
                    CollectionVariable(key=f"{key}_{part}", name=part, source_units="mm", source_variable=part)
                    for part in ("rain", "wind")
                ],
            )
            for key in ("daily", "monthly")
        ]
        url = reverse("wizard_step3_collections", kwargs={"model_name": MODEL_NAME})
        with patch.object(DataFeed, "get_collection_definitions", return_value=definitions):
            response = self.client.post(url, posted) if posted is not None else self.client.get(url)
        self.assertEqual(response.status_code, 200)
        soup = BeautifulSoup(response.content, "html.parser")
        ticked = {
            box["value"]
            for box in soup.select("#collections-form input[type=checkbox][name]")
            if box.has_attr("checked")
        }
        return soup, ticked

    def test_a_refused_page_keeps_its_ticks(self):
        self.hold({"catalog_mode": "select", "catalog_id": self.catalog.pk, "new_feed_name": "Rain"})
        _, ticked = self.collections_page()
        self.assertEqual(
            ticked, {"daily", "daily_rain", "daily_wind", "monthly", "monthly_rain", "monthly_wind"}, "all, at first"
        )

        soup, ticked = self.collections_page({"collections": ["daily"], "vars_monthly": ["monthly_rain"]})

        self.assertIn("select at least one variable", soup.get_text())
        self.assertEqual(ticked, {"daily", "monthly_rain"})

    def test_a_page_come_back_to_keeps_what_was_chosen(self):
        self.hold(
            {
                "catalog_mode": "select",
                "catalog_id": self.catalog.pk,
                "new_feed_name": "Rain",
                "selected_collection_keys": ["daily"],
                "collections_config": {"daily": {"selected_variable_keys": ["daily_wind"]}},
            }
        )

        _, ticked = self.collections_page()

        self.assertEqual(ticked, {"daily", "daily_wind", "monthly_rain", "monthly_wind"})

    def test_the_browser_leaves_a_folded_collection_to_the_server(self):
        self.hold({"catalog_mode": "select", "catalog_id": self.catalog.pk, "new_feed_name": "Rain"})
        soup, _ = self.collections_page()

        self.assertTrue(soup.select_one("#collections-form").has_attr("novalidate"))


KEY = "k3y-of-the-provider"


class SecretTests(WizardStepBase):
    """A plugin's key is on no page once it is given, whatever its panel asks (#1129).

    A field of the base DataFeed stands for it: core ships no feed that has one.
    """

    def setUp(self):
        super().setUp()
        panels = [
            *DataFeed.base_panels,
            FieldPanel("last_run_message", widget=forms.PasswordInput(render_value=True)),
        ]
        for patcher in (
            patch.object(DataFeed, "panels", panels),
            patch("georiva.sources.views.get_child_model_by_name", return_value=DataFeed),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)

    def test_the_wizard_keeps_a_key_it_does_not_show_again(self):
        session = self.client.session
        session[SESSION_KEY] = {"catalog_mode": "select", "catalog_id": self.catalog.pk}
        session.save()
        url = reverse("wizard_step2_feed", kwargs={"model_name": MODEL_NAME})
        self.assertNotContains(self.client.get(url), "One is saved")

        refused = self.client.post(url, {"new_feed_name": "", "last_run_message": KEY})
        self.assertNotContains(refused, KEY)
        self.assertContains(refused, "type it again")

        self.client.post(url, {"new_feed_name": "Rain", "last_run_message": KEY})
        again = self.client.get(url)
        self.assertNotContains(again, KEY)
        self.assertContains(again, "One is saved: leave this empty to keep it.")

        self.client.post(url, {"new_feed_name": "Rainfall", "last_run_message": ""})
        kept = self.client.session[SESSION_KEY]
        self.assertEqual((kept["new_feed_name"], kept["global_config"]["last_run_message"]), ("Rainfall", KEY))

    def test_a_feeds_settings_keep_the_key_unless_another_is_typed(self):
        feed = DataFeed.objects.create(name="Rain", catalog=self.catalog, last_run_message=KEY)
        url = reverse("data_feed_edit", args=[feed.pk])
        page = self.client.get(url)
        self.assertNotContains(page, KEY)
        self.assertContains(page, "One is saved: leave this empty to keep it.")

        for typed, saved in (("", KEY), ("another", "another")):
            with self.subTest(typed=typed):
                sent = {"name": "Rainfall", "is_active": "on", "interval_minutes": 60, "last_run_message": typed}
                self.assertRedirects(self.client.post(url, sent), url)
                feed.refresh_from_db()
                self.assertEqual((feed.name, feed.last_run_message), ("Rainfall", saved))


class ExistingCatalogTests(Step1Base):
    def test_only_a_catalog_of_the_files_the_source_brings_is_offered(self):
        grib = Catalog.objects.create(
            organisation=self.catalog.organisation, name="GFS", slug="gfs", file_format="grib2"
        )

        response = self._step1()
        self.assertEqual(list(response.context["unclaimed_catalogs"]), [self.catalog])
        self.assertContains(response, "Only catalogs of GeoTIFF files")

        refused = self._step1("post", {"catalog_mode": "select", "catalog_id": grib.pk})
        self.assertContains(refused, "Please choose a catalog.")

    def test_a_slug_out_of_sight_is_not_checked_by_the_browser(self):
        soup = BeautifulSoup(self._step1().content, "html.parser")

        slug = soup.select_one("#new_catalog_slug")
        self.assertEqual(slug["data-w-rules-target"], "enable")
        self.assertEqual(slug["data-w-rules"], soup.select_one("#section-create")["data-w-rules"])
