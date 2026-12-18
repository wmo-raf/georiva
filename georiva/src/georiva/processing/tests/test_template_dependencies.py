"""A template needing another product: the anomaly needs a normal (ADR 0066 §22; #1025).

Accepting it offers the organisation's existing normal, or walks through making one
first, in the same wizard, and wires it in. Nothing is made the user did not see.
"""

from unittest import mock

from bs4 import BeautifulSoup
from django.contrib.auth import get_user_model
from django.test import override_settings
from django.urls import reverse

from georiva.organisations.testing import dial_org
from georiva.processing import products
from georiva.processing.models import DerivedProduct
from georiva.processing.workflows import run
from georiva.processing.workflows.templates import TemplateCatalogue

from .plugin_with_climate_templates.product_templates import ANOMALY, NORMAL
from .workflow_data import PublishedDekadalRainfall, arrive

PLUGIN = "georiva.processing.tests.plugin_with_climate_templates"
User = get_user_model()


class DependencyTestCase(PublishedDekadalRainfall):
    def setUp(self):
        super().setUp()
        with override_settings(GEORIVA_PLUGIN_NAMES=[PLUGIN]):
            self.catalogue = TemplateCatalogue()
            self.catalogue.all()
        for where in ("georiva.processing.views.wizard", "georiva.processing.workflows.templates"):
            patched = mock.patch(f"{where}.template_catalogue", self.catalogue)
            patched.start()
            self.addCleanup(patched.stop)

    def make_normal(self, slug="dekadal-normal"):
        return products.from_template(
            self.catalogue.get(NORMAL),
            organisation=self.organisation,
            name="Dekadal normal",
            slug=slug,
            inputs={"load": self.precip},
        )


class AcceptingTests(DependencyTestCase):
    def test_a_template_says_which_templates_it_needs(self):
        self.assertEqual(self.catalogue.get(ANOMALY).requires, [NORMAL])
        self.assertEqual(self.catalogue.get(NORMAL).requires, [])

    def test_an_input_made_by_a_product_reads_what_it_makes_before_it_first_runs(self):
        normal = self.make_normal()
        anomaly = products.from_template(
            self.catalogue.get(ANOMALY),
            organisation=self.organisation,
            name="Dekadal anomaly",
            slug="dekadal-anomaly",
            inputs={"value": self.precip, "normal": normal},
        )
        known = products.create._parameters_known(anomaly.graph, anomaly.arguments)
        load = run.load_nodes(anomaly.graph, known)["normal"]
        self.assertEqual((load["id"], load["bands"], load["units"]), ("chirps/dekadal-normal", ["precip"], "mm"))
        products.validate(anomaly)
        (made, _) = products.inputs(anomaly)
        self.assertEqual((made.collection, made.maker), (None, normal))


class WizardTestCase(DependencyTestCase):
    def setUp(self):
        super().setUp()
        dial_org(self.client, "kenya")
        self.client.force_login(User.objects.create_superuser("admin", "admin@test.com", "pw"))

    def url(self, step):
        return reverse("products_wizard", args=[step])

    def choose_value(self, normal_choice):
        self.client.post(reverse("products_new"), {"template": ANOMALY})
        return self.client.post(self.url("inputs"), {"value": self.precip.pk, "normal": normal_choice})

    def finish_anomaly(self):
        self.assertRedirects(self.client.post(self.url("steps")), self.url("schedule"))
        self.assertRedirects(self.client.post(self.url("schedule"), {"lookback": "1"}), self.url("outputs"))
        self.client.post(
            self.url("outputs"), {"name": "Dekadal anomaly", "slug": "dekadal-anomaly", "catalog": self.chirps.pk}
        )
        return self.client.post(self.url("publish"), {"action": "draft"})

    def soup(self, url):
        response = self.client.get(url)
        self.assertEqual(response.status_code, 200)
        return BeautifulSoup(response.content, "html.parser")


class ExistingNormalTests(WizardTestCase):
    def test_the_existing_normal_is_offered_and_wired_in(self):
        normal = self.make_normal()
        self.client.post(reverse("products_new"), {"template": ANOMALY})
        options = {o["value"]: o.text for o in self.soup(self.url("inputs")).select('select[name="normal"] option')}
        self.assertIn(f"product:{normal.pk}", options)
        self.assertIn("new", options)

        self.assertRedirects(self.choose_value(f"product:{normal.pk}"), self.url("steps"))
        self.finish_anomaly()

        anomaly = DerivedProduct.objects.get(slug="dekadal-anomaly")
        self.assertEqual(products.inputs(anomaly)[0].maker, normal)
        self.assertEqual(DerivedProduct.objects.count(), 2)


class NewNormalTests(WizardTestCase):
    def test_making_the_missing_normal_first_returns_to_the_anomaly(self):
        response = self.choose_value("new")
        self.assertRedirects(response, self.url("inputs"))
        self.assertFalse(DerivedProduct.objects.exists())

        # The normal's own wizard, its input filled with the rainfall the anomaly reads; it says what it is for.
        soup = self.soup(self.url("inputs"))
        self.assertIn("Dekadal anomaly", soup.select_one(".gr-product-wizard-for").text)
        self.assertEqual(soup.select_one('select[name="load"] option[selected]')["value"], str(self.precip.pk))

        self.client.post(self.url("inputs"), {"load": self.precip.pk})
        self.client.post(self.url("steps"))
        self.client.post(self.url("schedule"), {"start": "1991-01-01", "end": "2021-01-01"})
        self.client.post(
            self.url("outputs"), {"name": "Dekadal normal", "slug": "dekadal-normal", "catalog": self.chirps.pk}
        )
        self.assertRedirects(self.client.post(self.url("publish"), {"action": "draft"}), self.url("steps"))
        normal = DerivedProduct.objects.get()
        self.assertEqual(normal.template, NORMAL)

        # Back in the anomaly, with the new normal as its input.
        self.finish_anomaly()
        anomaly = DerivedProduct.objects.get(slug="dekadal-anomaly")
        self.assertEqual(products.inputs(anomaly)[0].maker, normal)

    def test_nothing_is_made_until_each_wizard_is_finished(self):
        self.choose_value("new")
        self.client.post(self.url("inputs"), {"load": self.precip.pk})
        self.assertFalse(DerivedProduct.objects.exists())


class AnomalyPageTests(WizardTestCase):
    def setUp(self):
        super().setUp()
        self.normal = self.make_normal()
        products.publish(self.normal)
        products.run_units(self.normal, dispatch=False)
        self.anomaly = products.from_template(
            self.catalogue.get(ANOMALY),
            organisation=self.organisation,
            name="Dekadal anomaly",
            slug="dekadal-anomaly",
            inputs={"value": self.precip, "normal": self.normal},
        )
        products.publish(self.anomaly)
        item = arrive(self.materializer, self.rainfall, self.precip)
        products.on_published(self.rainfall, [item], dispatch=False)

    def test_inputs_and_outputs_name_the_normal_and_both_collections(self):
        soup = self.soup(reverse("products_neighbours", args=[self.anomaly.pk]))
        made = soup.select(".gr-product-outputs .gr-object-card__name a")
        self.assertEqual(
            [a.text.strip() for a in made], ["CHIRPS › Dekadal anomaly", "CHIRPS › Dekadal anomaly (relative)"]
        )
        maker = soup.select_one(f'.gr-product-inputs a[href="{reverse("products_page", args=[self.normal.pk])}"]')
        self.assertIsNotNone(maker)

    def test_when_it_runs_asks_how_many_periods_each_output_reads(self):
        url = reverse("products_settings_step", args=[self.anomaly.pk, "schedule"])
        soup = self.soup(url)
        self.assertIn("each period of CHIRPS Dekadal", soup.select_one(".gr-settings-tab").text)
        self.assertEqual(soup.select_one('.gr-settings-tab input[name="lookback"]')["value"], "1")

        self.client.post(url, {"lookback": "3"})
        self.anomaly.refresh_from_db()
        self.assertEqual(products.edited(self.anomaly).arguments["lookback"], 3)

    def test_its_normal_is_changed_to_another_normal_not_to_a_dataset(self):
        soup = self.soup(reverse("products_settings_step", args=[self.anomaly.pk, "inputs"]))
        chosen = soup.select_one('select[name="normal"] option[selected]')
        self.assertEqual(chosen["value"], f"product:{self.normal.pk}")
        self.assertNotIn("new", [o["value"] for o in soup.select('select[name="normal"] option')])
