"""A unit said in words: what the Preview's unit picker and each Runs tab row call it (ADR 0066 §23, §25)."""

from django.test import SimpleTestCase, TestCase
from django.urls import reverse

from georiva.processing import products
from georiva.processing.models import DerivedProduct

from .test_arrival_products import ArrivalTestCase
from .test_products_admin import AdminTestCase
from .workflow_data import ARRIVING, BASELINE_RANGE


def _product(**kwargs):
    return DerivedProduct(pk=1, name="Normal", slug="normal", **kwargs)


class UnitTitleTests(SimpleTestCase):
    def test_a_fixed_unit_is_its_range_in_months(self):
        product = _product(arguments={"range": BASELINE_RANGE})
        self.assertEqual(products.unit_title(product, {"product": 1}), "Jan 1991–Dec 2020")

    def test_a_slot_unit_is_its_slot(self):
        product = _product(arguments={"range": BASELINE_RANGE}, variants={"slot": products.VARIANT_ITEMS})
        unit = {"product": 1, "slot": {"resolution": "dekad", "index": 1}}
        self.assertEqual(products.unit_title(product, unit), "Dekad 1 (Jan 1)")

    def test_a_per_run_unit_is_its_run_and_day(self):
        product = _product(run_mode=DerivedProduct.RunMode.PER_RUN)
        unit = {
            "product": 1,
            "run": "2026-12-17T00:00:00Z",
            "window": ["2026-12-18T00:00:00Z", "2026-12-19T00:00:00Z"],
        }
        self.assertEqual(products.unit_title(product, unit), "Run 2026-12-17 00Z · day 2")

    def test_a_variant_making_collections_says_its_value(self):
        product = _product(
            arguments={"range": BASELINE_RANGE, "relative": [False, True]},
            variants={"relative": products.VARIANT_COLLECTIONS},
        )
        self.assertEqual(products.unit_title(product, {"product": 1, "relative": True}), "Jan 1991–Dec 2020 · relative")
        self.assertEqual(
            products.unit_title(product, {"product": 1, "relative": False}), "Jan 1991–Dec 2020 · not relative"
        )


class ArrivalUnitTitleTests(ArrivalTestCase):
    def test_an_arriving_period_is_its_year_and_dekad(self):
        unit = {"product": self.anomaly.pk, "relative": True, "period": ARRIVING.isoformat()}
        self.assertEqual(products.unit_title(self.anomaly, unit), "2022 dekad 17 · relative")


class AdminUnitTitleTests(AdminTestCase):
    def test_the_runs_tab_names_each_unit_in_words(self):
        product = self.live()
        soup = self.soup(reverse("products_runs", args=[product.pk]))
        text = soup.select_one("table.gr-object-activity").get_text(" ", strip=True)
        self.assertIn(products.unit_title(product, products.units(product)[0]), text)
        self.assertNotIn("Unit ", text)

    def test_the_preview_picker_names_each_unit_in_words(self):
        product = self.product()
        product.arguments = {**product.arguments, "relative": [False, True]}
        product.variants = {"relative": products.VARIANT_COLLECTIONS}
        product.save()
        soup = self.soup(reverse("products_preview", args=[product.pk]))
        options = soup.select('select[name="unit"] option')
        units = products.units(product)
        self.assertEqual([o.get_text(strip=True) for o in options], [products.unit_title(product, u) for u in units])
        self.assertEqual([o["value"] for o in options], [products.unit_label(u) for u in units])
        self.assertIn("relative", options[1].get_text())


class RangeTitleTests(SimpleTestCase):
    def test_a_range_of_days_is_said_by_days(self):
        product = _product(arguments={"range": ["2026-01-01T00:00:00Z", "2026-01-04T00:00:00Z"]})
        self.assertEqual(products.unit_title(product, {"product": 1}), "2026-01-01–2026-01-03")


class InputLabelTests(TestCase):
    """An input's choice, the wizard's Inputs and its Publish summary, names a unit only where there is one."""

    def setUp(self):
        from georiva.core.models import Unit
        from georiva.organisations.testing import make_org_tree, make_organisation

        self.organisation = make_organisation()
        self.variable = make_org_tree(self.organisation)["variable"]
        self.dimensionless, _ = Unit.objects.get_or_create(symbol="dimensionless", defaults={"name": "dimensionless"})

    def label(self):
        from georiva.processing.views.forms import variable_choices

        return variable_choices([self.variable], self.organisation)[0][1]

    def test_a_variable_with_a_unit_names_it(self):
        self.assertTrue(self.label().endswith(f"{self.variable.name} (C)"))

    def test_a_variable_with_no_unit_names_none(self):
        self.variable.unit = self.dimensionless
        self.assertTrue(self.label().endswith(self.variable.name))
