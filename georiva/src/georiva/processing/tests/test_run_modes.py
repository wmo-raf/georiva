"""Every run mode is said once, in ``products.run_modes`` (ADR 0066 §9): its rules, and its schedule form."""

from django.test import SimpleTestCase

from georiva.processing.models import DerivedProduct
from georiva.processing.products import run_modes
from georiva.processing.views.forms import SCHEDULE_FORMS


class RunModeRulesTests(SimpleTestCase):
    def test_each_choice_has_its_rules_and_its_form(self):
        names = [rules.name for rules in run_modes.every()]
        self.assertCountEqual(names, DerivedProduct.RunMode.values)
        self.assertCountEqual(SCHEDULE_FORMS, names)

    def test_no_name_is_fixed(self):
        self.assertEqual(run_modes.rules(None).name, DerivedProduct.RunMode.FIXED)

    def test_only_a_product_run_per_forecast_run_follows_runs(self):
        self.assertEqual(run_modes.making_forecasts(), [DerivedProduct.RunMode.PER_RUN])

    def test_range_dates(self):
        self.assertEqual(
            [str(d) for d in run_modes.range_dates({"range": ["2026-01-01T00:00:00Z", "2026-02-01T00:00:00Z"]})],
            ["2026-01-01", "2026-02-01"],
        )
        self.assertIsNone(run_modes.range_dates({"range": ["nope", "2026-02-01"]}))
        self.assertIsNone(run_modes.range_dates({}))
