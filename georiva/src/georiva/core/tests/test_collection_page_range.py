"""The Collection page's Range column: the numbers people are shown, with their unit (#1079)."""

from bs4 import BeautifulSoup
from django.contrib.auth import get_user_model
from django.test import TestCase
from django.urls import reverse

from georiva.core.models import Unit, Variable
from georiva.organisations.testing import dial_org, make_org_tree, make_organisation


class VariableRangeTests(TestCase):
    def setUp(self):
        self.client.force_login(get_user_model().objects.create_superuser("op", "op@example.org", "pw"))
        dial_org(self.client)

    def shown(self, source, served, low, high):
        collection = make_org_tree(make_organisation())["collection"]
        units = [
            Unit.objects.get_or_create(symbol=symbol, defaults={"name": f"test {symbol}"})[0]
            for symbol in (source, served)
        ]
        Variable.objects.create(
            collection=collection,
            name="Measured",
            slug="measured",
            sources=[("primary", {"source_name": "m"})],
            source_unit=units[0],
            unit=units[1],
            value_min=low,
            value_max=high,
        )
        page = self.client.get(reverse("collection_items_list", args=[collection.pk]))
        table = BeautifulSoup(page.content, "html.parser").select_one(".ci-variables-table")
        column = [th.get_text(strip=True) for th in table.select("thead th")].index("Range")
        row = next(row for row in table.select("tbody tr") if "Measured" in row.get_text())
        return " ".join(row.select("td")[column].get_text(" ").split())

    def test_a_converted_range_is_in_the_unit_people_are_shown(self):
        self.assertEqual(self.shown("K", "degC", 250, 320), "-23.15 – 46.85 degC")

    def test_a_small_range_is_not_rounded_away(self):
        self.assertEqual(self.shown("kg m**-2 s**-1", "kg m**-2 s**-1", 0, 0.0001), "0 – 0.0001 kg m**-2 s**-1")

    def test_a_large_range_is_written_out(self):
        self.assertEqual(self.shown("Pa", "Pa", 95000.5, 1234567), "95000.5 – 1234567 Pa")

    def test_a_quantity_with_no_unit_has_no_label(self):
        self.assertEqual(self.shown("dimensionless", "dimensionless", 0, 1), "0 – 1")
