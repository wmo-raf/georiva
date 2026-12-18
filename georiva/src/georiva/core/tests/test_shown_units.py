"""A quantity with no unit is shown with none: an SPI's range is "-3 – 3", not "-3 – 3 dimensionless"
(``core.unit_utils.shown_unit``, the ``shown_unit`` filter)."""

from django.contrib.auth import get_user_model
from django.test import TestCase
from django.urls import reverse

from georiva.core.models import Unit
from georiva.organisations.testing import dial_org, make_org_tree, make_organisation


class UnitlessVariablePagesTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        cls.user = get_user_model().objects.create_superuser("admin_units", "units@test.com", "pw")
        tree = make_org_tree(make_organisation())
        cls.collection, variable = tree["collection"], tree["variable"]
        dimensionless, _ = Unit.objects.get_or_create(symbol="dimensionless", defaults={"name": "dimensionless"})
        variable.unit = dimensionless
        variable.correct_source_unit(dimensionless)
        variable.save()
        cls.variable = variable

    def setUp(self):
        dial_org(self.client)
        self.client.force_login(self.user)

    def assertNoUnitShown(self, url, shown="dimensionless"):
        response = self.client.get(url)
        self.assertEqual(response.status_code, 200)
        self.assertNotContains(response, shown)

    def test_the_collection_page_shows_no_unit(self):
        self.assertNoUnitShown(reverse("collection_items_list", args=[self.collection.pk]))

    def test_the_collection_styling_page_shows_no_unit(self):
        self.assertNoUnitShown(reverse("collection_styling", args=[self.collection.pk]))

    def test_the_variable_styling_page_labels_no_field_with_a_unit(self):
        # Its unit pickers list every unit, "dimensionless" among them: only labels are asked about.
        self.assertNoUnitShown(
            reverse("variable_styling", args=[self.collection.pk, self.variable.pk]), shown="(dimensionless)"
        )
