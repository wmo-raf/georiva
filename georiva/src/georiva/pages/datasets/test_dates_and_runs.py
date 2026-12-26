"""Moving between dates and runs keeps the visitor's place (#1084)."""

import re

from django.test import override_settings

from georiva.core.models import Asset, Item
from georiva.pages.datasets.tests import ForecastRunsFixture


@override_settings(GEORIVA_BASE_DOMAIN="georiva.test", ALLOWED_HOSTS=["*"])
class ItemNeighbourTests(ForecastRunsFixture):
    """Previous and Next on an item page step through what the visitor is looking at."""

    def _neighbours(self, pk):
        """The items Previous and Next link to, None where the button is off."""
        response = self.client.get(f"{self.index.url}{self.catalog.slug}/{self.collection.slug}/items/{pk}/")
        self.assertEqual(response.status_code, 200)
        body = response.content.decode()
        at = body.index('class="gr-item-nav"')
        nav = body[at : body.index("</div>", at)]
        linked = {}
        for link in re.finditer(r'<a href="[^"]*/items/(\d+)/[^"]*"[^>]*>(.*?)</a>', nav, re.S):
            linked["prev" if "Previous" in link.group(2) else "next"] = int(link.group(1))
        return linked.get("prev"), linked.get("next")

    def test_a_forecast_steps_through_its_own_run(self):
        first, middle, last = self.items[self.R2]

        self.assertEqual(self._neighbours(first), (None, middle))
        self.assertEqual(self._neighbours(middle), (first, last))
        self.assertEqual(self._neighbours(last), (middle, None))

    def test_a_step_with_nothing_to_show_is_passed_over(self):
        first, middle, last = self.items[self.R2]
        Asset.objects.filter(item=middle).delete()

        self.assertEqual(self._neighbours(first), (None, last))
        self.assertEqual(self._neighbours(last), (first, None))

    def test_items_without_a_run_step_among_themselves(self):
        first, middle, last = self.items[self.R1]
        Item.objects.filter(pk__in=[first, middle, last]).update(reference_time=None)

        self.assertEqual(self._neighbours(middle), (first, last))
        self.assertEqual(self._neighbours(last), (middle, None))


@override_settings(GEORIVA_BASE_DOMAIN="georiva.test", ALLOWED_HOSTS=["*"])
class CarriedDateTests(ForecastRunsFixture):
    """Choosing another variable keeps the date filter, which the form carries.

    Choosing another run clears it: that is the page script's, tested in
    `pages/tests/js/collection_page.test.mjs`.
    """

    def _carried(self, **params):
        """The dates the filter form submits."""
        body = self._get(**params).content.decode()
        at = body.index('id="grItemsFilterForm"')
        form = body[at : body.index("</form>", at)]
        return [
            re.search(r'value="([^"]*)"', field).group(1)
            for field in re.findall(r"<input[^>]*>", form)
            if 'name="date"' in field
        ]

    def test_the_date_filtered_by_is_carried_by_the_form(self):
        self.assertEqual(self._carried(variable="t2m", date="2026-03"), ["2026-03"])

    def test_no_date_carries_none(self):
        self.assertEqual(self._carried(variable="t2m"), [])
