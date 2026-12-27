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

    def test_the_row_beside_the_map_links_to_the_same_items(self):
        first, middle, last = self.items[self.R2]
        for pk, expected in ((first, [middle]), (middle, [first, last]), (last, [middle])):
            response = self.client.get(f"{self.index.url}{self.catalog.slug}/{self.collection.slug}/items/{pk}/")
            body = response.content.decode()
            at = body.index('class="gr-item-nav gr-item-nav--map"')
            row = body[at : body.index("</nav>", at)]
            self.assertEqual([int(found) for found in re.findall(r"/items/(\d+)/", row)], expected)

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


@override_settings(GEORIVA_BASE_DOMAIN="georiva.test", ALLOWED_HOSTS=["*"])
class RunForDateTests(ForecastRunsFixture):
    """With a date and no run chosen, a forecast page opens a run that holds the date."""

    #: The first step of R1, before R2 and R3 start.
    ONLY_R1 = "2026-03-01T00:00"

    def test_the_run_opened_holds_the_date(self):
        response = self._get(variable="t2m", date=self.ONLY_R1)

        self.assertEqual([item.pk for item in response.context["items"]], [self.items[self.R1][0]])
        self.assertEqual(response.context["run"].reference_time, self.R1)

    def test_the_latest_run_is_kept_when_it_holds_the_date(self):
        self.assertEqual(self._get(variable="t2m", date="2026-03-02").context["run"].reference_time, self.R2)

    def test_the_run_must_hold_the_variable_at_the_date(self):
        Asset.objects.filter(item=self.items[self.R2][2], variable__slug="t2m").delete()

        self.assertEqual(self._listed(variable="t2m", date="2026-03-02"), [self.items[self.R1][2]])

    def test_a_date_no_run_holds_lists_nothing_of_the_latest_run(self):
        response = self._get(variable="t2m", date="2026-03-05")

        self.assertEqual(list(response.context["items"]), [])
        self.assertEqual(response.context["run"].reference_time, self.R2)

    def test_a_run_the_visitor_chose_is_kept(self):
        response = self._get(variable="t2m", date=self.ONLY_R1, run=self.R2.isoformat())

        self.assertEqual(response.context["run"].reference_time, self.R2)

    def test_the_run_opened_for_a_date_is_not_called_the_latest_nor_pinned(self):
        """The select submits no run for it, so the next variable opens its own."""
        run = self._get(variable="t2m", date=self.ONLY_R1).context["run"]

        self.assertFalse(run.selected.is_default)
        self.assertEqual(run.selected.value, "")
        latest = next(choice for choice in run.choices if choice.is_default)
        self.assertEqual((latest.reference_time, latest.value, latest.selected), (self.R2, "", False))

    def test_in_place_of_a_run_that_is_gone_the_page_says_it_shows_one_holding_the_date(self):
        response = self._get(variable="t2m", date=self.ONLY_R1, run="2026-02-01T00:00:00+00:00")

        self.assertEqual(response.context["run"].reference_time, self.R1)
        self.assertContains(response, "That run is no longer available, showing one that holds the date.")
