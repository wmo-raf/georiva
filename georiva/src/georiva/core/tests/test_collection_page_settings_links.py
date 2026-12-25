"""Each panel of the Collection page leads to the Settings tab that changes what it shows (ADR 0059).

Looking comes first; where a fact has a tab, the fact is where the tab is
reached from — for someone the tab would let in, and only when the Collection
has that tab. The Variables table also says what no tab changes: how each
Variable is made, what it reads and the unit its data is stored in.
"""

import re
from html import unescape

from django.contrib.auth import get_user_model
from django.test import TestCase
from django.urls import reverse

from georiva.core.models import Collection, Unit, Variable
from georiva.core.testing import sign_in_member
from georiva.harvest.models import HarvestFeed
from georiva.organisations.testing import dial_org, make_org_tree, make_organisation

from .test_collection_page_fixed_fields import details_rows

User = get_user_model()


def details_links(response) -> dict[str, list[str]]:
    """Each row of the details table with the addresses it links to."""
    html = response.content.decode()
    table = html[html.index('class="listing ci-table ci-details-table"') :]
    table = table[: table.index("</table>")]
    rows = re.findall(r'<th scope="row">(.*?)</th>\s*<td[^>]*>(.*?)</td>', table, flags=re.DOTALL)
    return {label.strip(): [unescape(href) for href in re.findall(r'href="([^"]+)"', cell)] for label, cell in rows}


def variable_rows(response) -> list[str]:
    """The Variables table as its reader sees it: each row's text."""
    html = response.content.decode()
    table = html[html.index('class="listing ci-table ci-variables-table"') :]
    body = table[table.index("<tbody>") : table.index("</table>")]
    return [" ".join(unescape(re.sub(r"<[^>]+>", " ", row)).split()) for row in body.split("</tr>") if "<td" in row]


class _Page(TestCase):
    def setUp(self):
        dial_org(self.client)
        self.client.force_login(User.objects.create_superuser("manager", "m@x.com", "pw"))
        tree = make_org_tree(make_organisation())
        self.collection, self.variable = tree["collection"], tree["variable"]
        self.url = reverse("collection_items_list", args=[self.collection.pk])

    def tab(self, slug):
        return reverse("collection_settings", args=[self.collection.pk, slug])

    def update(self, **fields):
        Collection.objects.filter(pk=self.collection.pk).update(**fields)


class PanelsLeadToTheirTabTests(_Page):
    def test_how_it_is_described_leads_to_describe(self):
        response = self.client.get(self.url)

        self.assertContains(response, f'<a href="{self.tab("describe")}">Change name and description</a>', html=True)

    def test_who_it_is_served_to_leads_to_publishing(self):
        links = details_links(self.client.get(self.url))

        self.assertEqual(links["Visibility"], [self.tab("publishing")])

    def test_its_area_statistics_are_said_and_lead_to_their_tab(self):
        self.update(boundary_stats_timing="on_arrival", boundary_stats_levels=[1, 2])

        response = self.client.get(self.url)

        self.assertEqual(details_rows(response)["Area statistics"], "As data arrives, at boundary levels 1, 2 Change")
        self.assertEqual(details_links(response)["Area statistics"], [self.tab("area-statistics")])

    def test_a_collection_whose_area_statistics_are_off_says_so(self):
        self.update(boundary_stats_timing="off", boundary_stats_levels=[1, 2])

        self.assertEqual(details_rows(self.client.get(self.url))["Area statistics"], "Off Change")

    def test_a_forecasts_retention_is_said_and_leads_to_its_tab(self):
        self.update(is_forecast=True, forecast_horizon_hours=240, retain_past_forecasts=False)

        response = self.client.get(self.url)

        rows, links = details_rows(response), details_links(response)
        self.assertEqual(rows["Horizon"], "240h Change")
        self.assertEqual(rows["Past forecasts"], "Deleted once their time has passed Change")
        self.assertEqual(links["Horizon"], [self.tab("forecast-retention")])
        self.assertEqual(links["Past forecasts"], [self.tab("forecast-retention")])

    def test_a_forecast_that_keeps_its_past_says_so(self):
        self.update(is_forecast=True, retain_past_forecasts=True)

        self.assertEqual(details_rows(self.client.get(self.url))["Past forecasts"], "Kept Change")

    def test_a_forecast_that_keeps_the_past_of_its_latest_run_only_says_so(self):
        self.update(is_forecast=True, retain_past_forecasts=True, retain_latest_run_only=True)

        rows = details_rows(self.client.get(self.url))
        self.assertEqual(rows["Past forecasts"], "Kept for the latest run only Change")

    def test_a_harvested_forecast_says_its_harvest_does_it(self):
        self.harvest_it()
        for past, latest_only, said in (
            (True, False, "Kept within the harvest feed's window"),
            (True, True, "Kept for the latest complete run only: the feed's next harvest deletes older runs"),
            (False, False, "Deleted by the feed's next harvest once their time has passed"),
            (
                False,
                True,
                "Deleted by the feed's next harvest once their time has passed, and with them the runs older than "
                "the latest complete one",
            ),
        ):
            with self.subTest(said):
                self.update(is_forecast=True, retain_past_forecasts=past, retain_latest_run_only=latest_only)

                self.assertEqual(details_rows(self.client.get(self.url))["Past forecasts"], f"{said} Change")

    def test_a_harvested_forecasts_tab_says_when_and_within_what(self):
        self.update(is_forecast=True)
        self.assertNotContains(self.client.get(self.tab("forecast-retention")), "harvest")
        self.harvest_it()

        page = self.client.get(self.tab("forecast-retention"))

        self.assertContains(page, "removes them at its next run")
        self.assertContains(page, "they never keep more than the feed’s own time window does")

    def harvest_it(self):
        HarvestFeed.objects.create(
            name="Upstream",
            catalog=self.collection.catalog,
            upstream_url="https://stac.upstream.example/",
            upstream_collection_id=self.collection.slug,
        ).ensure_collection()

    def test_a_collection_that_is_not_a_forecast_has_no_retention_to_lead_to(self):
        response = self.client.get(self.url)

        self.assertNotIn("Past forecasts", details_rows(response))
        self.assertNotContains(response, self.tab("forecast-retention"))

    def test_a_member_who_may_not_change_collections_reads_the_facts_without_the_links(self):
        self.update(
            is_forecast=True,
            retain_past_forecasts=True,
            boundary_stats_timing="on_arrival",
            boundary_stats_levels=[1, 2],
        )
        sign_in_member(self.client, "view_collection", "view_catalog")

        response = self.client.get(self.url)

        self.assertEqual(details_rows(response)["Past forecasts"], "Kept")
        self.assertEqual(details_rows(response)["Area statistics"], "As data arrives, at boundary levels 1, 2")
        self.assertNotContains(response, f"/collection/{self.collection.pk}/settings/")

    def test_a_member_who_may_change_collections_is_offered_them(self):
        sign_in_member(self.client, "change_collection")

        self.assertEqual(details_links(self.client.get(self.url))["Visibility"], [self.tab("publishing")])


class VariablesTableTests(_Page):
    def row(self, name):
        return next(row for row in variable_rows(self.client.get(self.url)) if name in row)

    def test_a_variable_says_how_it_is_made_what_it_reads_and_its_source_unit(self):
        kelvin = Unit.objects.get_or_create(symbol="K", defaults={"name": "test K"})[0]
        celsius = Unit.objects.get_or_create(symbol="degC", defaults={"name": "test degC"})[0]
        Variable.objects.create(
            collection=self.collection,
            name="2m temperature",
            slug="2t",
            sources=[("primary", {"source_name": "t2m"})],
            source_unit=kelvin,
            unit=celsius,
            value_min=250,
            value_max=320,
        )

        row = self.row("2m temperature")

        self.assertIn("Passthrough (direct read)", row)
        self.assertIn("t2m", row)
        self.assertIn("K → degC", row)

    def test_a_derived_variable_names_both_its_sources(self):
        speed = Unit.objects.get_or_create(symbol="m/s", defaults={"name": "test m/s"})[0]
        Variable.objects.create(
            collection=self.collection,
            name="Wind speed",
            slug="wind-speed",
            transform_type=Variable.TransformType.VECTOR_MAGNITUDE,
            sources=[("u_component", {"source_name": "u10"}), ("v_component", {"source_name": "v10"})],
            source_unit=speed,
            unit=speed,
            value_min=0,
            value_max=40,
        )

        row = self.row("Wind speed")

        self.assertIn("Vector Magnitude", row)
        self.assertIn("u10, v10", row)

    def test_a_variable_with_no_sources_still_says_how_it_is_made_and_its_source_unit(self):
        row = self.row(self.variable.name)

        self.assertIn("Passthrough (direct read)", row)
        self.assertIn("C → C", row)
