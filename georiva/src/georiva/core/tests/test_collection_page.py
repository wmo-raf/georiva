"""A collection's page names what fills it, and every feed links back to it.

The collection items page is where its items, variables and history live. It
says which feeds fill it, each linked to its page. In turn, every feed
dashboard links the collections it fills to their items page.
"""

from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

from bs4 import BeautifulSoup
from django.contrib.auth import get_user_model
from django.test import TestCase
from django.urls import reverse
from wagtail.models import Site

from georiva.core.models import Catalog
from georiva.core.testing import make_style, sign_in_member
from georiva.core.views.admin import collection_feeders
from georiva.core.views.variable_settings import variable_settings
from georiva.core.web_apps import AppLink, WebAppMount
from georiva.harvest.models import HarvestFeed
from georiva.ingestion.models import PushFeed
from georiva.organisations.testing import dial_org, make_org_tree, make_organisation
from georiva.pages.home.models import GeoRivaSettings, PortalAppEntry
from georiva.sources.models import DataFeed, DataFeedCollectionLink, DerivedProduct, DerivedProductOutput

User = get_user_model()


class FeedersTests(TestCase):
    def setUp(self):
        tree = make_org_tree(make_organisation())
        self.catalog, self.collection = tree["catalog"], tree["collection"]

    def kinds(self):
        return [(str(f["kind"]), f["name"]) for f in collection_feeders(self.collection)]

    def test_a_pull_feed_linked_to_the_collection(self):
        feed = DataFeed.objects.create(name="CHIRPS", catalog=self.catalog)
        DataFeedCollectionLink.objects.create(data_feed=feed, collection=self.collection, definition_key="daily")

        self.assertEqual(self.kinds(), [("Pull feed", "CHIRPS")])
        self.assertEqual(
            collection_feeders(self.collection)[0]["url"], reverse("data_feed_detail", kwargs={"pk": feed.pk})
        )

    def test_a_harvest_feed_is_named_as_one(self):
        feed = HarvestFeed.objects.create(
            name="Upstream",
            catalog=self.catalog,
            upstream_url="https://stac.upstream.example/catalog.json",
            upstream_collection_id="rain",
        )
        DataFeedCollectionLink.objects.create(data_feed=feed, collection=self.collection, definition_key="harvest")

        self.assertEqual(self.kinds(), [("Harvest feed", "Upstream")])

    def test_the_catalogs_push_feed_when_it_reads_files_for_this_collection(self):
        PushFeed.objects.create(catalog=self.catalog, name="WRF push", valid_time_format="YYYYMMDD")

        self.assertEqual(self.kinds(), [("Push feed", "WRF push")])

    def test_a_push_feed_reading_for_none_of_its_variables_does_not_fill_it(self):
        PushFeed.objects.create(catalog=self.catalog, name="WRF push", valid_time_format="YYYYMMDD")
        self.collection.variables.update(is_active=False)

        self.assertEqual(self.kinds(), [])

    def test_a_derived_product_writing_into_it(self):
        source = Catalog.objects.create(
            organisation=self.catalog.organisation, name="Src", slug="src", file_format="geotiff"
        )
        feed = DataFeed.objects.create(name="CHIRPS", catalog=source)
        product = DerivedProduct.objects.create(data_feed=feed, definition_key="anomaly", recipe_type="climatology")
        DerivedProductOutput.objects.create(product=product, role="out", output_key="anom", collection=self.collection)

        feeders = collection_feeders(self.collection)

        self.assertEqual([str(f["kind"]) for f in feeders], ["Derived product"])
        self.assertEqual(feeders[0]["url"], reverse("derived_product_runs", kwargs={"product_pk": product.pk}))

    def test_nothing_fills_a_bare_collection(self):
        self.assertEqual(self.kinds(), [])


class CollectionPageTests(TestCase):
    def setUp(self):
        dial_org(self.client)
        self.client.force_login(User.objects.create_superuser("colpage", "c@x.com", "pw"))
        tree = make_org_tree(make_organisation())
        self.catalog, self.collection = tree["catalog"], tree["collection"]
        self.url = reverse("collection_items_list", args=[self.collection.pk])

    def test_it_links_the_feed_that_fills_it(self):
        feed = DataFeed.objects.create(name="CHIRPS", catalog=self.catalog)
        DataFeedCollectionLink.objects.create(data_feed=feed, collection=self.collection, definition_key="daily")

        response = self.client.get(self.url)

        self.assertContains(response, reverse("data_feed_detail", kwargs={"pk": feed.pk}))

    def test_it_says_when_nothing_fills_it(self):
        response = self.client.get(self.url)

        self.assertContains(response, "No feed fills this collection.")

    def test_the_dead_automation_card_is_gone(self):
        response = self.client.get(self.url)

        self.assertNotContains(response, "trigger_ingestion")


class FeedsLinkToTheirCollectionsTests(TestCase):
    def setUp(self):
        dial_org(self.client)
        self.client.force_login(User.objects.create_superuser("feedlinks", "f@x.com", "pw"))
        tree = make_org_tree(make_organisation())
        self.catalog, self.collection = tree["catalog"], tree["collection"]
        self.items_url = reverse("collection_items_list", args=[self.collection.pk])

    def test_a_harvest_feed_links_the_collection_it_harvests_into(self):
        feed = HarvestFeed.objects.create(
            name="Upstream",
            catalog=self.catalog,
            upstream_url="https://stac.upstream.example/catalog.json",
            upstream_collection_id="rain",
        )
        DataFeedCollectionLink.objects.create(data_feed=feed, collection=self.collection, definition_key="harvest")

        # Its one Collection is its Collection step (ADR 0061 §2).
        response = self.client.get(
            reverse(
                "feed_settings_collection",
                kwargs={"kind": "pull", "feed_pk": feed.pk, "collection_pk": self.collection.pk},
            ),
            follow=True,
        )

        self.assertContains(response, self.items_url)

    def test_a_push_feed_links_the_collections_it_processes(self):
        self.catalog.file_format = Catalog.FileFormat.GRIB
        self.catalog.save(update_fields=["file_format"])
        feed = PushFeed.objects.create(catalog=self.catalog, name="WRF push", valid_time_format="YYYYMMDD")

        response = self.client.get(reverse("push_feed_upload", args=[feed.pk]))

        self.assertContains(response, self.items_url)


class DetailsAndVariablesTablesTests(TestCase):
    def setUp(self):
        dial_org(self.client)
        self.client.force_login(User.objects.create_superuser("tables", "t@x.com", "pw"))
        tree = make_org_tree(make_organisation())
        self.collection, self.variable = tree["collection"], tree["variable"]
        self.url = reverse("collection_items_list", args=[self.collection.pk])

    def test_details_say_who_may_see_the_collection(self):
        self.collection.visibility = "private"
        self.collection.save(update_fields=["visibility"])

        response = self.client.get(self.url)

        self.assertContains(response, '<th scope="row">Visibility</th>', html=False)
        self.assertContains(response, "Private")

    def test_an_inactive_variable_is_listed_and_marked(self):
        self.variable.is_active = False
        self.variable.save(update_fields=["is_active"])

        response = self.client.get(self.url)

        self.assertContains(response, "ci-variable--inactive")
        self.assertEqual([v.pk for v in response.context["all_variables"]], [self.variable.pk])
        self.assertEqual(response.context["variable_list"], [])

    def variable_row(self):
        """The Variables table's one row, parsed."""
        soup = BeautifulSoup(self.client.get(self.url).content, "html.parser")
        return soup.find("table", class_="ci-variables-table").find("tbody").find("tr")

    def test_a_variables_swatch_is_its_way_to_styling_and_back(self):
        make_style(self.variable)

        row = self.variable_row()

        swatch = row.find("a", class_="gr-swatch")
        self.assertEqual(swatch["style"], "background: linear-gradient(to right, #000000 0%, #ff0000 100%)")
        self.assertEqual(swatch["data-w-tooltip-content-value"], "Official · 0 to 50 C · Edit styling")
        href = urlsplit(swatch["href"])
        self.assertEqual(href.path, reverse("variable_styling", args=[self.collection.pk, self.variable.pk]))
        self.assertEqual(parse_qs(href.query)["next"], [self.url])
        # The swatch is the only way to Styling: no button beside it.
        self.assertNotIn("Styling", row.find("div", class_="ci-row-actions").get_text())

    def test_a_variable_with_no_style_shows_an_empty_box_that_sets_one(self):
        swatch = self.variable_row().find("a", class_="gr-swatch")

        self.assertIn("gr-swatch--none", swatch["class"])
        self.assertEqual(swatch["data-w-tooltip-content-value"], "No style yet: drawn in grey. Set a style")

    def test_a_variables_settings_is_an_icon_alone(self):
        settings = self.variable_row().find("div", class_="ci-row-actions").find("a")

        self.assertEqual(urlsplit(settings["href"]).path, variable_settings.settings_url(self.variable))
        # The icon alone shows; its words are for screen readers.
        self.assertEqual(settings.find(class_="w-sr-only").get_text(strip=True), f"{self.variable.name} settings")
        self.assertEqual(settings.get_text(strip=True), f"{self.variable.name} settings")

    def test_a_member_who_may_not_change_variables_gets_no_settings_icon(self):
        sign_in_member(self.client, username="looker")

        row = self.variable_row()

        self.assertIsNone(row.find("div", class_="ci-row-actions").find("a"))
        self.assertIsNotNone(row.find("a", class_="gr-swatch"))


class AppLinksTests(TestCase):
    """The Variables table says which Apps show each Variable, and opens them (#959, ADR 0063)."""

    def setUp(self):
        dial_org(self.client)
        self.client.force_login(User.objects.create_superuser("applinks", "a@x.com", "pw"))
        tree = make_org_tree(make_organisation())
        self.collection, self.variable = tree["collection"], tree["variable"]
        self.url = reverse("collection_items_list", args=[self.collection.pk])

    def serving(self, *answers):
        """One served app per entry of ``answers``: a Variable's AppLinks, or [] for none."""
        mounts = [
            WebAppMount(
                plugin=f"app{n}_plugin",
                slug=f"app{n}",
                index=f"app{n}/index.html",
                name=f"App {n}",
                path=f"/app/app{n}/",
                links_for=lambda request, variables, answer=answer: {v.pk: answer(v) for v in variables if answer(v)},
            )
            for n, answer in enumerate(answers)
        ]
        return patch("georiva.pages.home.portal_apps.served_web_apps", return_value=mounts)

    def table(self):
        soup = BeautifulSoup(self.client.get(self.url).content, "html.parser")
        return soup.find("table", class_="ci-variables-table")

    def test_each_app_showing_a_variable_is_a_link_in_its_row(self):
        with self.serving(lambda v: [AppLink("Rain", {"quantity": v.slug})]):
            table = self.table()

        self.assertIn("Shown in", [th.get_text(strip=True) for th in table.find("thead").find_all("th")])
        (link,) = table.find("tbody").find_all("a", class_="ci-app-link")
        self.assertEqual(link["href"], f"/app/app0/?quantity={self.variable.slug}")
        self.assertEqual(link["target"], "_blank")
        self.assertEqual(link.get_text(" ", strip=True), "App 0 · Rain")
        # A button, and no hidden tag for an app the site lists.
        self.assertIn("button", link["class"])
        self.assertIsNone(link.find_parent(class_="ci-app-link-row").find(class_="w-status"))

    def test_an_app_the_site_hides_is_shown_and_marked(self):
        site = Site.objects.get(hostname=self.client.defaults["HTTP_HOST"].split(":")[0])
        PortalAppEntry.objects.create(settings=GeoRivaSettings.for_site(site), plugin="app0_plugin", hidden=True)

        with self.serving(lambda v: [AppLink("Rain")]):
            (link,) = self.table().find_all("a", class_="ci-app-link")

        # The button says where it goes; a tag under it says the site hides the app.
        self.assertEqual(link.get_text(" ", strip=True), "App 0 · Rain")
        tag = link.find_parent(class_="ci-app-link-row").find(class_="w-status")
        self.assertEqual(tag.get_text(strip=True), "Hidden on the site")
        self.assertIn("visitors are not offered", tag["data-w-tooltip-content-value"])

    def test_no_app_showing_any_variable_is_no_column(self):
        with self.serving(lambda v: []):
            table = self.table()

        self.assertNotIn("Shown in", table.find("thead").get_text())
