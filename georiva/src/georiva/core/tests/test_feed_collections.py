"""A feed's Collections tab: the collections it fills, to look at (ADR 0061 §2, amended)."""

from datetime import timedelta

from bs4 import BeautifulSoup
from django.contrib.auth import get_user_model
from django.db import connection
from django.test import TestCase
from django.test.utils import CaptureQueriesContext
from django.urls import reverse
from django.utils import timezone

from georiva.core.models import Catalog, Collection, Item, Unit, Variable
from georiva.core.testing import make_style, sign_in_member
from georiva.harvest.models import HarvestFeed
from georiva.ingestion.models import PushFeed
from georiva.organisations.testing import dial_org, make_organisation
from georiva.sources.models import DataFeed, DataFeedCollectionLink

User = get_user_model()


def _text(node):
    return " ".join(node.get_text(" ", strip=True).split())


class FeedCollectionsBase(TestCase):
    def setUp(self):
        from georiva.sources.tests.support import ensure_base_datafeed_viewset

        ensure_base_datafeed_viewset()
        dial_org(self.client)
        self.client.force_login(User.objects.create_superuser("op", "op@test.com", "pw"))

    def catalog(self, slug, organisation=None):
        return Catalog.objects.create(
            organisation=organisation or make_organisation(), name=slug.title(), slug=slug, file_format="grib"
        )

    def pull(self, slug="ifs", **kwargs):
        return DataFeed.objects.create(name=f"Pull {slug}", catalog=self.catalog(slug), **kwargs)

    def push(self, slug="wrf"):
        return PushFeed.objects.create(catalog=self.catalog(slug), name=f"Push {slug}", valid_time_format="YYYYMMDD")

    def collection(self, feed, name, *, link=True, interval=None, **fields):
        collection = Collection.objects.create(catalog=feed.catalog, name=name, slug=name.lower(), **fields)
        if link and isinstance(feed, DataFeed):
            DataFeedCollectionLink.objects.create(data_feed=feed, collection=collection, interval_minutes=interval)
        return collection

    def variable(self, collection, name):
        unit, _created = Unit.objects.get_or_create(symbol="mm", defaults={"name": "millimetre"})
        return Variable.objects.create(
            collection=collection,
            name=name,
            slug=name.lower(),
            source_unit=unit,
            unit=unit,
            value_min=0,
            value_max=50,
            sources=[],
        )

    def url(self, feed):
        name = "push_feed_collections" if isinstance(feed, PushFeed) else "data_feed_collections"
        return reverse(name, kwargs={"pk": feed.pk})

    def soup(self, url):
        response = self.client.get(url)
        self.assertEqual(response.status_code, 200)
        return BeautifulSoup(response.content, "html.parser")

    def cards(self, feed):
        return {_text(card.h3): card for card in self.soup(self.url(feed)).select(".gr-object-card")}


class CollectionsTabTests(FeedCollectionsBase):
    def test_each_kind_lists_what_it_fills_each_opening_its_collection_page(self):
        harvest = HarvestFeed.objects.create(
            name="Upstream rain",
            catalog=self.catalog("upstream"),
            upstream_url="https://stac.upstream.example/catalog.json",
            upstream_collection_id="rain",
        )
        for feed in (self.pull(), harvest, self.push()):
            with self.subTest(feed=feed.name):
                collection = self.collection(feed, "Rain")
                soup = self.soup(self.url(feed))
                current = soup.select_one('.gr-settings-tabs a[aria-current="page"]')
                self.assertEqual(_text(current), "Collections")
                links = [a["href"] for a in soup.select(".gr-object-card a")]
                self.assertEqual(links, [reverse("collection_items_list", args=[collection.pk])])

    def test_a_derived_products_output_in_a_push_feeds_catalog_is_not_the_feeds(self):
        feed = self.push()
        self.collection(feed, "Surface")
        self.collection(feed, "Climatology", derived_by="product:1")

        self.assertEqual(list(self.cards(feed)), ["Surface"])
        settings = self.soup(reverse("push_feed_settings_collections", args=[feed.pk]))
        self.assertEqual([_text(name) for name in settings.select(".gr-object-card__name")], ["Surface"])

    def test_a_card_says_what_the_catalogs_tree_says(self):
        feed = self.pull()
        run = timezone.now() - timedelta(hours=6)
        forecast = self.collection(feed, "Forecast", is_forecast=True, visibility="private")
        for step in (0, 24):
            Item.objects.create(collection=forecast, time=run + timedelta(hours=step), reference_time=run)
        self.collection(feed, "Empty", is_active=False)

        cards = self.cards(feed)

        self.assertEqual([_text(b) for b in cards["Forecast"].select(".gr-badge")], ["private", "forecast"])
        data = _text(cards["Forecast"].select_one(".gfeed-collection__data"))
        self.assertEqual(data, "2 items · latest run 6 hours ago")
        self.assertIn("inactive", _text(cards["Empty"]))
        self.assertIn("no data yet", _text(cards["Empty"]))

    def test_a_variable_is_shown_with_its_colours_leading_nowhere(self):
        feed = self.pull()
        collection = self.collection(feed, "Rain")
        styled = self.variable(collection, "Total")
        make_style(styled)

        swatch = self.cards(feed)["Rain"].select_one(".gr-swatch")

        self.assertEqual(swatch.name, "span")
        self.assertIn("linear-gradient", swatch["style"])
        self.assertTrue(swatch["aria-label"].startswith("Official · 0 to 50 mm"))
        self.assertNotIn("Edit styling", swatch["aria-label"])

    def test_a_collection_says_its_own_cadence_only_where_it_is_not_the_feeds(self):
        # The header says the most frequent's, 6 hours; one with no cadence of its own runs at the feed's.
        feed = self.pull(interval_minutes=2880)
        self.collection(feed, "Same", interval=360)
        self.collection(feed, "Slower", interval=1440)
        self.collection(feed, "Inherits")

        cards = self.cards(feed)

        self.assertNotIn("every", _text(cards["Same"]))
        self.assertIn("every 1 day", _text(cards["Slower"]))
        self.assertIn("every 2 days", _text(cards["Inherits"]))

    def test_the_queries_do_not_grow_with_the_collections(self):
        feed = self.pull()

        def count():
            with CaptureQueriesContext(connection) as queries:
                self.soup(self.url(feed))
            return len(queries)

        for name in ("One", "Two"):
            self.variable(self.collection(feed, name), "V")
        count()  # Warms what a first request caches.
        few = count()
        for name in ("Three", "Four", "Five"):
            self.variable(self.collection(feed, name), "V")
        self.assertEqual(count(), few)

    def test_another_organisations_feed_is_not_found(self):
        other = make_organisation("other")
        feed = PushFeed.objects.create(
            catalog=self.catalog("theirs", other), name="Theirs", valid_time_format="YYYYMMDD"
        )
        self.assertEqual(self.client.get(self.url(feed)).status_code, 404)


class ManageTests(FeedCollectionsBase):
    def manage(self, feed):
        return self.soup(self.url(feed)).select_one(".gfeed-collections__manage")

    def test_the_one_button_leads_to_the_settings_step(self):
        pull, push = self.pull(), self.push()
        self.assertEqual(self.manage(pull).a["href"], reverse("data_feed_settings_collections", kwargs={"pk": pull.pk}))
        self.assertEqual(self.manage(push).a["href"], reverse("push_feed_settings_collections", args=[push.pk]))

    def test_it_says_how_many_more_the_source_offers(self):
        from unittest import mock

        feed = self.pull()
        collection = self.collection(feed, "Rain", link=False)
        DataFeedCollectionLink.objects.create(data_feed=feed, collection=collection, definition_key="rain")
        offered = [mock.Mock(key="rain"), mock.Mock(key="wind"), mock.Mock(key="heat")]
        with mock.patch.object(DataFeed, "get_collection_definitions", return_value=offered):
            self.assertIn("2 more available from this source", _text(self.manage(feed)))

    def test_someone_who_may_not_change_collections_only_looks(self):
        feed = self.pull()
        self.collection(feed, "Rain")
        sign_in_member(self.client, "view_collection")
        soup = self.soup(self.url(feed))
        self.assertIsNone(soup.select_one(".gfeed-collections__manage"))
        self.assertEqual(len(soup.select(".gr-object-card")), 1)

    def test_a_feed_with_none_says_what_would_be_here(self):
        self.assertIn("fills no collection yet", _text(self.soup(self.url(self.push())).select_one(".gr-object-empty")))


class ListingCountTests(FeedCollectionsBase):
    def test_every_card_counts_its_collections_and_links_to_them(self):
        pull, push, empty = self.pull(), self.push(), self.push("bare")
        self.collection(pull, "Rain")
        self.collection(push, "Surface")
        self.collection(push, "Upper")
        self.collection(push, "Climatology", derived_by="product:1")

        soup = self.soup(reverse("feed_list"))
        found = {a["href"]: _text(a) for a in soup.select(".gfeed-row__collections")}

        self.assertEqual(
            found,
            {self.url(pull): "1 collection", self.url(push): "2 collections", self.url(empty): "0 collections"},
        )
