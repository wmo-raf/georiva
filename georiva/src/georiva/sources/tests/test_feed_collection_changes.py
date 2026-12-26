"""Adding a collection to a feed after setup, and removing one, from the feed's Collections step (#1076)."""

from datetime import UTC, datetime
from unittest import mock

from bs4 import BeautifulSoup
from django.contrib.auth import get_user_model
from django.forms import modelform_factory
from django.test import TestCase
from django.urls import reverse

from georiva.core.models import Catalog, Collection, Item, Unit
from georiva.organisations.testing import dial_org, make_organisation
from georiva.processing.models import DerivedProduct
from georiva.processing.tests.workflow_data import reduce_over_t
from georiva.sources.collection_definitions import parse_collection_defs
from georiva.sources.models import DataFeed, DataFeedCollectionLink
from georiva.sources.tests.support import ensure_base_datafeed_viewset


class _FeedCollections(TestCase):
    def setUp(self):
        ensure_base_datafeed_viewset()
        dial_org(self.client)
        self.client.force_login(get_user_model().objects.create_superuser("admin", "a@test.com", "pw"))
        self.organisation = make_organisation()
        self.catalog = Catalog.objects.create(
            organisation=self.organisation, name="CHIRPS", slug="chirps", file_format="geotiff"
        )
        self.feed = DataFeed.objects.create(name="CHIRPS Feed", catalog=self.catalog, interval_minutes=360)


class AddingACollectionTests(_FeedCollections):
    def setUp(self):
        super().setUp()
        Unit.objects.get_or_create(name="Millimetre", symbol="mm")

    def add(self, interval, default=1440):
        (definition,) = parse_collection_defs(
            {
                "dekadal": {
                    "name": "CHIRPS Dekadal",
                    "time_resolution": "dekadal",
                    "default_interval_minutes": default,
                    "variables": [{"key": "precip", "name": "Rain", "source_variable": "band_1", "source_units": "mm"}],
                }
            }
        )
        form = modelform_factory(DataFeedCollectionLink, fields=["interval_minutes"])
        with (
            mock.patch.object(DataFeed, "get_collection_definitions", return_value=[definition]),
            mock.patch.object(DataFeedCollectionLink, "get_form_class", return_value=form),
        ):
            url = reverse("definition_collection_add", args=[self.feed.pk, "dekadal"])
            page = self.client.get(url)
            self.client.post(url, {"interval_minutes": interval})
        self.link = DataFeedCollectionLink.objects.get(data_feed=self.feed)
        return page

    def test_one_added_with_no_interval_runs_at_its_plugins_default(self):
        page = self.add(interval="")

        self.assertEqual(self.link.interval_minutes, 1440)
        self.assertContains(page, "Leave blank for this collection&#x27;s default, every 1440 minutes.")

    def test_an_interval_given_is_kept(self):
        self.add(interval="60")

        self.assertEqual(self.link.interval_minutes, 60)

    def test_with_no_default_either_it_runs_at_the_feeds(self):
        page = self.add(interval="", default=None)

        self.assertIsNone(self.link.interval_minutes)
        self.assertEqual(self.link.effective_interval, 360)
        self.assertContains(page, "Leave blank to use the feed&#x27;s global interval.")


class RemovingACollectionTests(_FeedCollections):
    def setUp(self):
        super().setUp()
        self.monthly = Collection.objects.create(catalog=self.catalog, name="Rainfall Monthly", slug="monthly")
        self.daily = Collection.objects.create(catalog=self.catalog, name="Rainfall Daily", slug="daily")
        self.link = DataFeedCollectionLink.objects.create(data_feed=self.feed, collection=self.monthly)
        DataFeedCollectionLink.objects.create(data_feed=self.feed, collection=self.daily)
        self.url = reverse("definition_collection_remove", args=[self.feed.pk, self.link.pk])

    def product(self, name, collection_id):
        return DerivedProduct.objects.create(
            organisation=self.organisation,
            name=name,
            slug=name.lower().replace(" ", "-"),
            graph=reduce_over_t(collection_id=collection_id),
            state=DerivedProduct.State.LIVE,
        )

    def state(self, product):
        return DerivedProduct.objects.get(pk=product.pk).state

    def test_the_page_counts_the_items_that_go(self):
        for day in (1, 2):
            Item.objects.create(collection=self.monthly, time=datetime(2026, 1, day, tzinfo=UTC))

        self.assertContains(self.client.get(self.url), "2 items")

    def test_the_page_names_the_products_reading_it_and_no_others(self):
        self.product("Drought index", "chirps/monthly")
        self.product("Heavy rain days", "chirps/daily")

        soup = BeautifulSoup(self.client.get(self.url).content, "html.parser")

        losing = soup.select_one(".gr-losing-products").get_text(" ", strip=True)
        self.assertIn("Drought index", losing)
        self.assertIn("paused", losing)
        self.assertNotIn("Heavy rain days", losing)

    def test_the_page_says_nothing_of_products_when_none_reads_it(self):
        self.product("Heavy rain days", "chirps/daily")

        soup = BeautifulSoup(self.client.get(self.url).content, "html.parser")

        self.assertIsNone(soup.select_one(".gr-losing-products"))

    def test_removing_it_pauses_the_live_products_that_need_it(self):
        reader = self.product("Drought index", "chirps/monthly")
        writer = self.product("Rainfall anomaly", "chirps/daily")
        Collection.objects.filter(pk=self.monthly.pk).update(derived_by=writer.engine_type)
        unrelated = self.product("Heavy rain days", "chirps/daily")

        self.client.post(self.url)

        self.assertFalse(Collection.objects.filter(pk=self.monthly.pk).exists())
        self.assertEqual(self.state(reader), DerivedProduct.State.PAUSED)
        self.assertEqual(self.state(writer), DerivedProduct.State.PAUSED)
        self.assertEqual(self.state(unrelated), DerivedProduct.State.LIVE)

    def test_looking_at_the_page_pauses_nothing(self):
        reader = self.product("Drought index", "chirps/monthly")

        self.client.get(self.url)

        self.assertEqual(self.state(reader), DerivedProduct.State.LIVE)
