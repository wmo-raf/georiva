"""Adding a collection to a feed after setup, from the feed's Collections step (#1076)."""

from unittest import mock

from django.contrib.auth import get_user_model
from django.forms import modelform_factory
from django.test import TestCase
from django.urls import reverse

from georiva.core.models import Catalog, Unit
from georiva.organisations.testing import dial_org, make_organisation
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
