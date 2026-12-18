"""A product reading a collection runs when ingestion publishes into it (ADR 0066 §8).

With no staging tier, a raw file is published like any other, and the Items it
published are the arriving inputs that trigger the products reading them.
"""

from datetime import UTC, datetime
from unittest.mock import patch

from django.test import TestCase

from georiva.core.models import Catalog, Collection, Item
from georiva.ingestion.domain_signals import items_published
from georiva.organisations.testing import make_organisation
from georiva.sources.models import DataFeed, DerivedProduct, DerivedProductInput


class PublishedArrivalsTests(TestCase):
    def setUp(self):
        catalog = Catalog.objects.create(
            organisation=make_organisation(), name="CHIRPS", slug="chirps", file_format="geotiff"
        )
        self.raw = Collection.objects.create(catalog=catalog, name="Monthly", slug="chirps-monthly")
        self.other = Collection.objects.create(catalog=catalog, name="Dekadal", slug="chirps-dekadal")
        feed = DataFeed.objects.create(name="Feed", catalog=catalog)
        self.product = DerivedProduct.objects.create(
            data_feed=feed, definition_key="anomaly", recipe_type="climatology", is_enabled=True
        )
        DerivedProductInput.objects.create(
            product=self.product, role="value", source_key="chirps-monthly", collection=self.raw
        )

    def _publish(self, collection):
        item = Item.objects.create(collection=collection, time=datetime(2026, 1, 1, tzinfo=UTC))
        with patch("georiva.processing.engine.run", return_value=[]) as run:
            items_published.send(sender=None, collection=collection, items=[item])
        return item, run

    def test_an_item_in_a_collection_a_product_reads_runs_the_product(self):
        item, run = self._publish(self.raw)

        run.assert_called_once()
        selector = run.call_args.args[1]
        self.assertEqual(selector["published_item_id"], item.pk)
        self.assertEqual(selector["collection_id"], self.raw.pk)
        self.assertEqual(run.call_args.kwargs["origin"], f"derived_product:{self.product.pk}")

    def test_an_item_no_product_reads_runs_nothing(self):
        _, run = self._publish(self.other)

        run.assert_not_called()

    def test_a_disabled_product_does_not_run(self):
        self.product.is_enabled = False
        self.product.save()

        _, run = self._publish(self.raw)

        run.assert_not_called()
