"""A product's Settings saved while its draft is being published (#1078).

Publishing is one transaction, long for a product of many outputs. An edit begun during it
waits for it, then changes the version it made live. Two connections are needed,
hence real transactions and a thread.
"""

import threading
from unittest import mock

from django.db import connection
from django.test import TransactionTestCase

from georiva.core.models import Catalog, Collection, Unit, Variable
from georiva.organisations.models import Organisation
from georiva.processing import products
from georiva.processing.models import DerivedProduct

from .workflow_data import RANGE, reduce_over_t

LATER = ["2026-01-02T00:00:00Z", "2026-01-04T00:00:00Z"]


class EditDuringPublishTests(TransactionTestCase):
    def _fixture_teardown(self):
        # No flush: it would take the migrations' data with it, and a --keepdb run on this
        # database could not migrate again. The test removes what it made instead.
        pass

    def setUp(self):
        celsius, made = Unit.objects.get_or_create(symbol="degC", defaults={"name": "degree Celsius"})
        if made:
            self.addCleanup(Unit.objects.filter(pk=celsius.pk).delete)
        central = Organisation.objects.get(site__is_default_site=True)
        catalog = Catalog.objects.create(organisation=central, name="Race", slug="race-1078", file_format="geotiff")
        self.addCleanup(Catalog.objects.filter(pk=catalog.pk).delete)
        collection = Collection.objects.create(catalog=catalog, name="Daily", slug="daily")
        Variable.objects.create(collection=collection, name="T", slug="t2m", source_unit=celsius, unit=celsius)
        self.product = products.new_product(
            organisation=central,
            name="Race mean",
            slug="race-mean-1078",
            graph=reduce_over_t("mean", collection_id="race-1078/daily"),
            arguments={"range": RANGE},
            output_variable="t2m",
        )
        self.addCleanup(DerivedProduct.objects.filter(pk=self.product.pk).delete)
        products.publish(self.product)
        products.edit(self.product, graph=reduce_over_t("max", collection_id="race-1078/daily", units="degC"))

    def test_an_edit_made_during_a_publish_waits_for_it_and_becomes_a_draft_beside_it(self):
        from georiva.processing.products import lifecycle

        editor = DerivedProduct.objects.get(pk=self.product.pk)
        publishing, release, errors = threading.Event(), threading.Event(), []
        plan = lifecycle.plan

        def planned_slowly(product):
            found = plan(product)
            publishing.set()
            release.wait(10)
            return found

        def run(work):
            try:
                work()
            except Exception as exc:  # noqa: BLE001 -- raised in the test's own thread
                errors.append(exc)
            finally:
                connection.close()

        with mock.patch.object(lifecycle, "plan", planned_slowly):
            publisher = threading.Thread(target=run, args=[lambda: products.publish(self.product)])
            publisher.start()
            self.assertTrue(publishing.wait(10))
            edit = threading.Thread(target=run, args=[lambda: products.edit(editor, arguments={"range": LATER})])
            edit.start()
            edit.join(1)
            waited = edit.is_alive()
            release.set()
            publisher.join(10)
            edit.join(10)

        self.assertEqual(errors, [])
        self.assertTrue(waited)
        product = DerivedProduct.objects.get(pk=self.product.pk)
        self.assertEqual(product.digest(), product.published_digest)
        self.assertEqual(product.arguments, {"range": RANGE})
        self.assertEqual(products.edited(product).arguments, {"range": LATER})
        self.assertEqual(products.edited(product).graph, product.graph)
