"""Requests for one file that reach the gate together are one log row (#1006).

Each needs its own connection, hence real transactions and threads.
"""

import threading
from datetime import UTC, datetime
from unittest import mock

from django.db import connection
from django.test import TransactionTestCase

from georiva.core.models import Asset, Catalog, Collection, Item, Unit, Variable
from georiva.downloads.models import DownloadLog
from georiva.organisations.models import Organisation

CALLERS = 6


class SimultaneousRequestsTests(TransactionTestCase):
    def _fixture_teardown(self):
        # No flush: it would take the migrations' data with it. The test removes
        # what it made instead, as test_item_delete_races_asset_write does.
        pass

    def setUp(self):
        patcher = mock.patch("georiva.core.storage.asset_deletion.dispatch")
        patcher.start()
        self.addCleanup(patcher.stop)
        unit, made = Unit.objects.get_or_create(name="Kelvin", defaults={"symbol": "K"})
        if made:
            self.addCleanup(Unit.objects.filter(pk=unit.pk).delete)
        self.organisation = Organisation.objects.get(site__is_default_site=True)
        catalog = Catalog.objects.create(
            organisation=self.organisation, name="Cat", slug="race-1006", file_format="geotiff"
        )
        self.addCleanup(Catalog.objects.filter(pk=catalog.pk).delete)
        self.addCleanup(DownloadLog.objects.filter(catalog_slug="race-1006").delete)
        collection = Collection.objects.create(catalog=catalog, slug="c", name="c")
        variable = Variable.objects.create(collection=collection, slug="v", name="v", source_unit=unit, unit=unit)
        item = Item.objects.create(collection=collection, time=datetime(2026, 3, 1, tzinfo=UTC))
        self.asset = Asset.objects.create(item=item, variable=variable, format=Asset.Format.COG, href="race-1006.tif")

    def test_they_leave_one_row_that_counts_them_all(self):
        together = threading.Barrier(CALLERS)
        errors = []

        def ask():
            try:
                connection.ensure_connection()
                together.wait(10)
                DownloadLog.objects.record(self.asset, organisation=self.organisation)
            except Exception as exc:
                errors.append(exc)
            finally:
                connection.close()

        threads = [threading.Thread(target=ask) for _ in range(CALLERS)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(20)

        self.assertEqual(errors, [])
        (row,) = DownloadLog.objects.filter(catalog_slug="race-1006")
        self.assertEqual(row.request_count, CALLERS)
