"""A collection's extent only ever grows by what its writers add, however many write at once (#1074, bug 34).

Each writer holds the collection as it read it, which another may have written since.
"""

import threading
from datetime import UTC, datetime

from django.db import connection, transaction
from django.test import TestCase, TransactionTestCase

from georiva.core.models import Catalog, Collection
from georiva.ingestion.handlers.extent_handler import CollectionExtentHandler
from georiva.organisations.models import Organisation
from georiva.organisations.testing import make_organisation

BOX = [30.0, -5.0, 40.0, 5.0]


def day(n):
    return datetime(2026, 1, n, tzinfo=UTC)


class ExtentTests(TestCase):
    def setUp(self):
        catalog = Catalog.objects.create(organisation=make_organisation(), name="Cat", slug="cat")
        self.pk = Collection.objects.create(catalog=catalog, slug="col", name="col").pk
        self.handler = CollectionExtentHandler()

    def read(self):
        return Collection.objects.get(pk=self.pk)

    def assert_extent(self, start, end, bounds):
        now = self.read()
        self.assertEqual((now.time_start, now.time_end, now.bounds), (start, end, bounds))

    def test_the_first_item_gives_a_collection_its_extent(self):
        writer = self.read()

        self.handler.expand(writer, day(10), BOX)

        self.assert_extent(day(10), day(10), BOX)
        self.assertEqual((writer.time_start, writer.time_end, writer.bounds), (day(10), day(10), BOX))

    def test_a_writer_that_read_it_earlier_does_not_move_it_back(self):
        self.handler.expand(self.read(), day(10), BOX)
        one, other = self.read(), self.read()

        self.handler.expand(one, day(12), [20.0, -9.0, 50.0, 9.0])
        self.handler.expand(other, day(11), [29.0, -6.0, 41.0, 6.0])
        self.assert_extent(day(10), day(12), [20.0, -9.0, 50.0, 9.0])

        one, other = self.read(), self.read()
        self.handler.expand(one, day(8), BOX)
        self.handler.expand(other, day(9), BOX)
        self.assert_extent(day(8), day(12), [20.0, -9.0, 50.0, 9.0])

    def test_each_side_grows_by_the_writer_that_reached_it(self):
        self.handler.expand(self.read(), day(10), BOX)
        one, other = self.read(), self.read()

        self.handler.expand(one, day(10), [20.0, -5.0, 40.0, 5.0])
        self.handler.expand(other, day(10), [30.0, -5.0, 40.0, 15.0])

        self.assert_extent(day(10), day(10), [20.0, -5.0, 40.0, 15.0])

    def test_two_first_writers_both_count(self):
        one, other = self.read(), self.read()

        self.handler.expand(one, day(12), BOX)
        self.handler.expand(other, day(11), [35.0, 0.0, 45.0, 10.0])

        self.assert_extent(day(11), day(12), [30.0, -5.0, 45.0, 10.0])

    def test_an_extent_narrowed_meanwhile_stays_narrowed(self):
        """What a writer read is never written back: only the item it adds is."""
        self.handler.expand(self.read(), day(1), [0.0, -40.0, 60.0, 40.0])
        self.handler.expand(self.read(), day(30), BOX)
        writer = self.read()
        Collection.objects.filter(pk=self.pk).update(time_start=day(20), time_end=day(22), bounds=BOX)

        self.handler.expand(writer, day(25), [30.0, -5.0, 41.0, 5.0])

        self.assert_extent(day(20), day(25), [30.0, -5.0, 41.0, 5.0])

    def test_an_extent_cleared_meanwhile_starts_from_the_next_item(self):
        self.handler.expand(self.read(), day(10), BOX)
        writer = self.read()
        Collection.objects.filter(pk=self.pk).update(time_start=None, time_end=None, bounds=None)

        self.handler.expand(writer, day(10), BOX)

        self.assert_extent(day(10), day(10), BOX)


class TwoTransactionsAtOnceTests(TransactionTestCase):
    """Two derivation units: each writes its item's extent inside its own transaction."""

    def _fixture_teardown(self):
        pass  # No flush: it would take the migrations' data with it. What is made is removed instead.

    def setUp(self):
        central = Organisation.objects.get(site__is_default_site=True)
        catalog = Catalog.objects.create(organisation=central, name="Cat", slug="race-1074", file_format="grib")
        self.addCleanup(Catalog.objects.filter(pk=catalog.pk).delete)
        self.pk = Collection.objects.create(
            catalog=catalog, slug="col", name="col", time_start=day(10), time_end=day(10), bounds=BOX
        ).pk

    def test_the_one_that_waited_widens_what_the_other_wrote(self):
        handler = CollectionExtentHandler()
        waiting = threading.Event()

        def second():
            try:
                with transaction.atomic():
                    collection = Collection.objects.get(pk=self.pk)
                    waiting.set()
                    handler.expand(collection, day(11), [30.0, -5.0, 40.0, 15.0])
            finally:
                connection.close()

        thread = threading.Thread(target=second)
        with transaction.atomic():
            handler.expand(Collection.objects.get(pk=self.pk), day(12), [20.0, -5.0, 40.0, 5.0])
            thread.start()
            self.assertTrue(waiting.wait(10))
            thread.join(0.5)  # it is held at the row until this transaction ends
            self.assertTrue(thread.is_alive())
        thread.join(10)

        now = Collection.objects.get(pk=self.pk)
        self.assertEqual((now.time_start, now.time_end), (day(10), day(12)))
        self.assertEqual(now.bounds, [20.0, -5.0, 40.0, 15.0])
