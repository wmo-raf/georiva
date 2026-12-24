"""A collection's extent shrinks to the Items it still holds, however the others left (#1074).

The two transactions that can meet here, one adding an Item and one recalculating, are in
``ARecalculationBesideAWriterTests``: real ones, in both orders.
"""

import threading
import time
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from io import StringIO
from unittest import mock

from django.contrib.auth import get_user_model
from django.core.cache import cache
from django.core.management import call_command
from django.db import OperationalError, connection, transaction
from django.test import RequestFactory, TestCase, TransactionTestCase
from django.urls import reverse

from georiva.core import item_deletion, retention
from georiva.core.machine_plane import wmts_layer_identifier
from georiva.core.models import Catalog, Collection, Item
from georiva.core.tasks import delete_run_items, recalculate_extents
from georiva.core.templatetags.georiva_tags import get_latest_catalogs, get_latest_collections
from georiva.events.testing import event_context
from georiva.ingestion.handlers.item_handler import ItemHandler
from georiva.organisations.models import Organisation
from georiva.organisations.testing import dial_org, make_org_tree, make_organisation
from georiva.wmts.cache import capabilities_cache_key

DELAY = "georiva.core.tasks.recalculate_extents.delay"
SMALL = [30.0, -5.0, 40.0, 5.0]
WIDE = [20.0, -9.0, 50.0, 9.0]
TINY = [33.0, -1.0, 34.0, 1.0]


def day(n):
    return datetime(2026, 1, n, tzinfo=UTC)


class ThreeItems(TestCase):
    """Three items, days 1 to 3; day 1 covers the wider area."""

    def setUp(self):
        # Freeing the deleted assets' objects is ADR 0032's, tested there.
        patcher = mock.patch("georiva.core.tasks.delete_asset_objects.delay")
        patcher.start()
        self.addCleanup(patcher.stop)
        tree = make_org_tree(make_organisation())
        self.collection, self.variable = tree["collection"], tree["variable"]
        with self.committed():  # not left waiting in the test's own transaction
            tree["item"].delete()
        self.items = [self.add(1, WIDE), self.add(2, SMALL), self.add(3, SMALL)]
        self.assert_extent(day(1), day(3), WIDE)

    def add(self, n, bounds, reference_time=None):
        item = Item.objects.create(
            collection=self.collection, time=day(n), bounds=bounds, reference_time=reference_time
        )
        self.collection.widen_extent(item.time, item.time, bounds)
        return item

    @contextmanager
    def committed(self):
        """What is done inside is committed and its recalculations run; ``self.asked`` lists each one's collections."""
        self.asked = []

        def run(pks):
            self.asked.append(pks)
            recalculate_extents.apply(args=[pks]).get()

        with mock.patch(DELAY, side_effect=run), self.captureOnCommitCallbacks(execute=True), event_context():
            yield

    def assert_extent(self, start, end, bounds):
        now = Collection.objects.get(pk=self.collection.pk)
        self.assertEqual((now.time_start, now.time_end, now.bounds), (start, end, bounds))


class ShrinkTests(ThreeItems):
    def test_deleting_an_item_leaves_the_extent_of_those_that_remain(self):
        with self.committed():
            self.items[0].delete()

        self.assert_extent(day(2), day(3), SMALL)

    def test_an_emptied_collection_has_no_extent(self):
        with self.committed():
            Item.objects.filter(collection=self.collection).delete()

        self.assert_extent(None, None, None)

    def test_deleting_many_asks_once(self):
        for n in range(4, 24):
            self.add(n, SMALL)

        with self.committed():
            Item.objects.filter(time__lt=day(20)).delete()

        self.assertEqual(self.asked, [[self.collection.pk]])
        self.assert_extent(day(20), day(23), SMALL)

    def test_a_delete_rolled_back_asks_nothing_and_the_next_one_does(self):
        with self.committed():
            with self.assertRaises(ZeroDivisionError), transaction.atomic():
                self.items[0].delete()
                raise ZeroDivisionError
            self.assertEqual(Item.objects.count(), 3)
            Item.objects.filter(time=day(3)).delete()

        self.assertEqual(len(self.asked), 1)
        self.assert_extent(day(1), day(2), WIDE)

    def test_a_delete_after_one_committed_asks_again(self):
        for item, start in ((self.items[0], day(2)), (self.items[1], day(3))):
            with self.committed():
                item.delete()
            self.assert_extent(start, day(3), SMALL)

    def test_forecast_retention_moves_the_start(self):
        Collection.objects.filter(pk=self.collection.pk).update(is_forecast=True)
        self.collection.refresh_from_db()

        with self.committed():
            retention.prune(self.collection, day(3))

        self.assert_extent(day(3), day(3), SMALL)

    def test_the_admins_delete(self):
        with self.committed():
            item_deletion.delete(self.collection, item_deletion.items_of(self.collection, item_ids=[self.items[2].pk]))

        self.assert_extent(day(1), day(2), WIDE)

    def test_a_model_run_deleted(self):
        self.add(9, WIDE, reference_time=day(8))

        with self.committed():
            delete_run_items.apply(args=[self.collection.pk, day(8).isoformat()]).get()

        self.assert_extent(day(1), day(3), WIDE)

    def test_an_orphan_deleted_by_ingestion(self):
        orphan = self.add(9, WIDE)

        with self.committed():
            ItemHandler().delete_orphan(orphan)

        self.assert_extent(day(1), day(3), WIDE)

    def test_a_deleted_collection_is_not_an_error(self):
        with self.committed():
            self.collection.catalog.delete()

        self.assertEqual(self.asked, [[self.collection.pk]])

    def test_items_with_no_bounds_say_nothing_of_the_area(self):
        self.add(4, None)
        with self.committed():
            self.items[0].delete()

        self.assert_extent(day(2), day(4), SMALL)

    def test_an_area_no_remaining_item_tells_is_kept(self):
        """An Upstream may give its collection an area and its items none (ADR 0042)."""
        self.add(4, None)
        with self.committed():
            Item.objects.exclude(bounds=None).delete()

        self.assert_extent(day(4), day(4), WIDE)

    def test_asked_again_it_writes_nothing(self):
        with self.assertNumQueries(2):
            self.assertFalse(self.collection.recalculate_extent())

    def test_the_command_repairs_extents_already_too_wide(self):
        Collection.objects.filter(pk=self.collection.pk).update(
            time_start=day(1) - timedelta(days=99), time_end=day(30), bounds=[-180.0, -90.0, 180.0, 90.0]
        )

        out = StringIO()
        call_command("recalculate_extents", "--dry-run", stdout=out)
        self.assertIn(f"{self.collection.catalog.storage_prefix}/{self.collection.slug}", out.getvalue())
        self.assertEqual(Collection.objects.get(pk=self.collection.pk).time_end, day(30))

        call_command("recalculate_extents", stdout=StringIO())
        self.assert_extent(day(1), day(3), WIDE)


class AFileIngestedAgainElsewhereTests(ThreeItems):
    """The Item stays and says another area: the collection follows it inwards, as it does outwards."""

    def ingest_again(self, n, bounds):
        """A corrected file for day ``n``, up to its Item; the COG written after it widens the extent."""
        ItemHandler().get_or_create(
            collection=self.collection,
            timestamp=day(n),
            reference_time=None,
            source_file="again.tif",
            ingestion_log=None,
            bounds=bounds,
            width=4,
            height=4,
            crs="EPSG:4326",
        )

    def test_a_smaller_area_narrows_the_collection(self):
        with self.committed():
            self.ingest_again(1, SMALL)

        self.assertEqual(self.asked, [[self.collection.pk]])
        self.assert_extent(day(1), day(3), SMALL)

    def test_one_edge_alone(self):
        with self.committed():
            self.ingest_again(1, [20.0, -9.0, 50.0, 5.0])

        self.assert_extent(day(1), day(3), [20.0, -9.0, 50.0, 5.0])

    def test_what_cannot_narrow_it_asks_nothing(self):
        for what, n, bounds in (
            ("the same area", 1, WIDE),
            ("an Item inside the recorded area", 2, TINY),
            ("a larger area", 3, [10.0, -10.0, 60.0, 10.0]),
            ("a new Item", 5, SMALL),
        ):
            with self.subTest(what), self.committed():
                self.ingest_again(n, bounds)
            self.assertEqual(self.asked, [], what)

    def test_several_in_one_transaction_ask_once(self):
        with self.committed(), transaction.atomic():
            self.ingest_again(1, SMALL)
            self.add(4, WIDE).delete()
            self.ingest_again(2, TINY)
            self.ingest_again(3, TINY)

        self.assertEqual(self.asked, [[self.collection.pk]])


class ReadersOfAnEmptiedCollectionTests(TestCase):
    """What serves an extent answers for a collection that had one and lost it, as for one never filled."""

    def setUp(self):
        dial_org(self.client)
        tree = make_org_tree(make_organisation(), slug="rain")
        self.collection, self.variable = tree["collection"], tree["variable"]
        self.collection.widen_extent(day(1), day(3), WIDE)
        tree["item"].delete()
        self.assertTrue(self.collection.recalculate_extent())

    def test_stac(self):
        for url in (
            reverse("stac:collection-detail", args=["rain", "rain", "rain"]),
            reverse("stac:catalog-detail", args=["rain"]),
        ):
            extent = self.client.get(url).json()["extent"]
            self.assertEqual(extent["temporal"]["interval"], [[None, None]])
            self.assertEqual(extent["spatial"]["bbox"], [[-180, -90, 180, 90]])

    def test_edr(self):
        (listed,) = self.client.get(reverse("edr:collection-list")).json()["collections"]
        detail = self.client.get(reverse("edr:collection-detail", args=["rain.rain"])).json()
        for body in (listed, detail):
            self.assertEqual(body["extent"]["temporal"]["interval"], [[None, None]])
            self.assertEqual(body["extent"]["spatial"]["bbox"], [[-180, -90, 180, 90]])

    def test_wmts_claims_no_box_and_no_times(self):
        cache.delete(capabilities_cache_key(self.collection.catalog.organisation))
        body = self.client.get(reverse("wmts:capabilities", args=[self.collection.catalog.organisation.slug]))
        self.assertContains(body, wmts_layer_identifier(self.variable))
        self.assertNotContains(body, "WGS84BoundingBox")
        self.assertNotContains(body, "<Dimension")

    def test_the_date_picker_has_no_limits(self):
        self.assertEqual((self.collection.date_picker_min, self.collection.date_picker_max), ("", ""))

    def test_the_admins_collection_page(self):
        self.client.force_login(get_user_model().objects.create_superuser("boss", "boss@example.com", "pw"))
        page = self.client.get(reverse("collection_items_list", args=[self.collection.pk]))
        self.assertNotContains(page, "Time extent")
        self.assertContains(page, "Not set")

    def test_the_home_page_puts_catalogs_with_data_first(self):
        full = make_org_tree(self.collection.catalog.organisation, slug="full")["collection"]
        full.widen_extent(day(1), day(3), WIDE)
        request = RequestFactory().get("/")
        request.active_org = self.collection.catalog.organisation
        context = {"request": request}

        self.assertEqual([c.slug for c in get_latest_catalogs(context)], ["full", "rain"])
        self.assertEqual([c.slug for c in get_latest_collections(context)], ["full", "rain"])


class ARecalculationBesideAWriterTests(TransactionTestCase):
    """The collection holds days 1 and 20. Day 20 goes; a writer adds day 15, which the recorded extent
    (1 to 20) holds already, so nothing of its own says it was there."""

    def _fixture_teardown(self):
        pass  # No flush: it would take the migrations' data with it. What is made is removed instead.

    def setUp(self):
        central = Organisation.objects.get(site__is_default_site=True)
        catalog = Catalog.objects.create(organisation=central, name="Cat", slug="shrink-1074", file_format="grib")
        patcher = mock.patch(DELAY)
        self.delay = patcher.start()
        self.addCleanup(patcher.stop)
        self.addCleanup(Catalog.objects.filter(pk=catalog.pk).delete)
        self.pk = Collection.objects.create(
            catalog=catalog, slug="col", name="col", time_start=day(1), time_end=day(20), bounds=WIDE
        ).pk
        self.item = Item.objects.create(collection_id=self.pk, time=day(1), bounds=SMALL)

    def read(self):
        return Collection.objects.get(pk=self.pk)

    def assert_holds(self, end, bounds):
        now = self.read()
        self.assertEqual((now.time_start, now.time_end, now.bounds), (day(1), end, bounds))

    def start(self, work):
        """``work`` in a connection of its own; ``join`` raises what it raised."""
        failed = []

        def run():
            try:
                work()
            except Exception as error:
                failed.append(error)
            finally:
                connection.close()

        thread = threading.Thread(target=run)
        thread.start()

        def join():
            thread.join(15)
            self.assertFalse(thread.is_alive())
            if failed:
                raise failed[0]

        return thread, join

    def write(self, collection, n=15, bounds=WIDE):
        Item.objects.create(collection_id=self.pk, time=day(n), bounds=bounds)
        collection.widen_extent(day(n), day(n), bounds)

    def test_a_recalculation_waits_for_a_writer_that_found_the_extent_wide_enough(self):
        with transaction.atomic():
            self.write(self.read())
            thread, join = self.start(lambda: self.read().recalculate_extent())
            thread.join(0.5)
            self.assertTrue(thread.is_alive(), "it did not wait for the item being written")
        join()

        self.assert_holds(day(15), WIDE)

    def test_a_writer_that_comes_during_a_recalculation_finds_the_narrower_extent(self):
        """Its item is committed after the recalculation read the items, and before it commits."""
        read, written = threading.Event(), threading.Event()
        extent = Collection._extent_of_items

        def slow(collection):
            found = extent(collection)
            if connection.in_atomic_block:
                read.set()
                written.wait(1)
            return found

        with mock.patch.object(Collection, "_extent_of_items", slow):
            _, join = self.start(lambda: self.read().recalculate_extent())
            self.assertTrue(read.wait(10))
            writer = self.read()
            self.assertEqual(writer.time_end, day(20))
            started = time.monotonic()
            # An update of an Item makes no foreign key check, which would have waited by itself.
            Item.objects.filter(pk=self.item.pk).update(bounds=WIDE)
            writer.widen_extent(day(1), day(1), WIDE)
            self.assertGreater(time.monotonic() - started, 0.5, "it judged an extent about to change")
            written.set()
            join()

        self.assert_holds(day(1), WIDE)

    def test_a_writer_that_comes_during_a_recalculation_adds_its_item(self):
        read = threading.Event()
        extent = Collection._extent_of_items

        def slow(collection):
            found = extent(collection)
            if connection.in_atomic_block:
                read.set()
                time.sleep(0.5)
            return found

        with mock.patch.object(Collection, "_extent_of_items", slow):
            _, join = self.start(lambda: self.read().recalculate_extent())
            self.assertTrue(read.wait(10))
            with transaction.atomic():
                self.write(self.read())
            join()

        self.assert_holds(day(15), WIDE)

    def test_an_item_that_moves_during_a_recalculation_is_judged_by_the_narrower_extent(self):
        """The recorded area is WIDE and about to be SMALL, its one Item's. That Item moves to TINY after it
        was read: judged by WIDE, whose edges it never reached, nothing would ask for SMALL to go."""
        read = threading.Event()
        extent = Collection._extent_of_items

        def slow(collection):
            found = extent(collection)
            if connection.in_atomic_block:
                read.set()
                time.sleep(0.5)
            return found

        with mock.patch.object(Collection, "_extent_of_items", slow):
            _, join = self.start(lambda: self.read().recalculate_extent())
            self.assertTrue(read.wait(10))
            ItemHandler().get_or_create(
                collection=self.read(),
                timestamp=day(1),
                reference_time=None,
                source_file="again.tif",
                ingestion_log=None,
                bounds=TINY,
                width=4,
                height=4,
                crs="EPSG:4326",
            )
            join()

        self.assert_holds(day(1), SMALL)
        self.delay.assert_called_once_with([self.pk])
        self.read().recalculate_extent()
        self.assert_holds(day(1), TINY)

    def test_writers_do_not_wait_for_each_other_nor_for_a_recalculation_that_waits(self):
        with transaction.atomic():
            self.write(self.read(), 15)
            waiting, join_recalculation = self.start(lambda: self.read().recalculate_extent())
            waiting.join(0.5)
            self.assertTrue(waiting.is_alive())

            _, join_writer = self.start(lambda: self.write(self.read(), 16))
            join_writer()
            self.assertTrue(waiting.is_alive())
        join_recalculation()

        self.assert_holds(day(16), WIDE)

    def test_a_recalculation_gives_up_on_a_writer_that_takes_long_and_is_tried_again(self):
        with mock.patch("georiva.core.models.collection.EXTENT_LOCK_TIMEOUT_MS", 200), transaction.atomic():
            self.write(self.read())
            _, join = self.start(lambda: self.read().recalculate_extent())
            with self.assertRaises(OperationalError):
                join()

            with mock.patch.object(recalculate_extents, "retry", side_effect=RuntimeError("again")) as retry:
                _, join = self.start(lambda: recalculate_extents.run([self.pk]))
                with self.assertRaisesMessage(RuntimeError, "again"):
                    join()
            self.assertEqual(retry.call_args.kwargs["args"], ([self.pk],))
        self.assert_holds(day(20), WIDE)
