"""An operator cancels a running harvest from the admin (ADR 0031 §11, #1074).

The cancel is the admin's own button, posted while the harvest works. The only other fake is
the Upstream. What matters most: a listing read in part never withdraws an Item.
"""

from dataclasses import replace
from unittest import mock

from django.contrib.auth import get_user_model
from django.test import TestCase
from django.urls import reverse

from georiva.core.machine_plane.data_versions import publish_drawn_assets
from georiva.core.models import Asset, Collection, Item
from georiva.harvest import harvester
from georiva.harvest.models import UpstreamShape
from georiva.harvest.tasks import run_harvest
from georiva.harvest.upstream import UpstreamUnreachable
from georiva.organisations.testing import dial_org
from georiva.sources.models import FetchRun

from .support import HarvestFeedMixin, day, rain_href


class CancelAHarvestTests(HarvestFeedMixin, TestCase):
    def setUp(self):
        super().setUp()
        dial_org(self.client)
        self.client.force_login(get_user_model().objects.create_superuser("root", "r@x.com", "pw"))
        self.map_variable("rainfall")
        self.publish([1, 2, 3])
        # Asked at every item here, so that it is heard at the next one.
        asked_every = mock.patch.object(harvester, "CANCEL_ASKED_EVERY", 0)
        asked_every.start()
        self.addCleanup(asked_every.stop)

    def publish(self, days):
        for n in days:
            self.upstream.add_item(day(n), {"rainfall": rain_href(n)})

    def press_cancel(self):
        run = FetchRun.objects.get(status="running")
        return self.client.post(reverse("data_feed_fetch_run_cancel", args=[self.feed.pk, run.pk]))

    def cancelled_while(self, name, *, owner=harvester, at=1):
        """Harvest, with the button pressed during the `at`-th call of `owner.name`."""
        real, calls = getattr(owner, name), []

        def pressing(*args, **kwargs):
            calls.append(args)
            if len(calls) == at:
                self.press_cancel()
            return real(*args, **kwargs)

        with mock.patch.object(owner, name, pressing):
            return self.harvest()

    def days(self):
        return sorted(when.day for when in Item.objects.values_list("time", flat=True))

    def assertCancelled(self, result):
        run = FetchRun.objects.latest("pk")
        self.assertTrue(result.cancelled)
        self.assertEqual((run.status, run.retry_due_at, run.parked), (FetchRun.Status.CANCELLED, None, False))
        return run

    def test_it_stops_at_the_next_item_and_keeps_what_it_indexed(self):
        run = self.assertCancelled(self.cancelled_while("_create_asset", at=2))

        self.assertEqual((self.days(), run.harvest_indexed), ([1, 2], 2))

    def test_the_collection_holds_what_was_indexed(self):
        self.cancelled_while("_create_asset", at=2)

        collection = Collection.objects.get()
        self.assertEqual((collection.items.count(), collection.time_start, collection.time_end), (2, day(1), day(2)))

    def test_a_listing_read_in_part_withdraws_nothing(self):
        self.harvest()
        self.upstream.drop_item(day(1))
        self.publish([4, 5])

        run = self.assertCancelled(self.cancelled_while("_create_asset"))

        self.assertEqual((self.days(), run.harvest_removed), ([1, 2, 3, 4], 0))

    def test_nor_does_one_cancelled_at_its_last_item(self):
        self.harvest()
        self.upstream.drop_item(day(1))
        self.publish([4])

        self.assertCancelled(self.cancelled_while("_create_asset"))

        self.assertEqual(self.days(), [1, 2, 3, 4])

    def test_nor_does_one_cancelled_while_an_empty_window_is_listed(self):
        self.harvest()
        self.upstream.items.clear()

        self.assertCancelled(self.cancelled_while("list_items", owner=self.upstream))

        self.assertEqual(self.days(), [1, 2, 3])

    def test_the_next_harvest_indexes_the_rest_and_withdraws_what_is_gone(self):
        self.harvest()
        self.upstream.drop_item(day(1))
        self.publish([4, 5])
        self.cancelled_while("_create_asset")

        self.assertEqual(self.harvest().removed, 1)

        self.assertEqual(self.days(), [2, 3, 4, 5])

    def test_the_tile_server_is_told_of_what_was_re_synced(self):
        self.harvest()
        moved = rain_href(1).replace("chirps-v2.0", "chirps-v2.1")
        self.upstream.drop_item(day(1))
        self.upstream.add_item(day(1), {"rainfall": moved}, updated=day(1, month=4))
        self.upstream.items.sort(key=lambda item: item.datetime)

        with mock.patch.object(harvester, "publish_drawn_assets", wraps=publish_drawn_assets) as told:
            self.assertCancelled(self.cancelled_while("resync", owner=harvester._Jurisdiction))

        self.assertTrue(Asset.objects.filter(href=moved).exists())
        told.assert_called_once()

    def test_the_collection_is_still_recalculated_for_an_item_that_moved_before_the_cancel(self):
        self.harvest()
        self.upstream.items = [
            replace(item, bbox=[35.0, -4.0, 40.0, 4.0], updated=day(1, month=4)) for item in self.upstream.items
        ]

        with (
            mock.patch("georiva.core.tasks.recalculate_extents.delay") as delay,
            self.captureOnCommitCallbacks(execute=True),
        ):
            self.assertCancelled(self.cancelled_while("resync", owner=harvester._Jurisdiction))

        delay.assert_called_once_with([Collection.objects.get().pk])

    def test_an_upstream_that_fails_after_the_cancel_is_still_a_cancel(self):
        def failing(*args):
            self.press_cancel()
            raise UpstreamUnreachable("timed out")

        with mock.patch.object(self.upstream, "list_items", failing):
            self.assertCancelled(self.harvest())

    def test_a_scheduled_harvest_and_a_retry_are_cancelled_alike(self):
        failed = FetchRun.begin(data_feed=self.feed, collection=self.feed.ensure_collection())
        failed.mark_failed(error="Stopped: source unavailable")
        for kwargs in ({"resume_of_run_id": failed.pk}, {}):
            with (
                self.subTest(kwargs),
                mock.patch(
                    "georiva.harvest.harvester.harvest", lambda feed, **given: self.cancelled_while("_describe")
                ),
            ):
                self.assertEqual(run_harvest(self.feed.pk, **kwargs)["status"], "cancelled")

    def test_its_page_says_what_is_finished_first_and_what_comes_next(self):
        run = FetchRun.begin(data_feed=self.feed, collection=self.feed.ensure_collection())

        page = self.client.get(reverse("data_feed_fetch_run_cancel", args=[self.feed.pk, run.pk]))

        self.assertContains(page, "nothing is removed")
        self.assertContains(page, "whole window")

    def test_of_a_store_it_says_that_whole_runs_are_not_asked_about_again(self):
        type(self.feed).objects.filter(pk=self.feed.pk).update(upstream_shape=UpstreamShape.STORE)
        run = FetchRun.begin(data_feed=self.feed, collection=self.feed.ensure_collection())

        page = self.client.get(reverse("data_feed_fetch_run_cancel", args=[self.feed.pk, run.pk]))

        self.assertNotContains(page, "whole window again")
        self.assertContains(page, "A closed run that is complete is checked again only by “Harvest now”")
