"""What a harvest indexes is announced to the products reading it (#1078, bug 4).

``items_published`` fires once per collection and harvest, with the Items whose assets
the harvest created or re-synced, and once for each asset made local.
"""

from dataclasses import replace
from unittest import mock

from django.test import TestCase

from georiva.core.models import Asset
from georiva.harvest.materialize import MATERIALIZED, UNREACHABLE, materialize
from georiva.ingestion.domain_signals import items_published

from .support import HarvestFeedMixin, assert_its_version_is_published, day, rain_href
from .test_materialize import MaterializeMixin


class _Announced:
    """Records each announcement: its collection, and the days of its Items."""

    def setUp(self):
        super().setUp()
        self.announced = []
        items_published.connect(self._receive, dispatch_uid="test_harvest_items_published")
        self.addCleanup(items_published.disconnect, dispatch_uid="test_harvest_items_published")

    def _receive(self, sender, *, collection, items, **kwargs):
        self.announced.append((collection.pk, sorted(item.time for item in items)))


class AHarvestAnnouncesWhatItIndexedTests(_Announced, HarvestFeedMixin, TestCase):
    def setUp(self):
        super().setUp()
        self.map_variable("rainfall")
        for n in (1, 2):
            self.upstream.add_item(day(n), {"rainfall": rain_href(n)}, updated=day(n))

    def harvest(self, **kwargs):
        self.announced.clear()
        with self.captureOnCommitCallbacks(execute=True):
            return super().harvest(**kwargs)

    def test_new_items_are_announced_once_for_the_harvest(self):
        self.harvest()

        self.assertEqual(self.announced, [(self.feed.collection.pk, [day(1), day(2)])])

    def test_a_harvest_that_changed_nothing_announces_nothing(self):
        self.harvest()
        self.harvest()

        self.assertEqual(self.announced, [])

    def test_only_what_is_new_or_changed_upstream_is_announced(self):
        self.harvest()
        self.upstream.drop_item(day(2))
        self.upstream.add_item(day(2), {"rainfall": rain_href(2)}, updated=day(9))
        self.upstream.add_item(day(3), {"rainfall": rain_href(3)}, updated=day(3))

        self.harvest()

        self.assertEqual(self.announced, [(self.feed.collection.pk, [day(2), day(3)])])

    def test_what_a_harvest_wrote_before_it_failed_is_announced(self):
        """The next harvest finds it there, and would not announce it."""
        from georiva.harvest import harvester

        real, calls = harvester._create_asset, []

        def failing_on_the_second(*args, **kwargs):
            calls.append(args)
            if len(calls) == 2:
                raise RuntimeError("the database went away")
            return real(*args, **kwargs)

        with mock.patch.object(harvester, "_create_asset", side_effect=failing_on_the_second):
            self.harvest()

        self.assertEqual(len(self.announced), 1)
        self.assertEqual(len(self.announced[0][1]), 1)

    def test_the_tile_server_is_told_of_what_a_harvest_rewrote_before_it_failed(self):
        """It was rewritten with no save, so nothing else would say so before the next harvest (#1080)."""
        from georiva.harvest import harvester

        self.harvest()
        self.upstream.items = [replace(item, updated=day(1, month=4)) for item in self.upstream.items]
        real, calls = harvester._Jurisdiction.resync, []

        def failing_on_the_second(*args, **kwargs):
            calls.append(args)
            if len(calls) == 2:
                raise RuntimeError("the database went away")
            return real(*args, **kwargs)

        with mock.patch.object(harvester._Jurisdiction, "resync", failing_on_the_second):
            self.harvest()

        assert_its_version_is_published(self, Asset.objects.latest("modified"))


class MaterializingAnnouncesTheItemTests(_Announced, MaterializeMixin, TestCase):
    def setUp(self):
        super().setUp()
        self.harvest()
        self.announced.clear()

    def materialize(self, asset_id):
        with self.captureOnCommitCallbacks(execute=True):
            return materialize(asset_id, upstream=self.upstream, writer=self.writer)

    def test_an_asset_made_local_is_announced(self):
        self.assertEqual(self.materialize(self.asset_on(4).pk), MATERIALIZED)

        self.assertEqual(self.announced, [(self.feed.collection.pk, [day(4)])])

    def test_one_that_could_not_be_had_is_not(self):
        self.upstream.unfetchable[rain_href(4)] = "upstream answered 503"

        self.assertEqual(self.materialize(self.asset_on(4).pk), UNREACHABLE)
        self.assertEqual(self.announced, [])
