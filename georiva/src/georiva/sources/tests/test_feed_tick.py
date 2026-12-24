"""
A feed tick yields the ingestion queue between its collections (#1036).

`georiva-ingestion` runs one pool process, so a task on it delays every file
behind it. A tick that fetched all of a feed's collections in one task kept the
extraction of everything it fetched waiting until the last collection was done.
The tick now runs one due collection per task: each task enqueues the next at the
back of the queue, behind the extractions its own fetch set off.
"""

from unittest.mock import MagicMock, patch

from django.test import TestCase
from django.utils import timezone

from georiva.core.models import Catalog, Collection
from georiva.events.testing import event_context
from georiva.organisations.testing import make_organisation
from georiva.sources.fetch.base import FetchResult, FileRequest
from georiva.sources.loader import Loader
from georiva.sources.models import DataFeed, DataFeedCollectionLink, FetchRun
from georiva.sources.tasks import continue_data_feed_tick, run_data_feed_loader


def ok(request):
    return FetchResult(request=request, success=True, status="complete", bytes_transferred=10)


class FeedTickYieldsTests(TestCase):
    def setUp(self):
        catalog = Catalog.objects.create(
            organisation=make_organisation(), name="Test", slug="test", file_format="grib2"
        )
        self.feed = DataFeed.objects.create(name="Feed", catalog=catalog, is_active=True)
        self.links = [
            DataFeedCollectionLink.objects.create(
                data_feed=self.feed,
                collection=Collection.objects.create(name=name, slug=name.lower(), catalog=catalog),
                definition_key=name.lower(),
            )
            for name in ("First", "Second", "Third")
        ]
        self.first, self.second, self.third = self.links

        self.plan = lambda collection: [
            FileRequest(identifier=f"{collection.slug}-f", filename=f"{collection.slug}.grib")
        ]

        def get_loader(feed, collection=None):
            source = MagicMock()
            source.name = "test"
            source.generate_requests_for_collection.side_effect = self.plan
            loader = Loader(data_source=source, collection=collection, data_feed=feed)
            loader._already_exists = lambda request: False
            loader._find_existing_catalog_path = lambda request: None
            loader._fetch_and_store = ok
            loader._cleanup_temp = lambda: None
            loader.fetch_strategy = MagicMock()
            return loader

        patcher = patch.object(DataFeed, "get_loader", autospec=True, side_effect=get_loader)
        patcher.start()
        self.addCleanup(patcher.stop)

        delay = patch.object(continue_data_feed_tick, "delay")
        self.enqueued = delay.start()
        self.addCleanup(delay.stop)

    def _continue(self, link_ids, source_down=None):
        # Enqueued from inside the tick, the continuation carries its chain.
        with event_context():
            continue_data_feed_tick(self.feed.pk, link_ids, source_down)

    def _fetched(self):
        return [run.collection.slug for run in FetchRun.objects.order_by("id")]

    def test_a_tick_runs_one_collection_and_enqueues_the_rest(self):
        run_data_feed_loader(self.feed.pk)

        self.assertEqual(self._fetched(), ["first"])
        self.enqueued.assert_called_once_with(self.feed.pk, [self.second.pk, self.third.pk], None)

    def test_a_source_that_fails_as_its_plan_is_read_is_not_asked_again_by_the_tick(self):
        """A plan written as a generator raises only once it is read (#1076)."""

        def plan(collection):
            raise OSError("no route to host")
            yield

        self.plan = plan

        run_data_feed_loader(self.feed.pk)

        self.assertEqual(FetchRun.objects.get().error_message, "Stopped: OSError: no route to host")
        self.enqueued.assert_called_once_with(self.feed.pk, [self.second.pk, self.third.pk], "First")

    def test_the_continuation_runs_the_next_collection_and_enqueues_what_is_left(self):
        self._continue([self.second.pk, self.third.pk])

        self.assertEqual(self._fetched(), ["second"])
        self.enqueued.assert_called_once_with(self.feed.pk, [self.third.pk], None)

    def test_the_last_collection_enqueues_nothing(self):
        self._continue([self.third.pk])

        self.assertEqual(self._fetched(), ["third"])
        self.enqueued.assert_not_called()

    def test_a_collection_not_due_is_passed_over_in_the_same_task(self):
        DataFeedCollectionLink.objects.filter(pk=self.first.pk).update(last_run_at=timezone.now())

        run_data_feed_loader(self.feed.pk)

        self.assertEqual(self._fetched(), ["second"])
        self.enqueued.assert_called_once_with(self.feed.pk, [self.third.pk], None)

    def test_a_collection_run_since_the_tick_began_is_not_run_again(self):
        # Another tick reached it first: it is no longer due when this one gets there.
        DataFeedCollectionLink.objects.filter(pk=self.second.pk).update(last_run_at=timezone.now())

        self._continue([self.second.pk, self.third.pk])

        self.assertEqual(self._fetched(), ["third"])
        self.enqueued.assert_not_called()

    def test_a_collection_unlinked_since_the_tick_began_is_passed_over(self):
        self.second.delete()

        self._continue([self.second.pk, self.third.pk])

        self.assertEqual(self._fetched(), ["third"])

    def test_a_feed_switched_off_since_the_tick_began_runs_nothing_more(self):
        DataFeed.objects.filter(pk=self.feed.pk).update(is_active=False)

        self._continue([self.second.pk, self.third.pk])

        self.assertEqual(self._fetched(), [])
        self.enqueued.assert_not_called()

    def test_a_feed_deleted_since_the_tick_began_runs_nothing_more(self):
        feed_pk = self.feed.pk
        self.feed.delete()

        with event_context():
            continue_data_feed_tick(feed_pk, [self.second.pk, self.third.pk], None)

        self.enqueued.assert_not_called()

    def test_a_feed_whose_catalog_was_deleted_runs_nothing_and_says_so(self):
        # Deleted from the Catalogs index: the feed stays, and its schedule goes on firing.
        self.feed.catalog.delete()

        with self.assertLogs("georiva.sources.feed_tick", "WARNING") as logs:
            self.assertIsNone(run_data_feed_loader(self.feed.pk))

        self.assertIn("has no catalog", logs.output[0])
        self.assertEqual(self._fetched(), [])

    def test_the_continuation_carries_which_collection_found_the_source_down(self):
        self._continue([self.second.pk, self.third.pk], "First")

        run = FetchRun.objects.get()
        self.assertEqual(run.status, FetchRun.Status.FAILED)
        self.assertEqual(run.error_message, "not attempted: source unavailable — aborted in First")
        self.enqueued.assert_called_once_with(self.feed.pk, [self.third.pk], "First")
