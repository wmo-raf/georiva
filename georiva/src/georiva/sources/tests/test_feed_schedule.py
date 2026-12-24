"""A feed's schedule (its beat `PeriodicTask`) follows the feed: what it is changed to while
one of its runs is under way, and out with it when it is deleted (#1076).

Each is checked for a pull feed and for a harvest feed, a species with a table of its own.
"""

from datetime import timedelta
from importlib import import_module

from django.apps import apps
from django.test import TestCase
from django.test.utils import isolate_apps
from django.utils import timezone
from django_celery_beat.models import IntervalSchedule, PeriodicTask

from georiva.core.models import Catalog, Collection
from georiva.harvest.models import HarvestFeed
from georiva.organisations.testing import make_organisation
from georiva.sources.acquisition_recovery import sweep_stale_fetch_runs
from georiva.sources.fetch_run_spine import RunResult, run_tracked
from georiva.sources.models import DataFeed, DataFeedCollectionLink, FetchRun


def _name(pk):
    return f"georiva.sources.tasks.run_data_feed_loader:{pk}"


class FeedScheduleTestCase(TestCase):
    def feed(self, slug="rain", model=DataFeed, **fields):
        catalog = Catalog.objects.create(
            organisation=make_organisation(), name=slug.title(), slug=slug, file_format="grib2"
        )
        if model is HarvestFeed:
            fields |= {
                "upstream_url": "https://stac.upstream.example/catalog.json",
                "upstream_collection_id": "rain",
            }
        feed = model.objects.create(name=slug.title(), catalog=catalog, interval_minutes=360, **fields)
        collection = Collection.objects.create(name="Daily", slug="daily", catalog=catalog)
        DataFeedCollectionLink.objects.create(data_feed=feed, collection=collection)
        return feed

    def schedule(self, feed):
        task = PeriodicTask.objects.select_related("interval").get(name=_name(feed.pk))
        return task.interval.every, task.enabled

    def species(self):
        return [self.feed(slug=model.__name__.lower(), model=model) for model in (DataFeed, HarvestFeed)]


class ChangedDuringARunTests(FeedScheduleTestCase):
    def test_a_finishing_run_keeps_the_interval_the_feed_was_given_meanwhile(self):
        for feed in self.species():
            with self.subTest(species=type(feed).__name__):

                def change_the_interval(fetch_run, feed=feed):
                    edited = DataFeed.objects.get(pk=feed.pk)
                    edited.interval_minutes = 30
                    edited.save()

                self.run_feed(feed, change_the_interval)

                self.assertEqual(self.schedule(feed), (30, True))

    def test_a_finishing_run_leaves_a_feed_switched_off_meanwhile_off(self):
        for feed in self.species():
            with self.subTest(species=type(feed).__name__):

                def switch_off(fetch_run, feed=feed):
                    edited = DataFeed.objects.get(pk=feed.pk)
                    edited.is_active = False
                    edited.save()

                self.run_feed(feed, switch_off)

                self.assertEqual(self.schedule(feed), (360, False))

    def test_runs_that_overlap_are_both_counted(self):
        for feed in self.species():
            with self.subTest(species=type(feed).__name__):
                other = DataFeed.objects.get(pk=feed.pk)

                self.run_feed(feed, lambda fetch_run, other=other: self.run_feed(other))

                stored = DataFeed.objects.get(pk=feed.pk)
                self.assertEqual((stored.total_runs, stored.last_run_status), (2, "success"))
                self.assertEqual(feed.total_runs, 2)

    def test_a_run_ends_though_its_feed_was_deleted_meanwhile(self):
        for feed in self.species():
            with self.subTest(species=type(feed).__name__):
                result = self.run_feed(feed, lambda fetch_run, pk=feed.pk: DataFeed.objects.get(pk=pk).delete())

                self.assertTrue(result.success)
                self.assertFalse(PeriodicTask.objects.filter(name=_name(feed.pk)).exists())

    def test_sweeping_a_dead_run_keeps_the_interval_the_feed_was_given_meanwhile(self):
        feed = self.feed()
        dead = FetchRun.objects.create(data_feed=feed, status=FetchRun.Status.RUNNING)
        FetchRun.objects.filter(pk=dead.pk).update(started_at=timezone.now() - timedelta(days=2))
        PeriodicTask.objects.filter(name=_name(feed.pk)).update(enabled=False)

        sweep_stale_fetch_runs(resume=False)

        # Untouched: the sweep records the run on the feed, and has no say in the schedule.
        self.assertEqual(self.schedule(feed), (360, False))
        self.assertEqual(DataFeed.objects.get(pk=feed.pk).last_run_status, "failed")

    def run_feed(self, feed, walk=lambda fetch_run: None):
        collection = feed.filled_collections().first()
        return run_tracked(walk, result=RunResult(), data_feed=feed, collection=collection)


class PluginLinkTests(FeedScheduleTestCase):
    @isolate_apps()
    def test_the_schedule_follows_a_plugins_own_kind_of_link(self):
        class PluginLink(DataFeedCollectionLink):
            class Meta:
                proxy = True
                app_label = "georivasources"

        feed = self.feed()
        collection = Collection.objects.create(name="Hourly", slug="hourly", catalog=feed.catalog)

        PluginLink(data_feed=feed, collection=collection, interval_minutes=30).save()

        self.assertEqual(self.schedule(feed), (30, True))


class DeletedFeedTests(FeedScheduleTestCase):
    def assertGone(self, feed_pk):
        self.assertFalse(DataFeed.objects.filter(pk=feed_pk).exists())
        self.assertFalse(PeriodicTask.objects.filter(name=_name(feed_pk)).exists())

    def test_a_deleted_feeds_schedule_goes_with_it(self):
        kept = self.feed(slug="kept")
        for feed in self.species():
            with self.subTest(species=type(feed).__name__):
                pk = feed.pk
                feed.delete()
                self.assertGone(pk)
        self.assertEqual(self.schedule(kept), (360, True))

    def test_so_it_does_when_deleted_through_the_base_row(self):
        """As when the feed's plugin is no longer installed."""
        for feed in self.species():
            with self.subTest(species=type(feed).__name__):
                pk = feed.pk
                DataFeed.objects.non_polymorphic().get(pk=pk).delete()
                self.assertGone(pk)

    def test_so_it_does_when_deleted_by_a_queryset(self):
        for feed in self.species():
            with self.subTest(species=type(feed).__name__):
                pk = feed.pk
                type(feed).objects.filter(pk=pk).delete()
                self.assertGone(pk)


class OrphanedScheduleTests(FeedScheduleTestCase):
    """Schedules left behind by feeds deleted before they took theirs with them."""

    def remove_orphans(self):
        import_module("georiva.sources.migrations.0028_remove_deleted_feeds_schedules").remove_orphans(apps, None)

    def test_the_schedules_of_feeds_that_are_gone_are_removed_and_no_others(self):
        pull, harvest = self.feed(), self.feed(slug="harvest", model=HarvestFeed)
        every = IntervalSchedule.objects.create(every=6, period=IntervalSchedule.HOURS)
        gone = harvest.pk + 1000
        PeriodicTask.objects.create(name=_name(gone), task="georiva.harvest.tasks.run_harvest", interval=every)
        PeriodicTask.objects.create(name=_name("not-a-feed"), task="x", interval=every)
        PeriodicTask.objects.create(name="keep me", task="x", interval=every)

        self.remove_orphans()

        names = PeriodicTask.objects.values_list("name", flat=True)
        self.assertNotIn(_name(gone), names)
        for kept in (_name(pull.pk), _name(harvest.pk), _name("not-a-feed"), "keep me"):
            self.assertIn(kept, names)

    def test_a_running_beat_is_told_to_load_its_schedule_again(self):
        from django_celery_beat.models import PeriodicTasks

        every = IntervalSchedule.objects.create(every=6, period=IntervalSchedule.HOURS)
        PeriodicTask.objects.create(name=_name(1_000_000), task="x", interval=every)
        PeriodicTasks.objects.update(last_update=timezone.now() - timedelta(days=1))
        before = PeriodicTasks.last_change()

        self.remove_orphans()

        self.assertGreater(PeriodicTasks.last_change(), before)
