from datetime import timedelta

from django.contrib.contenttypes.models import ContentType
from django.db import models
from django.db.models import Count
from django.test import TestCase
from django.utils import timezone

from georiva.core.models import Catalog
from georiva.organisations.testing import make_organisation
from georiva.sources.health import Health
from georiva.sources.models import DataFeed, FetchRun


def _make_feed(name="Test Feed", **kwargs):
    catalog = Catalog.objects.create(
        organisation=make_organisation(), name=name, slug=name.lower().replace(" ", "-"), file_format="grib2"
    )
    return DataFeed.objects.create(name=name, catalog=catalog, **kwargs)


def _ago(**kwargs):
    return timezone.now() - timedelta(**kwargs)


class HealthAnnotationTests(TestCase):
    """Seam A: DataFeed.objects.with_health() — the queryset the listing consumes."""

    def test_failed_feed_ranks_failed(self):
        _make_feed(last_run_status="failed", last_run_at=_ago(minutes=5))
        feed = DataFeed.objects.with_health().get()
        self.assertEqual(feed.health_rank, Health.FAILED.rank)

    def test_successful_but_long_past_run_is_stale(self):
        """The reason STALE is derived: a stored 'success' would read green forever."""
        _make_feed(
            last_run_status="success",
            last_run_at=_ago(days=5),
            interval_minutes=360,  # 6h → threshold 12h
        )
        feed = DataFeed.objects.with_health().get()
        self.assertEqual(feed.health_rank, Health.STALE.rank)

    def test_recent_successful_run_is_ok(self):
        _make_feed(last_run_status="success", last_run_at=_ago(minutes=10), interval_minutes=360)
        feed = DataFeed.objects.with_health().get()
        self.assertEqual(feed.health_rank, Health.OK.rank)

    def test_frequent_feed_is_not_stale_below_the_floor(self):
        """A naive 2x would call this stale at 10 min; the 30-min floor absorbs jitter."""
        _make_feed(last_run_status="success", last_run_at=_ago(minutes=20), interval_minutes=5)
        feed = DataFeed.objects.with_health().get()
        self.assertEqual(feed.health_rank, Health.OK.rank)

    def test_frequent_feed_is_stale_above_the_floor(self):
        _make_feed(last_run_status="success", last_run_at=_ago(minutes=45), interval_minutes=5)
        feed = DataFeed.objects.with_health().get()
        self.assertEqual(feed.health_rank, Health.STALE.rank)

    def test_infrequent_feed_is_stale_at_the_ceiling(self):
        """A naive 2x would hide this for 60 days; the 48h ceiling catches it."""
        _make_feed(
            last_run_status="success",
            last_run_at=_ago(days=3),
            interval_minutes=30 * 24 * 60,  # monthly
        )
        feed = DataFeed.objects.with_health().get()
        self.assertEqual(feed.health_rank, Health.STALE.rank)

    def test_inactive_feed_is_never_stale_however_old(self):
        _make_feed(is_active=False, last_run_status="success", last_run_at=_ago(days=90))
        feed = DataFeed.objects.with_health().get()
        self.assertEqual(feed.health_rank, Health.INACTIVE.rank)

    def test_inactive_feed_outranks_a_failed_run(self):
        _make_feed(is_active=False, last_run_status="failed", last_run_at=_ago(minutes=5))
        feed = DataFeed.objects.with_health().get()
        self.assertEqual(feed.health_rank, Health.INACTIVE.rank)

    def test_never_run_feed_is_new_not_stale(self):
        _make_feed(last_run_at=None, last_run_status="")
        feed = DataFeed.objects.with_health().get()
        self.assertEqual(feed.health_rank, Health.NEW.rank)

    # ── Running: a run in progress whose worker is still beating (ADR 0031 §10) ──

    def _running_run(self, feed, *, beat_minutes_ago=0):
        return FetchRun.objects.create(
            data_feed=feed, status=FetchRun.Status.RUNNING, heartbeat_at=_ago(minutes=beat_minutes_ago)
        )

    def test_a_feed_with_a_beating_run_is_running(self):
        feed = _make_feed(last_run_status="success", last_run_at=_ago(minutes=10), interval_minutes=360)
        self._running_run(feed)

        self.assertEqual(DataFeed.objects.with_health().get().health_rank, Health.RUNNING.rank)

    def test_running_outranks_overdue(self):
        """An overdue feed that has been picked up reports recovery, not waiting."""
        feed = _make_feed(last_run_status="success", last_run_at=_ago(days=5), interval_minutes=360)
        self._running_run(feed)

        self.assertEqual(DataFeed.objects.with_health().get().health_rank, Health.RUNNING.rank)

    def test_running_outranks_the_failure_it_may_mend(self):
        feed = _make_feed(last_run_status="failed", last_run_at=_ago(minutes=10))
        self._running_run(feed)

        self.assertEqual(DataFeed.objects.with_health().get().health_rank, Health.RUNNING.rank)

    def test_a_feed_running_its_first_run_is_running_not_never_run(self):
        feed = _make_feed(last_run_at=None, last_run_status="")
        self._running_run(feed)

        self.assertEqual(DataFeed.objects.with_health().get().health_rank, Health.RUNNING.rank)

    def test_a_run_whose_heartbeat_went_quiet_is_not_running(self):
        """Its worker is gone: the feed reads as it would without it — here, Overdue."""
        feed = _make_feed(last_run_status="success", last_run_at=_ago(days=5), interval_minutes=360)
        self._running_run(feed, beat_minutes_ago=10)

        self.assertEqual(DataFeed.objects.with_health().get().health_rank, Health.STALE.rank)

    def test_a_running_run_from_before_the_heartbeat_is_not_running(self):
        feed = _make_feed(last_run_status="success", last_run_at=_ago(minutes=10), interval_minutes=360)
        FetchRun.objects.create(data_feed=feed, status=FetchRun.Status.RUNNING)

        self.assertEqual(DataFeed.objects.with_health().get().health_rank, Health.OK.rank)

    def test_an_inactive_feed_running_an_operators_run_stays_inactive(self):
        feed = _make_feed(is_active=False, last_run_status="success", last_run_at=_ago(minutes=10))
        self._running_run(feed)

        self.assertEqual(DataFeed.objects.with_health().get().health_rank, Health.INACTIVE.rank)

    def test_empty_result_is_ok_when_fresh(self):
        """'empty' is a real status choice -- a run that found no data still ran."""
        _make_feed(last_run_status="empty", last_run_at=_ago(minutes=10), interval_minutes=360)
        feed = DataFeed.objects.with_health().get()
        self.assertEqual(feed.health_rank, Health.OK.rank)

    def test_partial_run_ranks_partial(self):
        _make_feed(last_run_status="partial", last_run_at=_ago(minutes=5))
        feed = DataFeed.objects.with_health().get()
        self.assertEqual(feed.health_rank, Health.PARTIAL.rank)

    def test_infrequent_feed_is_ok_below_the_ceiling(self):
        _make_feed(
            last_run_status="success",
            last_run_at=_ago(hours=36),
            interval_minutes=30 * 24 * 60,  # monthly
        )
        feed = DataFeed.objects.with_health().get()
        self.assertEqual(feed.health_rank, Health.OK.rank)


class HealthLookupTests(TestCase):
    """Seam B: the rank -> display contract the template depends on."""

    def test_from_rank_resolves_the_state(self):
        self.assertIs(Health.from_rank(Health.STALE.rank), Health.STALE)
        self.assertIs(Health.from_rank(Health.INACTIVE.rank), Health.INACTIVE)

    def test_from_rank_rejects_an_unknown_rank(self):
        with self.assertRaises(KeyError):
            Health.from_rank(999)

    def test_ranks_are_unique(self):
        """A duplicate rank silently makes from_rank ambiguous and drops a state."""
        ranks = [state.rank for state in Health]
        self.assertEqual(len(ranks), len(set(ranks)))

    def test_exactly_one_default_state(self):
        """Zero defaults breaks as_case; two makes which one wins arbitrary."""
        defaults = [state for state in Health if state.value.condition is None]
        self.assertEqual(len(defaults), 1)


class HealthOrderingTests(TestCase):
    """Seam C: the promise the whole design rests on -- broken feeds land on page 1."""

    def test_unhealthy_feeds_sort_above_healthy_ones(self):
        _make_feed(name="Zulu Healthy", last_run_status="success", last_run_at=_ago(minutes=1))
        _make_feed(name="Alpha Failed", last_run_status="failed", last_run_at=_ago(minutes=1))
        _make_feed(name="Mike Inactive", is_active=False)

        names = list(DataFeed.objects.with_health().order_by("health_rank", "name").values_list("name", flat=True))
        self.assertEqual(names, ["Alpha Failed", "Zulu Healthy", "Mike Inactive"])

    def test_ordering_beats_alphabetical_default(self):
        """Meta.ordering is ['name']; health ordering must override it, not tie-break it."""
        _make_feed(name="Aaa Healthy", last_run_status="success", last_run_at=_ago(minutes=1))
        _make_feed(name="Zzz Failed", last_run_status="failed", last_run_at=_ago(minutes=1))

        first = DataFeed.objects.with_health().order_by("health_rank", "name").first()
        self.assertEqual(first.name, "Zzz Failed")


class HealthCountTests(TestCase):
    """Seam D: per-state counts for the filter chips."""

    def test_counts_group_by_health_state(self):
        _make_feed(name="F1", last_run_status="failed", last_run_at=_ago(minutes=1))
        _make_feed(name="F2", last_run_status="failed", last_run_at=_ago(minutes=1))
        _make_feed(name="Ok1", last_run_status="success", last_run_at=_ago(minutes=1))
        _make_feed(name="Off1", is_active=False)

        counts = dict(
            DataFeed.objects.with_health()
            .values_list("health_rank")
            .annotate(n=Count("pk"))
            .values_list("health_rank", "n")
        )
        self.assertEqual(counts[Health.FAILED.rank], 2)
        self.assertEqual(counts[Health.OK.rank], 1)
        self.assertEqual(counts[Health.INACTIVE.rank], 1)


class StubPluginFeed(DataFeed):
    """A stand-in for a plugin feed (CHIRPSDataFeed et al).

    Declared here rather than importing a real plugin: plugins only load when
    dev-plugins is bind-mounted, so importing one would make this suite fail
    wherever it is not.
    """

    note = models.CharField(max_length=32, blank=True, default="")

    class Meta:
        app_label = "georivasources"


class PolymorphicHealthTests(TestCase):
    """Production feeds are always subclasses -- annotations must survive the downcast."""

    @classmethod
    def setUpClass(cls):
        # The table is built by GeoRivaTestRunner.setup_databases, before any
        # test runs and before the parallel clones are taken. The ContentType
        # row must also exist *outside* the class atomic: polymorphic resolves
        # the type per insert, and a row created inside a test would be rolled
        # back while staying in ContentType's cache.
        # Clear the cache before resolving: an earlier test that touched this
        # subclass (any DataFeed cascade does) may have created the ContentType
        # row inside its own transaction and then rolled back, leaving the cache
        # holding an id whose row is gone. A cache hit here would skip the insert
        # and every StubPluginFeed row would then violate the ctype FK.
        ContentType.objects.clear_cache()
        ContentType.objects.get_for_model(StubPluginFeed)
        super().setUpClass()

    def test_annotation_survives_the_polymorphic_downcast(self):
        catalog = Catalog.objects.create(organisation=make_organisation(), name="Sub", slug="sub", file_format="grib2")
        StubPluginFeed.objects.create(
            name="Sub Feed", catalog=catalog, last_run_status="failed", last_run_at=_ago(minutes=1)
        )

        feed = DataFeed.objects.with_health().get()

        self.assertIsInstance(feed, StubPluginFeed)  # the re-fetch really happened
        self.assertEqual(feed.health_rank, Health.FAILED.rank)  # and kept the annotation

    def test_ordering_holds_across_mixed_subclasses(self):
        """The grouped re-fetch issues one query per content type -- ordering must survive it."""
        _make_feed(name="Base Healthy", last_run_status="success", last_run_at=_ago(minutes=1))
        catalog = Catalog.objects.create(organisation=make_organisation(), name="Sub", slug="sub", file_format="grib2")
        StubPluginFeed.objects.create(
            name="Sub Failed", catalog=catalog, last_run_status="failed", last_run_at=_ago(minutes=1)
        )

        names = list(DataFeed.objects.with_health().order_by("health_rank", "name").values_list("name", flat=True))
        self.assertEqual(names, ["Sub Failed", "Base Healthy"])


class WhatTheFeedBringsInTests(TestCase):
    """Ingestion failing and Stuck (ADR 0064): the run completed, but what it
    brought did not make it in. Each says what is wrong now, so the next success clears it."""

    def setUp(self):
        from georiva.core.models import Collection
        from georiva.sources.models import DataFeedCollectionLink

        self.feed = _make_feed("Chirps", last_run_status="success", last_run_at=_ago(minutes=5))
        self.collection = Collection.objects.create(catalog=self.feed.catalog, name="Rain", slug="rain")
        DataFeedCollectionLink.objects.create(data_feed=self.feed, collection=self.collection)

    def health(self):
        return Health.from_rank(DataFeed.objects.with_health().get(pk=self.feed.pk).health_rank)

    def ingest(self, name, status, minutes_ago):
        from georiva.ingestion.models import FileIngestion

        ingestion = FileIngestion.objects.create(bucket="sources", file_path=name, status=status)
        ingestion.collections.add(self.collection)
        FileIngestion.objects.filter(pk=ingestion.pk).update(created_at=_ago(minutes=minutes_ago))

    def test_the_latest_file_failing_to_ingest_is_ingestion_failing(self):
        self.ingest("a.tif", "completed", 30)
        self.ingest("b.tif", "failed", 10)
        self.assertIs(self.health(), Health.INGESTION_FAILING)

    def test_a_later_file_ingested_clears_it(self):
        self.ingest("a.tif", "failed", 30)
        self.ingest("b.tif", "completed", 10)
        self.assertIs(self.health(), Health.OK)

    def test_another_feeds_collection_failing_is_not_this_ones(self):
        from georiva.core.models import Collection
        from georiva.sources.models import DataFeedCollectionLink

        other = _make_feed("Other", last_run_status="success", last_run_at=_ago(minutes=5))
        mine, self.collection = self.collection, Collection.objects.create(catalog=other.catalog, name="T", slug="t")
        DataFeedCollectionLink.objects.create(data_feed=other, collection=self.collection)
        self.ingest("b.tif", "failed", 10)
        self.collection = mine
        self.assertIs(self.health(), Health.OK)

    def test_a_failed_run_outranks_a_failing_ingestion(self):
        DataFeed.objects.filter(pk=self.feed.pk).update(last_run_status="failed")
        self.ingest("b.tif", "failed", 10)
        self.assertIs(self.health(), Health.FAILED)

    def test_a_stuck_model_run_is_stuck(self):
        from georiva.ingestion.models import RunIngestion

        RunIngestion.objects.create(
            collection=self.collection, reference_time=_ago(hours=12), shortfall={"cloud": {"missing": [0]}}
        )
        RunIngestion.objects.create(collection=self.collection, reference_time=_ago(hours=6))
        self.assertIs(self.health(), Health.STUCK)

    def test_the_newest_open_run_is_not_stuck(self):
        from georiva.ingestion.models import RunIngestion

        RunIngestion.objects.create(collection=self.collection, reference_time=_ago(hours=6), shortfall={"x": {}})
        self.assertIs(self.health(), Health.OK)


class CadenceTests(TestCase):
    """A feed is judged by how often its collections run, not by how often its
    schedule wakes it: a wake-up with nothing due runs nothing."""

    def _feed(self, *intervals, **kwargs):
        from georiva.core.models import Collection
        from georiva.sources.models import DataFeedCollectionLink

        feed = _make_feed(interval_minutes=360, last_run_status="success", **kwargs)
        for n, interval in enumerate(intervals):
            collection = Collection.objects.create(catalog=feed.catalog, name=f"C{n}", slug=f"c{n}")
            DataFeedCollectionLink.objects.create(data_feed=feed, collection=collection, interval_minutes=interval)
        return DataFeed.objects.with_health().with_cadence().get(pk=feed.pk)

    def test_the_cadence_is_the_shortest_collection_interval(self):
        self.assertEqual(self._feed(1440, 7200, last_run_at=_ago(hours=1)).cadence_minutes, 1440)

    def test_a_collection_with_no_interval_of_its_own_runs_at_the_feeds(self):
        self.assertEqual(self._feed(1440, None, last_run_at=_ago(hours=1)).cadence_minutes, 360)

    def test_a_feed_without_collections_runs_at_its_own_interval(self):
        self.assertEqual(self._feed(last_run_at=_ago(hours=1)).cadence_minutes, 360)

    def test_a_daily_feed_on_a_6_hour_wake_up_is_not_overdue_within_its_day(self):
        feed = self._feed(1440, 1440, last_run_at=_ago(hours=20))

        self.assertEqual(feed.health_rank, Health.OK.rank)

    def test_a_daily_feed_is_overdue_past_twice_its_day(self):
        feed = self._feed(1440, last_run_at=_ago(hours=49))

        self.assertEqual(feed.health_rank, Health.STALE.rank)


class CollectionDueTests(TestCase):
    """A collection is due half a wake-up early: its last run began a little after
    the wake-up that started it, and the wake-up one interval on must still run it."""

    def _link(self, interval, last_run_ago):
        from georiva.core.models import Collection
        from georiva.sources.models import DataFeedCollectionLink

        feed = _make_feed(interval_minutes=360, is_active=True)
        collection = Collection.objects.create(catalog=feed.catalog, name="C", slug="c")
        return DataFeedCollectionLink.objects.create(
            data_feed=feed, collection=collection, interval_minutes=interval, last_run_at=_ago(**last_run_ago)
        )

    def test_a_daily_collection_is_due_at_the_wake_up_a_day_after_it_began(self):
        # Began a few minutes after its wake-up; the next day's wake-up is a few minutes short of 24 h.
        self.assertTrue(self._link(1440, {"hours": 23, "minutes": 55}).is_due())

    def test_a_daily_collection_is_not_due_at_the_wake_up_before(self):
        self.assertFalse(self._link(1440, {"hours": 18}).is_due())

    def test_a_collection_on_the_feeds_interval_is_due_at_each_wake_up(self):
        self.assertTrue(self._link(None, {"hours": 5, "minutes": 59, "seconds": 59}).is_due())

    def test_a_collection_on_the_feeds_interval_is_not_due_between_wake_ups(self):
        self.assertFalse(self._link(None, {"hours": 2}).is_due())

    def test_a_collection_that_never_ran_is_due(self):
        from georiva.core.models import Collection
        from georiva.sources.models import DataFeedCollectionLink

        feed = _make_feed(interval_minutes=360, is_active=True)
        collection = Collection.objects.create(catalog=feed.catalog, name="C", slug="c")
        self.assertTrue(DataFeedCollectionLink.objects.create(data_feed=feed, collection=collection).is_due())
