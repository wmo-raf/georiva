"""
A harvested collection's forecast settings, which its harvest carries out (#817, ADR 0042 §14).

*Keep past forecasts* off and *Keep the latest run only* on each keep less than the feed's
window; core's own cleanup still removes nothing here. The only fake is the Upstream.
"""

from datetime import timedelta
from importlib import import_module
from unittest import mock

from django.apps import apps
from django.contrib.auth import get_user_model
from django.db import connection
from django.test import TestCase
from django.test.utils import CaptureQueriesContext
from django.urls import reverse
from django.utils import timezone

from georiva.core import retention
from georiva.core.models import Asset, Catalog, Collection, Item
from georiva.core.tasks import prune_forecast_items
from georiva.harvest import drops, harvester
from georiva.harvest.models import HarvestDrop, HarvestFeed, UpstreamShape, VariableMapping
from georiva.harvest.tasks import run_harvest
from georiva.ingestion.models import RunIngestion, RunIngestionClosed
from georiva.ingestion.run_closers import close_quiet_runs
from georiva.organisations.testing import dial_org
from georiva.sources.models import DataFeedCollectionLink, FetchRun

from .support import ASSET_HOST, HarvestFeedMixin
from .test_store_harvest import CATALOG, STORE, STORE_HOST, hours
from .test_store_runs import STEPS, StoreRunsMixin


def keep(collection, *, past=True, latest_only=False, **more):
    Collection.objects.filter(pk=collection.pk).update(
        retain_past_forecasts=past, retain_latest_run_only=latest_only, **more
    )


class _Settings(StoreRunsMixin):
    def keep(self, **settings):
        keep(self.feed.collection, **settings)

    def leads(self, run=None, variable=None):
        return [lead for of, lead in self.steps(variable) if of == (run or self.run)]

    def runs_held(self):
        return sorted({run for run, _lead in self.steps()})


class LatestRunOnlyTests(_Settings, TestCase):
    def setUp(self):
        super().setUp()
        self.keep(latest_only=True)
        self.newer = self.run + hours(6)
        self.hold_run("temperature_2m")
        self.harvest()

    def test_the_older_run_goes_in_the_harvest_that_completes_the_newer(self):
        self.hold("temperature_2m", 0, 3, run=self.newer)
        self.harvest()
        self.assertEqual(self.runs_held(), [self.run, self.newer])

        self.hold("temperature_2m", 6, run=self.newer)
        result = self.harvest()

        self.assertEqual(self.runs_held(), [self.newer])
        self.assertEqual(result.removed, STEPS)
        self.assertFalse(Item.objects.filter(reference_time=self.run).exists())

    def test_the_dropped_run_loses_its_record(self):
        self.hold_run("temperature_2m", run=self.newer)

        self.harvest()

        self.assertIsNone(self.record())
        self.assertTrue(self.record(self.newer).is_complete)

    def test_the_dropped_run_is_neither_asked_about_nor_indexed_again(self):
        self.hold_run("temperature_2m", run=self.newer)
        self.harvest()

        for recheck in (False, True):
            with self.subTest(recheck=recheck):
                self.upstream.runs_asked.clear()
                result = self.harvest(recheck=recheck)

                self.assertEqual(self.upstream.runs_asked, [{self.newer} if recheck else set()])
                self.assertEqual((result.indexed, result.removed), (0, 0))
                self.assertEqual(self.runs_held(), [self.newer])

    def test_a_run_open_again_drops_nothing_and_what_it_replaced_stays_away(self):
        self.hold_run("temperature_2m", run=self.newer)
        self.harvest()
        self.upstream.release("temperature_2m", self.newer + hours(3), run=self.newer)

        self.harvest(recheck=True)
        self.harvest()

        self.assertTrue(self.record(self.newer).is_open)
        self.assertEqual(self.runs_held(), [self.newer])
        self.assertIsNone(self.record())

    def test_an_older_run_still_here_when_the_newer_opens_again_is_kept(self):
        self.keep(latest_only=False)
        self.hold_run("temperature_2m", run=self.newer)
        self.harvest()
        self.upstream.release("temperature_2m", self.newer + hours(3), run=self.newer)
        self.keep(latest_only=True)

        self.harvest(recheck=True)

        # Complete as the harvest began, open as it ended: the end is what counts.
        self.assertTrue(self.record(self.newer).is_open)
        self.assertEqual(self.leads(), [0, 3, 6])
        self.assertTrue(self.record().is_complete)

        self.harvest()
        self.assertEqual(self.leads(), [0, 3, 6])
        self.assertEqual((self.record().is_complete, self.record().revision), (True, 0))

    def test_what_is_gone_upstream_of_such_a_run_still_goes(self):
        self.test_an_older_run_still_here_when_the_newer_opens_again_is_kept()
        self.upstream.release("temperature_2m", self.run + hours(3), run=self.run)

        self.harvest(recheck=True)

        self.assertEqual(self.leads(), [0, 6])

    def test_a_late_older_run_is_not_indexed(self):
        self.hold_run("temperature_2m", run=self.newer)
        self.harvest()
        self.hold_run("temperature_2m", run=self.run + hours(3))

        self.harvest()

        self.assertEqual(self.runs_held(), [self.newer])

    def test_unticking_it_brings_the_older_run_back(self):
        self.hold_run("temperature_2m", run=self.newer)
        self.harvest()
        self.keep(latest_only=False)

        self.harvest()

        self.assertEqual(self.runs_held(), [self.run, self.newer])
        self.assertTrue(self.record().is_complete)

    def test_unticked_while_a_harvest_runs_nothing_goes(self):
        self.hold_run("temperature_2m", run=self.newer)
        real = harvester.runs.keep_runs

        def unticking(*args, **kwargs):
            self.keep(latest_only=False)
            return real(*args, **kwargs)

        with mock.patch.object(harvester.runs, "keep_runs", unticking):
            self.harvest()

        self.assertEqual(self.runs_held(), [self.run, self.newer])

    def test_a_cancelled_harvest_drops_nothing(self):
        dial_org(self.client, self.organisation.slug)
        self.client.force_login(get_user_model().objects.create_superuser("root", "r@x.com", "pw"))
        self.hold_run("temperature_2m", run=self.newer)
        real = harvester.runs.keep_runs

        def pressing(*args, **kwargs):
            run = FetchRun.objects.get(status="running")
            self.client.post(reverse("data_feed_fetch_run_cancel", args=[self.feed.pk, run.pk]))
            return real(*args, **kwargs)

        with mock.patch.object(harvester.runs, "keep_runs", pressing):
            self.harvest()

        self.assertEqual(self.runs_held(), [self.run, self.newer])

    def test_a_harvest_that_could_not_list_drops_nothing(self):
        self.keep(latest_only=False)
        self.hold_run("temperature_2m", run=self.newer)
        self.harvest()
        self.keep(latest_only=True)
        self.upstream.store_unreachable = "connection reset"

        self.harvest()

        self.assertEqual(self.runs_held(), [self.run, self.newer])

    def test_core_removes_nothing(self):
        self.keep(latest_only=False)
        self.hold_run("temperature_2m", run=self.newer)
        self.harvest()
        self.keep(past=False, latest_only=True)

        prune_forecast_items()

        self.assertEqual(self.runs_held(), [self.run, self.newer])

    def test_an_inactive_collection_keeps_everything(self):
        self.keep(latest_only=True, is_active=False)
        self.hold_run("temperature_2m", run=self.newer)

        self.harvest()

        self.assertEqual(self.runs_held(), [self.run, self.newer])

    def test_the_rolling_window_still_removes_the_latest_run(self):
        with mock.patch("django.utils.timezone.now", return_value=self.run + timedelta(days=3, hours=1)):
            self.harvest()

        self.assertEqual(self.runs_held(), [])


class ClosedByHandTests(_Settings, TestCase):
    """Whoever closed a run, only one the harvest holds whole replaces an older one."""

    def setUp(self):
        super().setUp()
        self.keep(latest_only=True)
        self.newer = self.run + hours(6)
        self.hold("temperature_2m", 0, 3)
        self.hold("temperature_2m", 0, run=self.newer)
        self.harvest()
        self.record(self.newer).close(RunIngestion.Closer.MANUAL)

    def test_a_run_closed_by_hand_that_is_not_whole_replaces_nothing(self):
        for recheck in (False, True):
            self.harvest(recheck=recheck)

            self.assertEqual(self.leads(), [0, 3])
            self.assertIsNotNone(self.record())

    def test_the_older_run_goes_on_being_indexed_and_is_not_said_to_be_dropped(self):
        self.hold("temperature_2m", 6)

        self.harvest()

        self.assertEqual(self.leads(), [0, 3, 6])
        self.assertTrue(self.record().is_complete)
        asked = {"time": self.run + hours(9), "reference_time": self.run, "now": timezone.now()}
        self.assertFalse(retention.releases(self.feed.collection, **asked))

    def test_once_the_store_holds_it_whole_it_does(self):
        self.hold("temperature_2m", 3, 6, run=self.newer)

        self.harvest()

        self.assertEqual(self.runs_held(), [self.newer])
        self.assertEqual(self.record(self.newer).closed_by, RunIngestion.Closer.MANUAL)


class PastForecastsTests(_Settings, TestCase):
    """A run that began four hours ago: its steps at 0 and 3 hours are past, the one at 6 is to come."""

    def setUp(self):
        super().setUp()
        self.run = timezone.now().replace(minute=0, second=0, microsecond=0) - hours(4)
        self.keep(past=False)

    def harvest_later(self, n, **kwargs):
        with mock.patch("django.utils.timezone.now", return_value=self.run + hours(n)):
            return self.harvest(**kwargs)

    def test_past_steps_go_and_the_run_stays_complete(self):
        self.keep(past=True)
        self.hold_run("temperature_2m")
        self.harvest()
        self.keep(past=False)

        for recheck in (False, True):
            with self.subTest(recheck=recheck):
                self.harvest(recheck=recheck)

                record = self.record()
                self.assertEqual(self.leads(), [6])
                self.assertEqual((record.is_complete, record.revision, record.shortfall), (True, 0, {}))

    def test_a_run_whose_past_steps_went_is_still_settled(self):
        self.hold_run("temperature_2m")
        self.harvest()
        self.upstream.runs_asked.clear()

        self.harvest()

        self.assertEqual(self.upstream.runs_asked, [set()])

    def test_a_run_indexed_late_is_complete_without_its_past_steps(self):
        self.hold_run("temperature_2m")

        self.harvest()

        self.assertEqual(self.leads(), [6])
        self.assertTrue(self.record().is_complete)

    def test_the_same_run_without_a_step_to_come_is_short_of_that_one_only(self):
        # It holds a later step than the one missing, so that it has a row at all.
        self.upstream.steps_per_run = 4
        self.hold("temperature_2m", 0, 3, 9)

        self.harvest()

        record = self.record()
        self.assertTrue(record.is_open)
        self.assertEqual(record.shortfall_by_variable(), {self.temperature.pk: [hours(6)]})

    def test_a_run_wholly_past_keeps_its_closed_record_and_is_not_asked_about(self):
        self.hold_run("temperature_2m")
        self.harvest()

        self.harvest_later(8)
        self.upstream.runs_asked.clear()
        self.harvest_later(9)

        self.assertEqual(self.leads(), [])
        self.assertEqual((self.record().is_complete, self.record().revision), (True, 0))
        self.assertEqual(self.upstream.runs_asked, [set()])

    def never_whole(self):
        """The store never holds the run's last step, whose time passes too."""
        self.upstream.steps_per_run = 4
        self.hold("temperature_2m", 0, 3, 6)
        self.harvest()
        self.assertTrue(self.record().is_open)
        self.assertEqual(self.leads(), [6])

    def test_a_run_never_whole_is_not_closed_once_all_its_steps_are_past(self):
        self.never_whole()

        self.harvest_later(10)

        self.assertEqual(self.leads(), [])
        self.assertIsNone(self.record())
        self.assertFalse(RunIngestionClosed.objects.exists())

    def test_nor_asked_about_again_but_by_a_recheck(self):
        self.never_whole()
        self.harvest_later(10)
        for recheck, asked in ((False, set()), (True, {self.run}), (False, set())):
            self.upstream.runs_asked.clear()

            self.harvest_later(11, recheck=recheck)

            self.assertEqual(self.upstream.runs_asked, [asked])
            self.assertIsNone(self.record())

    def test_a_run_first_seen_when_wholly_past_is_not_asked_about_twice(self):
        self.hold_run("temperature_2m")
        self.harvest_later(8)
        self.upstream.runs_asked.clear()

        self.harvest_later(9)

        self.assertEqual(self.upstream.runs_asked, [set()])
        self.assertIsNone(self.record())

    def test_a_run_never_whole_comes_back_when_past_forecasts_are_kept(self):
        self.never_whole()
        self.harvest_later(10)
        self.keep(past=True)

        self.harvest_later(11)

        self.assertEqual(self.leads(), [0, 3, 6])
        self.assertTrue(self.record().is_open)

    def test_what_was_dropped_stays_released_until_it_is_indexed_again(self):
        self.keep(past=True)
        self.hold_run("temperature_2m")
        self.harvest()
        self.keep(past=False)
        self.harvest()
        self.keep(past=True)

        def released(lead):
            return retention.releases(
                self.feed.collection,
                time=self.run + hours(lead),
                reference_time=self.run,
                now=timezone.now(),
                variable=self.temperature,
                until=self.run + hours(lead),
            )

        self.assertEqual([released(0), released(3), released(6)], [True, True, False])
        self.upstream.release("temperature_2m", self.run, run=self.run)

        self.harvest()

        self.assertEqual(self.leads(), [3, 6])
        self.assertEqual([released(0), released(3)], [True, False])
        self.upstream.release("temperature_2m", self.run + hours(3), run=self.run)
        self.harvest(recheck=True)
        self.assertEqual([released(0), released(3)], [True, False])

    def test_ticking_it_brings_back_what_the_window_holds(self):
        self.hold_run("temperature_2m")
        self.harvest()
        self.keep(past=True)

        self.harvest()

        self.assertEqual(self.leads(), [0, 3, 6])
        self.assertEqual((self.record().is_complete, self.record().revision), (True, 0))

    def test_a_cancelled_harvest_drops_none(self):
        self.keep(past=True)
        self.hold_run("temperature_2m")
        self.harvest()
        self.keep(past=False)
        with mock.patch("georiva.sources.models.FetchRun.cancel_asked", return_value=True):
            self.harvest()

        self.assertEqual(self.leads(), [0, 3, 6])

    def test_with_both_settings_a_newer_run_replaces_what_is_left_of_the_older(self):
        self.keep(past=False, latest_only=True)
        self.hold_run("temperature_2m")
        self.harvest()
        newer = self.run + hours(3)
        self.hold_run("temperature_2m", run=newer)

        self.harvest()

        self.assertEqual((self.runs_held(), self.leads(newer)), ([newer], [3, 6]))
        self.assertIsNone(self.record())


class SeveralFeedsTests(_Settings, TestCase):
    """Two feeds fill one collection, each its own Variable. The rule is the collection's; each harvest
    removes its own rows, and only for a run it holds whole itself."""

    def setUp(self):
        super().setUp()
        catalog = Catalog.objects.create(
            organisation=self.organisation, name="Wind", slug="wind", file_format=Catalog.FileFormat.ZARR
        )
        self.other = HarvestFeed.objects.create(
            name="Wind upstream",
            catalog=catalog,
            upstream_url=CATALOG,
            upstream_collection_id="noaa-gfs-forecast-virtual",
            upstream_shape=UpstreamShape.STORE,
            store_href=STORE,
            asset_hosts=[STORE_HOST],
            **self.feed_fields,
        )
        self.wind = self.map_variable("wind_u_10m", "wind-u-10m")
        VariableMapping.objects.get(variable=self.wind).delete()
        VariableMapping.objects.create(feed=self.other, asset_key="wind_u_10m", variable=self.wind)
        DataFeedCollectionLink.objects.create(data_feed=self.other, collection=self.feed.collection)
        self.keep(latest_only=True)
        self.newer = self.run + hours(6)
        self.hold_run("temperature_2m")
        self.hold_run("wind_u_10m")
        self.harvest()
        self.harvest_other()

    def harvest_other(self):
        return harvester.harvest(self.other, upstream=self.upstream)

    def test_each_removes_its_own_rows(self):
        self.hold_run("temperature_2m", run=self.newer)
        self.hold_run("wind_u_10m", run=self.newer)

        self.harvest()

        self.assertEqual(self.leads(), [])
        self.assertEqual(self.leads(variable=self.wind), [0, 3, 6])

        self.harvest_other()
        self.assertEqual(self.leads(variable=self.wind), [])

        # The Items are the first feed's, which removes them, and the record with them, once empty.
        self.harvest()
        self.assertFalse(Item.objects.filter(reference_time=self.run).exists())
        self.assertIsNone(self.record())

    def test_a_run_whole_for_one_feed_drops_nothing_of_the_others(self):
        self.hold_run("temperature_2m", run=self.newer)
        self.hold("wind_u_10m", 0, run=self.newer)
        self.harvest()

        self.harvest_other()

        self.assertEqual(self.leads(variable=self.wind), [0, 3, 6])

    def test_nor_does_one_closed_by_hand_that_is_whole_for_the_other_only(self):
        self.hold_run("temperature_2m", run=self.newer)
        self.hold("wind_u_10m", 0, run=self.newer)
        self.harvest_other()
        self.record(self.newer).close(RunIngestion.Closer.MANUAL)

        for _again in range(2):
            self.harvest()
            self.harvest_other()

        self.assertEqual(self.leads(), [])
        self.assertEqual(self.leads(variable=self.wind), [0, 3, 6])

    def test_a_run_past_for_one_feed_only_is_still_awaited_by_the_other(self):
        self.keep(past=False)
        self.newer = timezone.now().replace(minute=0, second=0, microsecond=0) - hours(1)
        self.hold("wind_u_10m", 3, run=self.newer)
        self.harvest_other()
        ended = {"reference_time": self.newer, "ends": timezone.now() - hours(1)}
        HarvestDrop.objects.create(feed=self.feed, collection=self.feed.collection, **ended)

        self.harvest()

        self.assertEqual(self.record(self.newer).shortfall, {str(self.wind.pk): [6 * 3600]})
        self.assertEqual(drops.over_runs(self.feed.collection, [self.newer]), set())

    def test_nor_does_one_the_other_feed_closes_as_this_one_ends(self):
        self.hold("wind_u_10m", 0, run=self.newer)
        real = harvester.runs.keep_runs

        def closed_meanwhile(*args, **kwargs):
            complete = real(*args, **kwargs)
            self.record(self.newer).close(RunIngestion.Closer.STORE_HELD)
            return complete

        with mock.patch.object(harvester.runs, "keep_runs", closed_meanwhile):
            self.harvest_other()

        self.assertEqual(self.leads(variable=self.wind), [0, 3, 6])


class NotesTests(_Settings, TestCase):
    """What a harvest dropped stays known for as long as something may have been made of it."""

    def setUp(self):
        super().setUp()
        self.newer = self.run + hours(6)

        self.collection = self.feed.collection

    def released(self, run=None, lead=0):
        run = run or self.run
        asked = {"time": run + hours(lead), "reference_time": run, "now": timezone.now()}
        each = retention.releases(self.collection, variable=self.temperature, **asked)
        whole = retention.released_runs(self.collection, [run], timezone.now())
        return each, bool(whole)

    def drop_the_older(self):
        self.keep(latest_only=True)
        self.hold_run("temperature_2m")
        self.hold_run("temperature_2m", run=self.newer)
        self.harvest()
        self.assertEqual(self.runs_held(), [self.newer])
        self.keep()

    def make_an_output(self, run=None):
        run = run or self.run
        made = Collection.objects.create(
            catalog=self.feed.catalog, slug=f"made-{run:%H}", name="Made", derived_by="product:1"
        )
        return Item.objects.create(collection=made, time=run + hours(24), reference_time=run)

    def test_they_outlive_the_feed(self):
        self.drop_the_older()
        HarvestFeed.objects.filter(pk=self.feed.pk).update(catalog=None)

        HarvestFeed.objects.get(pk=self.feed.pk).delete()

        self.assertFalse(retention.is_harvested(self.collection))
        self.assertEqual(self.released(), (True, True))
        self.assertEqual(self.released(self.newer), (False, False))

    def test_and_its_link_to_the_collection(self):
        self.drop_the_older()
        DataFeedCollectionLink.objects.filter(data_feed=self.feed).delete()

        self.assertEqual(self.released(), (True, True))

    def test_a_new_feed_is_not_held_back_by_them_and_strikes_out_what_it_holds(self):
        self.drop_the_older()
        HarvestDrop.objects.update(feed=None, ends=self.run)
        HarvestDrop.objects.create(collection=self.feed.collection, reference_time=self.run, steps={"0": [0]})
        self.keep(past=True, latest_only=True)
        RunIngestion.objects.filter(reference_time=self.newer).update(status=RunIngestion.Status.OPEN)
        self.upstream.release("temperature_2m", self.newer, run=self.newer)

        self.harvest(recheck=True)

        self.assertEqual(self.leads(), [0, 3, 6])
        self.assertEqual(self.released()[0], False)

    def test_those_no_harvest_ages_out_go_once_nothing_made_of_the_run_is_left(self):
        self.drop_the_older()
        HarvestDrop.objects.update(feed=None)
        output = self.make_an_output()

        prune_forecast_items()
        self.assertEqual(self.released(), (True, True))

        output.delete()
        prune_forecast_items()
        self.assertFalse(HarvestDrop.objects.exists())

    def test_and_those_of_a_feed_unlinked(self):
        self.drop_the_older()
        DataFeedCollectionLink.objects.filter(data_feed=self.feed).delete()

        prune_forecast_items()

        self.assertFalse(HarvestDrop.objects.exists())

    def test_and_one_of_an_open_run_with_no_feed_left(self):
        self.drop_the_older()
        DataFeedCollectionLink.objects.filter(data_feed=self.feed).delete()
        HarvestDrop.objects.update(ends=self.run)
        RunIngestion.record_file(self.collection, self.run)

        prune_forecast_items()

        self.assertFalse(HarvestDrop.objects.exists())

    def test_a_feeds_own_stay_while_its_window_holds_the_run(self):
        self.drop_the_older()

        prune_forecast_items()

        self.assertEqual(self.released(), (True, True))

    def test_the_collection_takes_them_with_it(self):
        self.drop_the_older()

        self.feed.collection.delete()

        self.assertFalse(HarvestDrop.objects.exists())

    def later(self, days):
        return mock.patch("django.utils.timezone.now", return_value=self.run + timedelta(days=days, hours=1))

    def widen(self, days):
        HarvestFeed.objects.filter(pk=self.feed.pk).update(rolling_window_days=days)
        self.feed = HarvestFeed.objects.get(pk=self.feed.pk)

    def test_a_run_noted_stays_released_once_the_window_has_left_it_and_is_widened(self):
        self.drop_the_older()
        self.left_and_widened()

    def test_so_does_one_that_only_aged_out(self):
        self.hold_run("temperature_2m")
        self.harvest()
        self.left_and_widened()

    def left_and_widened(self):
        self.make_an_output()
        with self.later(4):
            self.harvest()
            prune_forecast_items()
            self.assertEqual(self.leads(), [])
            self.widen(30)

            self.assertEqual(self.released(), (True, True))
            self.assertEqual(self.released(self.run + hours(3)), (False, False))

            self.harvest()  # The store has it still: it is back, and no more dropped.
            self.assertEqual(self.leads(), [0, 3, 6])
            self.assertEqual(self.released(), (False, False))

    def test_a_note_the_window_has_left_goes_once_nothing_made_of_it_is_left(self):
        self.hold_run("temperature_2m")
        self.harvest()
        with self.later(4):
            self.harvest()
            self.assertTrue(HarvestDrop.objects.exists())

            prune_forecast_items()

        self.assertFalse(HarvestDrop.objects.exists())

    def test_a_run_back_but_for_a_step_is_no_more_replaced(self):
        from georiva.core.item_deletion import delete

        self.drop_the_older()
        self.upstream.release("temperature_2m", self.run + hours(3), run=self.run)
        self.harvest()
        self.assertEqual(self.leads(), [0, 6])

        delete(self.feed.collection, Item.objects.filter(reference_time=self.run))

        self.assertEqual(self.released(lead=0), (False, False))
        self.assertEqual(self.released(lead=3), (False, False))

    def test_nor_one_brought_back_by_another_than_a_harvest(self):
        from georiva.core.item_deletion import delete

        self.drop_the_older()
        HarvestDrop.objects.update(feed=None)
        item = Item.objects.create(collection=self.feed.collection, time=self.run, reference_time=self.run)
        Asset.objects.create(item=item, variable=self.temperature, href="kenya/a.tif", format=Asset.Format.COG)

        delete(self.feed.collection, Item.objects.filter(reference_time=self.run))

        self.assertEqual(self.released(), (False, False))


class NothingLeftToComeTests(_Settings, TestCase):
    """A run never whole whose every step is past, with a row its harvest may not remove."""

    def setUp(self):
        super().setUp()
        self.keep(past=False)
        self.upstream.steps_per_run = 4
        self.run = timezone.now().replace(minute=0, second=0, microsecond=0) - hours(20)
        self.newer = self.run + timedelta(days=1)
        self.hold("temperature_2m", 3, 6)
        self.hold("temperature_2m", 3, run=self.newer)
        self.harvest_at(-1)
        Asset.objects.filter(item__reference_time=self.run).update(href="kenya/upload.tif", format=Asset.Format.COG)
        self.harvest_at(10)

    def harvest_at(self, lead, **kwargs):
        with mock.patch("django.utils.timezone.now", return_value=self.run + hours(lead)):
            return self.harvest(**kwargs)

    def assert_over(self):
        record = self.record()
        self.assertTrue(Item.objects.filter(reference_time=self.run).exists())
        self.assertTrue(record.is_open)
        self.assertEqual(record.shortfall, {})
        self.assertFalse(record.is_stuck)
        self.assertFalse(RunIngestion.objects.filter(RunIngestion.stuck_q(), pk=record.pk).exists())
        self.assertFalse(RunIngestionClosed.objects.filter(run=record).exists())
        self.assertIsNone(RunIngestion.latest_closed(self.feed.collection))

    def test_it_is_neither_stuck_nor_complete(self):
        self.assert_over()
        for lead, recheck in ((11, False), (12, True), (13, False)):
            self.harvest_at(lead, recheck=recheck)
            self.assert_over()

    def test_nor_once_past_forecasts_are_kept_again_and_the_store_has_let_go_of_it(self):
        for lead in (3, 6):
            self.upstream.release("temperature_2m", self.run + hours(lead), run=self.run)
        self.keep(past=True)
        self.assert_over()

        for lead, recheck in ((11, False), (12, True), (13, False)):
            self.harvest_at(lead, recheck=recheck)
            self.assert_over()

    def test_nor_when_the_store_let_go_of_it_before_it_was_past(self):
        HarvestDrop.objects.all().delete()
        for lead in (3, 6):
            self.upstream.release("temperature_2m", self.run + hours(lead), run=self.run)

        self.harvest_at(11)

        self.assert_over()
        self.assertEqual(self.said_on_the_page(), [(False, True)])

    def test_the_store_still_holding_it_is_judged_as_any_run_once_past_forecasts_are_kept(self):
        self.keep(past=True)

        self.harvest_at(11)

        self.assertTrue(self.record().is_open)
        self.assertEqual(self.record().shortfall, {str(self.temperature.pk): [0, 9 * 3600]})

    def test_it_closes_once_it_is_held_whole(self):
        for lead in (0, 9):
            when = self.run + hours(lead)
            item = Item.objects.create(collection=self.feed.collection, time=when, reference_time=self.run)
            Asset.objects.create(item=item, variable=self.temperature, href=f"kenya/{lead}.tif", format="cog")

        self.harvest_at(11)

        self.assertTrue(self.record().is_complete)
        self.assertEqual(self.record().closed_by, RunIngestion.Closer.STORE_HELD)

    def test_quiet_after_a_file_does_not_close_it(self):
        RunIngestion.objects.filter(reference_time=self.run).update(last_file_at=self.run)

        close_quiet_runs(minutes=1)

        self.assert_over()

    def test_it_does_once_no_feed_is_left_to_close_it(self):
        record = self.record()
        RunIngestion.objects.filter(pk=record.pk).update(last_file_at=self.run)
        DataFeedCollectionLink.objects.filter(data_feed=self.feed).delete()

        close_quiet_runs(minutes=1)

        record.refresh_from_db()
        self.assertTrue(record.is_complete)

    def test_nor_is_one_no_harvest_judged_kept_from_closing(self):
        """Uploaded after the harvest had seen every step of it pass."""
        RunIngestion.objects.filter(reference_time=self.run).delete()
        RunIngestion.record_file(self.feed.collection, self.run, completed_at=self.run)

        close_quiet_runs(minutes=1)

        self.assertTrue(self.record().is_complete)

    def said_on_the_page(self):
        from georiva.pages.datasets.runs import listed_run

        choices = listed_run(self.feed.collection, "").choices
        return [(c.in_progress, c.incomplete) for c in choices if c.reference_time == self.run]

    def test_the_dataset_page_does_not_say_it_is_in_progress(self):
        self.assertEqual(self.said_on_the_page(), [(False, True)])
        self.keep(past=True)
        self.assertEqual(self.said_on_the_page(), [(False, True)])

    def test_its_own_page_says_nothing_more_of_it_is_awaited(self):
        dial_org(self.client, self.feed.catalog.organisation.slug)
        self.client.force_login(get_user_model().objects.create_superuser("over", "o@x.org", "x"))

        page = self.client.get(reverse("run_ingestion_detail", args=[self.record().pk]))

        self.assertContains(page, "nothing more of it is awaited")
        self.assertNotContains(page, "Why this run is open")


class ItemsFeedTests(HarvestFeedMixin, TestCase):
    """A feed of COGs has no runs. Its settings act where its collection is a forecast: on valid time."""

    def setUp(self):
        super().setUp()
        self.map_variable("rainfall")
        self.today = timezone.now().replace(minute=0, second=0, microsecond=0)
        for n in (-2, -1, 1, 2):
            self.upstream.add_item(self.today + timedelta(days=n), {"rainfall": f"{ASSET_HOST}/{n}.tif"})
        self.collection = self.feed.collection

    def days(self):
        times = Item.objects.values_list("time", flat=True)
        return sorted(round((when - self.today) / timedelta(days=1)) for when in times)

    def test_past_items_go_and_are_not_indexed_again(self):
        keep(self.collection, is_forecast=True)
        self.harvest()
        self.assertEqual(self.days(), [-2, -1, 1, 2])
        keep(self.collection, past=False)

        self.assertEqual(self.harvest().removed, 2)
        self.assertEqual(self.harvest().indexed, 0)

        self.assertEqual(self.days(), [1, 2])

    def test_stac_hides_what_the_next_harvest_removes(self):
        dial_org(self.client, self.feed.catalog.organisation.slug)
        keep(self.collection, is_forecast=True, visibility=Collection.Visibility.PUBLIC)
        self.harvest()
        listing = reverse("stac:items", args=["chirps", "chirps-daily", "rain"])
        self.assertEqual(len(self.client.get(listing).json()["features"]), 4)

        keep(self.collection, past=False)

        self.assertEqual(len(self.client.get(listing).json()["features"]), 2)

    def test_they_come_back_once_past_forecasts_are_kept(self):
        keep(self.collection, past=False, is_forecast=True)
        self.harvest()
        self.assertEqual(self.days(), [1, 2])
        keep(self.collection)

        self.harvest()

        self.assertEqual(self.days(), [-2, -1, 1, 2])

    def test_a_collection_that_is_no_forecast_keeps_everything(self):
        keep(self.collection, past=False, latest_only=True)

        self.harvest()
        self.harvest()

        self.assertEqual(self.days(), [-2, -1, 1, 2])

    def test_the_latest_run_setting_drops_nothing_of_items_with_no_run(self):
        keep(self.collection, latest_only=True, is_forecast=True)
        self.harvest()
        run, _ = RunIngestion.record_file(self.collection, self.today)
        Item.objects.create(collection=self.collection, time=self.today + hours(6), reference_time=self.today)
        run.close(RunIngestion.Closer.MANUAL)

        self.assertEqual(self.harvest().removed, 0)

    def test_a_local_copy_and_a_row_not_the_feeds_stay(self):
        keep(self.collection, is_forecast=True)
        self.harvest()
        copied, foreign = Asset.objects.order_by("item__time")[:2]
        Asset.objects.filter(pk=copied.pk).update(href="kenya/chirps/chirps-daily/rain/copied.tif")
        Asset.objects.filter(pk=foreign.pk).update(harvested_by=None)
        keep(self.collection, past=False)

        self.assertEqual(self.harvest().removed, 0)
        prune_forecast_items()

        self.assertEqual(self.days(), [-2, -1, 1, 2])


class WhoIsAskedTests(_Settings, TestCase):
    """What the settings drop is one question; whether core is to delete it is another."""

    def test_the_settings_answer_for_a_harvested_collection_and_core_leaves_it_alone(self):
        self.keep(past=False)
        collection = self.feed.collection

        self.assertTrue(retention.is_pruned(collection))
        self.assertTrue(retention.prunes_past(collection))
        self.assertFalse(retention.is_prunable(collection))
        self.assertNotIn(collection, retention.prunable_collections())

    def test_a_missing_step_was_dropped_but_a_file_of_the_collection_is_not_retired(self):
        self.keep(past=False)
        self.hold("temperature_2m", 0, 30)
        self.keep(past=True)
        self.harvest()
        self.keep(past=False)
        self.harvest()
        past = self.run
        asked = {"reference_time": self.run, "now": timezone.now()}

        self.assertTrue(retention.releases(self.feed.collection, time=past, **asked))
        self.assertFalse(retention.retires(self.feed.collection, valid_time_end=past, **asked))

    def test_the_runs_dropped_are_told_in_a_fixed_number_of_queries(self):
        self.keep(latest_only=True)
        runs = [self.run + hours(n) for n in (0, 6, 12)]
        for run in runs:
            self.hold_run("temperature_2m", run=run)
        self.harvest()
        collection = Collection.objects.get(pk=self.feed.collection.pk)

        with CaptureQueriesContext(connection) as one:
            retention.released_runs(collection, runs[:1], timezone.now())
        with self.assertNumQueries(len(one)):
            never_harvested = self.run + hours(3)
            released = retention.released_runs(collection, [*runs, never_harvested], timezone.now())
        self.assertEqual(released, set(runs[:2]))

    def test_a_feed_deleted_leaves_its_forecast_as_it_is_with_past_forecasts_kept(self):
        """Core takes over then, by the same settings."""
        self.hold_run("temperature_2m")
        self.harvest()
        collection = self.feed.collection
        # By hand: deleting it in the admin deletes its catalog and all its data.
        DataFeedCollectionLink.objects.filter(data_feed=self.feed).delete()
        self.assertFalse(retention.is_harvested(collection))

        prune_forecast_items()

        self.assertEqual(Item.objects.filter(collection=collection).count(), STEPS)


class StartsWithPastForecastsKeptTests(_Settings, TestCase):
    def test_a_newly_harvested_forecast(self):
        self.assertTrue(self.feed.collection.is_forecast)
        self.assertTrue(self.feed.collection.retain_past_forecasts)
        self.assertFalse(self.feed.collection.retain_latest_run_only)

    def test_a_forecast_already_there_that_a_feed_is_given(self):
        catalog = Catalog.objects.create(
            organisation=self.organisation, name="Rain", slug="rain", file_format=Catalog.FileFormat.GEOTIFF
        )
        there = Collection.objects.create(catalog=catalog, slug="rain", name="Rain", is_forecast=True)
        feed = HarvestFeed.objects.create(
            name="Rain", catalog=catalog, upstream_url=CATALOG, upstream_collection_id="rain"
        )

        self.assertEqual(feed.ensure_collection(), there)
        there.refresh_from_db()
        self.assertTrue(there.retain_past_forecasts)

    def test_a_choice_made_since_stands_when_the_feed_is_saved(self):
        self.keep(past=False)

        self.feed.save()
        self.feed.ensure_collection()

        self.assertFalse(Collection.objects.get(pk=self.feed.collection.pk).retain_past_forecasts)

    def test_the_upgrade_keeps_them_in_every_harvested_collection_and_changes_nothing_else(self):
        self.keep(past=False, latest_only=True)
        elsewhere = Collection.objects.create(
            catalog=self.feed.catalog, slug="own", name="Own", is_forecast=True, retain_past_forecasts=False
        )

        import_module("georiva.harvest.migrations.0014_keep_past_forecasts_harvested").keep_past_forecasts(apps, None)

        harvested = Collection.objects.get(pk=self.feed.collection.pk)
        elsewhere.refresh_from_db()
        self.assertEqual((harvested.retain_past_forecasts, harvested.retain_latest_run_only), (True, True))
        self.assertFalse(elsewhere.retain_past_forecasts)


class ScheduledHarvestTests(_Settings, TestCase):
    def test_a_scheduled_harvest_carries_them_out_too(self):
        self.keep(latest_only=True)
        self.hold_run("temperature_2m")
        self.harvest()
        self.hold_run("temperature_2m", run=self.run + hours(6))

        with mock.patch.object(HarvestFeed, "upstream_client", return_value=self.upstream):
            run_harvest(self.feed.pk)

        self.assertEqual(self.runs_held(), [self.run + hours(6)])
