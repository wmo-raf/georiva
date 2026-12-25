"""
A store harvest opens and closes model runs (ADR 0026, ADR 0044 §6).

A harvest writes no `FileIngestion`, so it keeps the run record itself: a run
opens on its first Held step, closes once the store holds every step it expects
of it for every mapped Variable, and is not asked about again once closed —
until an operator's own run re-checks the whole window.
"""

from datetime import timedelta
from unittest import mock

import zarr
from django.test import TestCase
from django.urls import reverse

from georiva.core.models import Asset, Collection, Item, Variable
from georiva.core.time_statistic import Declared
from georiva.harvest.models import HarvestFeed, VariableMapping
from georiva.harvest.upstream import read_held_steps
from georiva.ingestion.models import RunIngestion
from georiva.ingestion.run_closers import close_quiet_runs
from georiva.organisations.testing import dial_org

from .test_store_harvest import RUN_STEP_GRID, WHOLE_FIELD, StoreFeedMixin, hours
from .test_store_steps import GRID, StoreFixture

#: How many steps the fake store expects of a run, in the tests below.
STEPS = 3


class StoreRunsMixin(StoreFeedMixin):
    def setUp(self):
        super().setUp()
        self.upstream.steps_per_run = STEPS

    def hold_run(self, path, run=None):
        """Every step the store expects of `run`, held for `path`."""
        self.hold(path, *(3 * n for n in range(STEPS)), run=run)

    def record(self, run=None):
        return RunIngestion.objects.filter(collection=self.feed.collection, reference_time=run or self.run).first()


class StoreRunRecordTests(StoreRunsMixin, TestCase):
    def test_a_run_opens_on_its_first_held_step(self):
        self.hold("temperature_2m", 0)

        self.harvest()

        record = self.record()
        self.assertEqual(record.status, RunIngestion.Status.OPEN)
        self.assertEqual((record.file_count, record.expected_file_count), (1, STEPS))

    def test_a_run_the_store_holds_no_step_of_has_no_record(self):
        self.harvest()

        self.assertFalse(RunIngestion.objects.exists())

    def test_a_run_whose_every_expected_step_is_held_closes_on_the_new_signal(self):
        self.hold_run("temperature_2m")

        self.harvest()

        record = self.record()
        self.assertEqual(record.status, RunIngestion.Status.CLOSED)
        self.assertEqual(record.closed_by, RunIngestion.Closer.STORE_HELD)
        self.assertEqual(record.revision, 0)

    def test_steps_arriving_out_of_order_close_the_run_once_the_last_lands(self):
        self.hold("temperature_2m", 0, 6)
        self.harvest()
        self.assertTrue(self.record().is_open)

        self.hold("temperature_2m", 3)
        self.harvest()

        self.assertTrue(self.record().is_complete)

    def test_the_stores_own_expectation_of_a_run_bounds_it(self):
        later = self.run + hours(6)
        self.upstream.expected_steps[later] = 1
        self.hold("temperature_2m", 0, run=later)

        self.harvest()

        self.assertTrue(self.record(later).is_complete)
        self.assertEqual(self.record(later).expected_file_count, 1)

    def test_a_run_complete_for_one_mapped_variable_and_not_another_stays_open(self):
        self.map_variable("wind_u_10m", "wind-u-10m")
        self.hold_run("temperature_2m")
        self.hold("wind_u_10m", 0, 3)

        self.harvest()

        self.assertTrue(self.record().is_open)

        self.hold("wind_u_10m", 6)
        self.harvest()

        self.assertTrue(self.record().is_complete)

    def test_the_quiet_period_does_not_close_a_run_with_holes(self):
        self.hold("temperature_2m", 0)
        self.harvest()

        with mock.patch("django.utils.timezone.now", return_value=self.run + timedelta(hours=12)):
            close_quiet_runs(minutes=1)

        self.assertTrue(self.record().is_open)

    def test_a_run_aged_out_of_the_window_has_no_record_left(self):
        newer = self.run + hours(12)
        self.hold_run("temperature_2m")
        self.hold("temperature_2m", 0, run=newer)
        self.harvest()

        with mock.patch("django.utils.timezone.now", return_value=self.run + timedelta(days=3, hours=1)):
            self.harvest()

        self.assertIsNone(self.record())
        self.assertIsNotNone(self.record(newer))

    def test_the_shortfall_of_a_run_closed_by_hand_is_kept_up_to_date(self):
        self.hold("temperature_2m", 0)
        self.harvest()
        self.record().close(RunIngestion.Closer.MANUAL)
        short = str(VariableMapping.objects.get().variable_id)
        self.assertEqual(self.record().shortfall, {short: [10800, 21600]})

        self.hold("temperature_2m", 3)
        self.harvest()
        self.assertEqual(self.record().shortfall, {short: [21600]})

        self.hold("temperature_2m", 6)
        self.harvest()
        self.assertEqual((self.record().shortfall, self.record().closed_by), ({}, RunIngestion.Closer.MANUAL))

    def test_nor_is_one_filled_by_another_than_the_store_said_to_be_short(self):
        self.hold("temperature_2m", 0, 3)
        self.harvest()
        self.record().close(RunIngestion.Closer.MANUAL)
        when = self.run + hours(6)
        item = Item.objects.create(collection=self.feed.collection, time=when, reference_time=self.run)
        variable = VariableMapping.objects.get().variable
        Asset.objects.create(item=item, variable=variable, href="kenya/a.tif", format=Asset.Format.COG)

        self.harvest()

        self.assertEqual(self.record().shortfall, {})

    def test_steps_it_never_had_stay_in_it_once_they_are_past(self):
        self.hold("temperature_2m", 0)
        self.harvest()
        self.record().close(RunIngestion.Closer.MANUAL)
        Collection.objects.filter(pk=self.feed.collection.pk).update(retain_past_forecasts=False)

        with mock.patch("django.utils.timezone.now", return_value=self.run + hours(5)):
            self.harvest()

        self.assertEqual(list(self.record().shortfall.values()), [[10800, 21600]])

    def test_a_run_an_operator_closed_stays_closed(self):
        self.hold("temperature_2m", 0)
        self.harvest()
        self.record().close(RunIngestion.Closer.MANUAL)

        self.harvest()

        record = self.record()
        self.assertEqual((record.closed_by, record.revision), (RunIngestion.Closer.MANUAL, 0))

    def test_a_failed_harvest_leaves_the_run_records_as_they_were(self):
        self.hold("temperature_2m", 0)
        self.harvest()
        self.upstream.store_unreachable = "connection reset"

        with mock.patch("django.utils.timezone.now", return_value=self.run + timedelta(days=4)):
            self.harvest()

        self.assertTrue(self.record().is_open)


class ClosedRunNotAskedTests(StoreRunsMixin, TestCase):
    def test_a_harvest_does_not_ask_the_store_about_a_closed_run(self):
        newer = self.run + hours(6)
        self.hold_run("temperature_2m")
        self.hold("temperature_2m", 0, run=newer)
        self.harvest()

        self.harvest()

        self.assertEqual(self.upstream.runs_asked[-1], {newer})

    def test_the_rows_of_a_closed_run_are_kept_though_it_was_not_asked(self):
        self.hold_run("temperature_2m")
        self.harvest()

        result = self.harvest()

        self.assertEqual(result.removed, 0)
        self.assertEqual(Item.objects.filter(reference_time=self.run).count(), STEPS)

    def test_a_closed_run_is_still_aged_out_of_the_window(self):
        self.hold_run("temperature_2m")
        self.harvest()

        with mock.patch("django.utils.timezone.now", return_value=self.run + timedelta(days=4)):
            self.harvest()

        self.assertFalse(Item.objects.exists())
        self.assertIsNone(self.record())

    def test_a_step_gone_from_a_closed_run_is_not_found_by_a_scheduled_harvest(self):
        self.hold_run("temperature_2m")
        self.harvest()
        self.upstream.release("temperature_2m", self.run + hours(3), run=self.run)

        self.harvest()

        self.assertTrue(self.record().is_complete)

    def test_a_full_recheck_reopens_a_closed_run_a_step_has_gone_from(self):
        self.hold_run("temperature_2m")
        self.harvest()
        self.upstream.release("temperature_2m", self.run + hours(3), run=self.run)

        self.harvest(recheck=True)

        record = self.record()
        self.assertTrue(record.is_open)
        self.assertEqual(record.revision, 1)
        self.assertEqual(record.file_count, STEPS - 1)
        self.assertFalse(Item.objects.filter(time=self.run + hours(3)).exists())

    def test_a_reopened_run_closes_again_once_the_store_holds_it_whole(self):
        self.hold_run("temperature_2m")
        self.harvest()
        self.upstream.release("temperature_2m", self.run + hours(3), run=self.run)
        self.harvest(recheck=True)

        self.hold("temperature_2m", 3)
        self.harvest()

        record = self.record()
        self.assertTrue(record.is_complete)
        self.assertEqual(record.revision, 1)

    def test_run_now_rechecks_the_whole_window(self):
        self.hold_run("temperature_2m")
        self.harvest()

        with mock.patch.object(HarvestFeed, "upstream_client", return_value=self.upstream):
            self.feed.run_now(async_run=False)

        self.assertEqual(self.upstream.runs_asked[-1], {self.run})


class WidenedMappingTests(StoreRunsMixin, TestCase):
    def test_a_newly_mapped_variable_is_completed_for_closed_runs_on_the_next_harvest(self):
        self.hold_run("temperature_2m")
        self.hold_run("wind_u_10m")
        self.harvest()
        self.assertTrue(self.record().is_complete)

        wind = self.map_variable("wind_u_10m", "wind-u-10m")
        self.harvest()

        self.assertEqual(self.steps(wind), [(self.run, 3 * n) for n in range(STEPS)])
        record = self.record()
        self.assertTrue(record.is_complete)
        self.assertEqual(record.revision, 0)

    def test_a_closed_run_the_new_variable_is_not_whole_for_reopens(self):
        self.hold_run("temperature_2m")
        self.hold("wind_u_10m", 0)
        self.harvest()

        self.map_variable("wind_u_10m", "wind-u-10m")
        self.harvest()

        record = self.record()
        self.assertTrue(record.is_open)
        self.assertEqual(record.revision, 1)


class StoreRunApiTests(StoreRunsMixin, TestCase):
    def setUp(self):
        super().setUp()
        dial_org(self.client, self.organisation.slug)
        collection = self.feed.ensure_collection()
        Collection.objects.filter(pk=collection.pk).update(visibility=Collection.Visibility.PUBLIC)
        self.newer = self.run + hours(6)

    def get(self, **params):
        response = self.client.get(reverse("run-list", args=["gfs", self.feed.collection.slug]), params)
        self.assertEqual(response.status_code, 200, response.content)
        return response.json()

    def test_a_run_with_some_steps_held_is_open_and_not_latest_complete(self):
        self.hold("temperature_2m", 0, 6)

        self.harvest()

        body = self.get()
        self.assertIsNone(body["latest_complete"])
        (run,) = body["runs"]
        self.assertEqual((run["status"], run["complete"]), ("open", False))

    def test_the_newest_run_held_whole_is_latest_complete(self):
        older = self.run - hours(6)
        self.hold_run("temperature_2m", run=older)
        self.hold_run("temperature_2m")
        self.hold("temperature_2m", 0, run=self.newer)

        self.harvest()

        body = self.get()
        self.assertEqual(body["latest_complete"]["reference_time"], self.run.isoformat())
        self.assertEqual(body["latest_complete"]["closed_by"], "store_held")
        self.assertEqual([run["complete"] for run in body["runs"]], [False, True, True])

    def test_valid_times_and_one_run_answer_as_for_any_collection(self):
        self.hold_run("temperature_2m")
        self.hold("temperature_2m", 0, 6, run=self.newer)
        self.harvest()

        body = self.get(valid_times=1, reference_time=self.newer.isoformat())

        (run,) = body["runs"]
        self.assertEqual(run["reference_time"], self.newer.isoformat())
        self.assertEqual([*map(_parsed, run["valid_times"])], [self.newer, self.newer + hours(6)])
        self.assertEqual(
            [*map(_parsed, body["latest_complete"]["valid_times"])], [self.run + hours(3 * n) for n in range(STEPS)]
        )


def _parsed(value):
    from django.utils.dateparse import parse_datetime

    return parse_datetime(value)


#: An average over the hours before each step: never held at a run's first step.
CLOUD = "total_cloud_cover_atmosphere"


class AnArrayNotHeldAtARunsFirstStepTests(StoreRunsMixin, TestCase):
    """A run closes once each mapped Variable holds every step it has: a
    statistic over the preceding interval has none at its run's first step
    (#681, ADR 0051)."""

    arrays = {**StoreFeedMixin.arrays, CLOUD: (RUN_STEP_GRID, WHOLE_FIELD)}

    def setUp(self):
        super().setUp()
        self.cloud = self.map_variable(CLOUD, "total-cloud-cover")
        Variable.objects.filter(pk=self.cloud.pk).update(time_statistic="mean", statistic_window="preceding_interval")
        self.upstream.declare(CLOUD, Declared("mean", "preceding_interval"))

    def hold_whole_runs(self, run=None):
        """Every step of `run` each array is published at: the averaged one has no first step."""
        self.hold_run("temperature_2m", run=run)
        self.hold(CLOUD, 3, 6, run=run)

    def test_a_run_whose_every_published_step_has_arrived_closes(self):
        self.hold_whole_runs()

        self.harvest()

        record = self.record()
        self.assertTrue(record.is_complete)
        self.assertEqual(record.closed_by, RunIngestion.Closer.STORE_HELD)

    def test_a_run_missing_a_published_step_of_the_array_stays_open(self):
        self.hold_run("temperature_2m")
        self.hold(CLOUD, 3)

        self.harvest()

        self.assertTrue(self.record().is_open)

    def test_the_closed_run_settles_and_is_not_asked_again(self):
        newer = self.run + hours(6)
        self.hold_whole_runs()
        self.hold("temperature_2m", 0, run=newer)
        self.harvest()

        self.harvest()

        self.assertEqual(self.upstream.runs_asked[-1], {newer})
        self.assertTrue(self.record().is_complete)

    def test_it_is_latest_complete(self):
        dial_org(self.client, self.organisation.slug)
        collection = self.feed.ensure_collection()
        Collection.objects.filter(pk=collection.pk).update(visibility=Collection.Visibility.PUBLIC)
        self.hold_whole_runs()

        self.harvest()

        response = self.client.get(reverse("run-list", args=["gfs", collection.slug]))
        self.assertEqual(response.json()["latest_complete"]["reference_time"], self.run.isoformat())

    def test_declared_instant_the_same_run_stays_open(self):
        # What the Variable declares decides, not the steps the store happens to hold.
        Variable.objects.filter(pk=self.cloud.pk).update(time_statistic="instant", statistic_window="")
        self.hold_whole_runs()

        with self.assertLogs("georiva.core.models.variable", "WARNING"):
            self.harvest()

        self.assertTrue(self.record().is_open)


class AShortfallTests(StoreRunsMixin, TestCase):
    """A run that is not whole records why: each short Variable and the steps it
    lacks. One still short once a newer run has begun is Stuck (ADR 0062)."""

    arrays = {**StoreFeedMixin.arrays, CLOUD: (RUN_STEP_GRID, WHOLE_FIELD)}

    def setUp(self):
        super().setUp()
        self.cloud = self.map_variable(CLOUD, "total-cloud-cover")
        self.upstream.declare(CLOUD, Declared("mean", "preceding_interval"))

    def declare_cloud(self, statistic, window):
        Variable.objects.filter(pk=self.cloud.pk).update(time_statistic=statistic, statistic_window=window)

    def begin_newer_run(self):
        newer = self.run + hours(6)
        self.hold("temperature_2m", 0, run=newer)
        return newer

    def stuck(self):
        return set(RunIngestion.objects.filter(RunIngestion.stuck_q()).values_list("reference_time", flat=True))

    def harvest_quietly(self, **kwargs):
        # A Variable declared otherwise than its store logs on every harvest.
        with self.assertLogs("georiva.core.models.variable", "WARNING"):
            self.harvest(**kwargs)

    def test_a_variable_declared_instant_where_its_store_holds_no_first_step_is_short_of_it(self):
        self.hold_run("temperature_2m")
        self.hold(CLOUD, 3, 6)

        self.harvest_quietly()

        self.assertEqual(self.record().shortfall_by_variable(), {self.cloud.pk: [hours(0)]})

    def test_a_short_run_is_stuck_once_a_newer_run_has_begun(self):
        self.hold_run("temperature_2m")
        self.hold(CLOUD, 3, 6)
        newer = self.begin_newer_run()

        self.harvest_quietly()

        self.assertTrue(self.record().is_stuck)
        self.assertFalse(self.record(newer).is_stuck)
        self.assertEqual(self.stuck(), {self.run})

    def test_a_run_still_arriving_is_short_and_not_stuck(self):
        self.declare_cloud("mean", "preceding_interval")
        self.hold_run("temperature_2m")
        self.hold(CLOUD, 3)

        self.harvest()

        record = self.record()
        self.assertEqual(record.shortfall_by_variable(), {self.cloud.pk: [hours(6)]})
        self.assertFalse(record.is_stuck)
        self.assertEqual(self.stuck(), set())

    def test_a_step_still_missing_once_a_newer_run_has_begun_is_stuck(self):
        self.declare_cloud("mean", "preceding_interval")
        self.hold_run("temperature_2m")
        self.hold(CLOUD, 3)
        self.begin_newer_run()

        self.harvest()

        self.assertEqual(self.stuck(), {self.run})

    def test_a_variable_whose_array_the_store_holds_none_of_is_short_of_unnamed_steps(self):
        self.declare_cloud("mean", "preceding_interval")
        self.hold_run("temperature_2m")

        self.harvest()

        self.assertEqual(self.record().shortfall_by_variable(), {self.cloud.pk: []})

    def test_a_whole_run_has_no_shortfall(self):
        self.declare_cloud("mean", "preceding_interval")
        self.hold_run("temperature_2m")
        self.hold(CLOUD, 3, 6)
        self.begin_newer_run()

        self.harvest()

        record = self.record()
        self.assertTrue(record.is_complete)
        self.assertEqual(record.shortfall, {})
        self.assertFalse(record.is_stuck)

    def test_correcting_the_declaration_clears_it_at_the_next_harvest_and_the_run_closes(self):
        self.hold_run("temperature_2m")
        self.hold(CLOUD, 3, 6)
        self.harvest_quietly()

        self.declare_cloud("mean", "preceding_interval")
        self.harvest()

        record = self.record()
        self.assertTrue(record.is_complete)
        self.assertEqual(record.shortfall, {})


class WhatTheStoreDeclaresTests(StoreRunsMixin, TestCase):
    """A harvest keeps what the store declares of each array on its mapping, to
    show where it disagrees with the Variable (ADR 0062). The Variable decides."""

    arrays = {**StoreFeedMixin.arrays, CLOUD: (RUN_STEP_GRID, WHOLE_FIELD)}

    def setUp(self):
        super().setUp()
        self.cloud = self.map_variable(CLOUD, "total-cloud-cover")
        self.upstream.declare(CLOUD, Declared("mean", "preceding_interval"))
        self.hold_run("temperature_2m")
        self.hold(CLOUD, 3, 6)

    def mapping(self):
        return VariableMapping.objects.select_related("variable").get(feed=self.feed, variable=self.cloud)

    def test_it_is_kept_and_shown_to_disagree_with_a_variable_declared_otherwise(self):
        with self.assertLogs("georiva.core.models.variable", "WARNING"):
            self.harvest()

        mapping = self.mapping()
        self.assertEqual(mapping.declared_by_store, Declared("mean", "preceding_interval"))
        self.assertTrue(mapping.store_disagrees)
        self.cloud.refresh_from_db()
        self.assertEqual(self.cloud.time_statistic, "instant")

    def test_a_variable_declared_as_the_store_says_agrees(self):
        Variable.objects.filter(pk=self.cloud.pk).update(time_statistic="mean", statistic_window="preceding_interval")

        self.harvest()

        self.assertFalse(self.mapping().store_disagrees)

    def test_a_store_naming_no_window_does_not_disagree_with_the_variables(self):
        Variable.objects.filter(pk=self.cloud.pk).update(
            time_statistic="sum", statistic_window="since_reset", statistic_reset_hours=6
        )
        self.upstream.declare(CLOUD, Declared("sum"))

        with self.assertNoLogs("georiva.core.models.variable", "WARNING"):
            self.harvest()

        self.assertEqual(self.mapping().declared_by_store, Declared("sum"))
        self.assertFalse(self.mapping().store_disagrees)

    def test_an_array_the_store_says_nothing_of_keeps_nothing(self):
        with self.assertLogs("georiva.core.models.variable", "WARNING"):
            self.harvest()

        mapping = VariableMapping.objects.get(feed=self.feed, variable=self.temperature)
        self.assertIsNone(mapping.declared_by_store)
        self.assertFalse(mapping.store_disagrees)


#: A running total since the run started, held at its first step as a field of
#: zeros — as AIFS holds its `*_run_total_*` arrays.
RUN_TOTAL = "total_precipitation_run_total_surface"


class ARunningTotalTests(StoreRunsMixin, TestCase):
    """A running total has no lead-0 step: the store's field of zeros there gets
    no row, and the run still closes (#818, ADR 0051)."""

    arrays = {**StoreFeedMixin.arrays, RUN_TOTAL: (RUN_STEP_GRID, WHOLE_FIELD)}

    def setUp(self):
        super().setUp()
        self.total = self.map_variable(RUN_TOTAL, "total-precipitation")
        self.upstream.declare(RUN_TOTAL, Declared("sum", "run_start"))
        self.declare_total("sum", "run_start")

    def declare_total(self, statistic, window):
        Variable.objects.filter(pk=self.total.pk).update(time_statistic=statistic, statistic_window=window)

    def hold_whole_runs(self, run=None):
        self.hold_run("temperature_2m", run=run)
        self.hold_run(RUN_TOTAL, run=run)

    def test_its_lead_zero_step_gets_no_row(self):
        self.hold_whole_runs()

        self.harvest()

        self.assertEqual(self.steps(self.total), [(self.run, 3), (self.run, 6)])
        self.assertEqual(self.steps(), [(self.run, 0), (self.run, 3), (self.run, 6)])

    def test_the_run_closes_as_store_held(self):
        self.hold_whole_runs()

        self.harvest()

        record = self.record()
        self.assertTrue(record.is_complete)
        self.assertEqual(record.closed_by, RunIngestion.Closer.STORE_HELD)

    def test_a_run_missing_a_later_step_of_it_stays_open(self):
        self.hold_run("temperature_2m")
        self.hold(RUN_TOTAL, 0, 3)

        self.harvest()

        self.assertTrue(self.record().is_open)

    def test_a_run_checked_again_drops_the_lead_zero_row_written_before_it_was_declared(self):
        self.declare_total("instant", "")
        self.hold_whole_runs()
        with self.assertLogs("georiva.core.models.variable", "WARNING"):
            self.harvest()
        self.assertEqual(self.steps(self.total), [(self.run, 0), (self.run, 3), (self.run, 6)])

        self.declare_total("sum", "run_start")
        self.harvest(recheck=True)

        self.assertEqual(self.steps(self.total), [(self.run, 3), (self.run, 6)])
        self.assertTrue(self.record().is_complete)

    def test_a_store_that_disagrees_is_logged_naming_the_variable_and_the_variable_is_left_as_it_is(self):
        self.declare_total("instant", "")
        self.hold_whole_runs()

        with self.assertLogs("georiva.core.models.variable", "WARNING") as logged:
            self.harvest()

        self.assertEqual(len(logged.output), 1)
        self.assertIn("total-precipitation", logged.output[0])
        self.assertIn("sum (run start)", logged.output[0])
        self.total.refresh_from_db()
        self.assertEqual(self.total.time_statistic, "instant")

    def test_a_store_that_agrees_is_not_logged(self):
        self.hold_whole_runs()

        with self.assertNoLogs("georiva.core.models.variable", "WARNING"):
            self.harvest()


#: Orography: time-invariant, so the store holds it at a run's first step only.
OROGRAPHY = "geopotential_height_surface"


class AFixedFieldTests(StoreRunsMixin, TestCase):
    """A Fixed field is expected at its run's first Held step only (#782)."""

    arrays = {**StoreFeedMixin.arrays, OROGRAPHY: (RUN_STEP_GRID, WHOLE_FIELD)}

    def setUp(self):
        super().setUp()
        self.orography = self.map_variable(OROGRAPHY, "orography", fixed_field=True)

    def hold_whole_runs(self, run=None):
        """Every step of `run` each array is published at: the fixed one at its first only."""
        self.hold_run("temperature_2m", run=run)
        self.hold(OROGRAPHY, 0, run=run)

    def test_a_run_whose_every_published_step_has_arrived_closes(self):
        self.hold_whole_runs()

        self.harvest()

        record = self.record()
        self.assertTrue(record.is_complete)
        self.assertEqual(record.closed_by, RunIngestion.Closer.STORE_HELD)

    def test_undeclared_the_same_run_stays_open(self):
        self.feed.variable_mappings.filter(asset_key=OROGRAPHY).update(fixed_field=False)
        self.hold_whole_runs()

        self.harvest()

        self.assertTrue(self.record().is_open)

    def test_a_run_the_fixed_field_has_not_arrived_in_stays_open(self):
        self.hold_run("temperature_2m")

        self.harvest()

        self.assertTrue(self.record().is_open)

    def test_a_fixed_field_held_at_later_steps_too_is_indexed_there_and_the_run_closes(self):
        self.hold_run("temperature_2m")
        self.hold(OROGRAPHY, 0, 3)

        self.harvest()

        self.assertTrue(self.record().is_complete)
        rows = Item.objects.filter(collection=self.feed.collection, assets__variable=self.orography)
        self.assertEqual(rows.count(), 2)

    def test_the_closed_run_settles_and_is_not_asked_again(self):
        newer = self.run + hours(6)
        self.hold_whole_runs()
        self.hold("temperature_2m", 0, run=newer)
        self.harvest()

        self.harvest()

        self.assertEqual(self.upstream.runs_asked[-1], {newer})
        self.assertTrue(self.record().is_complete)

    def test_declaring_it_closes_a_run_left_open_on_the_next_harvest(self):
        self.feed.variable_mappings.filter(asset_key=OROGRAPHY).update(fixed_field=False)
        self.hold_whole_runs()
        self.harvest()
        self.assertTrue(self.record().is_open)

        self.feed.variable_mappings.filter(asset_key=OROGRAPHY).update(fixed_field=True)
        self.harvest()

        self.assertTrue(self.record().is_complete)


class ArraysWithTheirOwnLeadTimesTests(StoreFeedMixin, StoreFixture, TestCase):
    """A real store whose `pl/` group has lead times of its own (#1077): hourly
    to 3h at the root, 0h and 3h in the group. Each array is expected at its own
    steps, whichever is mapped first."""

    LEVEL = "pl/temperature"
    arrays = {"temperature_2m": (RUN_STEP_GRID, WHOLE_FIELD), LEVEL: (RUN_STEP_GRID, WHOLE_FIELD)}

    def setUp(self):
        super().setUp()

        def build(store):
            self.coordinates(store, runs=[self.run], leads=[hours(n) for n in range(4)])
            self.coordinates(store, runs=[self.run], leads=[hours(0), hours(3)], group="pl/")
            self.forecast(store, shape=(1, 4, *GRID))
            self.forecast(store, self.LEVEL, shape=(1, 2, *GRID))

        self.commit(build)
        self.first_asked = []

        def listed(_href, fields, window, *, skip_runs=frozenset(), **_kwargs):
            self.first_asked.append(fields[0].path)
            return read_held_steps(self.storage, fields, window, skip_runs=skip_runs)

        self.upstream.list_held_steps = listed

    def map_in_order(self, first):
        """Both arrays mapped, `first` before the other."""
        VariableMapping.objects.all().delete()
        self.level = Variable.objects.create(
            collection=self.feed.collection,
            slug="level",
            name="Level",
            source_unit=self.temperature.source_unit,
            unit=self.temperature.unit,
        )
        rows = [("temperature_2m", self.temperature), (self.LEVEL, self.level)]
        for path, variable in sorted(rows, key=lambda row: row[0] != first):
            VariableMapping.objects.create(feed=self.feed, asset_key=path, variable=variable)

    def arrive(self, path, *indexes):
        """The store writes `path` at each of `indexes` along its own lead times."""
        session = self.repository.writable_session("main")
        array = zarr.open_array(session.store, path=path, mode="r+")
        for index in indexes:
            array[0, index] = 1.0
        session.commit("arrive")

    def record(self):
        return RunIngestion.objects.get(collection=self.feed.collection, reference_time=self.run)

    def check_the_run_closes_once_everything_is_held(self, first):
        self.map_in_order(first)
        self.arrive(self.LEVEL, 0, 1)
        self.arrive("temperature_2m", 0, 3)

        self.harvest()

        self.assertEqual(self.first_asked, [first])
        record = self.record()
        self.assertTrue(record.is_open)
        self.assertEqual((record.file_count, record.expected_file_count), (2, 4))
        self.assertEqual(record.shortfall_by_variable(), {self.temperature.pk: [hours(1), hours(2)]})

        self.arrive("temperature_2m", 1, 2)
        self.harvest()

        record = self.record()
        self.assertEqual((record.is_complete, record.closed_by), (True, RunIngestion.Closer.STORE_HELD))
        self.assertEqual((record.file_count, record.expected_file_count), (4, 4))

    def test_a_run_closes_once_everything_is_held_with_the_longer_array_mapped_first(self):
        self.check_the_run_closes_once_everything_is_held("temperature_2m")

    def test_a_run_closes_once_everything_is_held_with_the_shorter_array_mapped_first(self):
        self.check_the_run_closes_once_everything_is_held(self.LEVEL)

    def test_run_now_corrects_a_run_that_closed_before_it_was_whole(self):
        self.map_in_order(self.LEVEL)
        self.arrive(self.LEVEL, 0, 1)
        self.arrive("temperature_2m", 0, 3)
        self.harvest()
        # As it was kept while the first array mapped spoke for them all.
        both = {pk: frozenset({hours(0), hours(3)}) for pk in (self.temperature.pk, self.level.pk)}
        RunIngestion.record_held_steps(
            self.feed.collection, self.run, held=2, expected=2, expected_by_variable=both, complete=True
        )
        self.arrive("temperature_2m", 1, 2)

        self.harvest()
        self.assertEqual(self.steps(), [(self.run, 0), (self.run, 3)])  # settled, so not asked about

        self.harvest(recheck=True)
        self.assertEqual(self.steps(), [(self.run, n) for n in range(4)])
        self.assertEqual((self.record().is_complete, self.record().expected_file_count), (True, 4))


class WhichStepsAreHeldTests(StoreRunsMixin, TestCase):
    """A run is complete when the steps it is expected at are held — which
    ones, not how many. A step held past the expected length gets a row and
    cannot stand in for a missing one (#672). The run expects 0h, 3h and 6h."""

    def latest_complete(self):
        dial_org(self.client, self.organisation.slug)
        collection = self.feed.ensure_collection()
        Collection.objects.filter(pk=collection.pk).update(visibility=Collection.Visibility.PUBLIC)
        return self.client.get(reverse("run-list", args=["gfs", collection.slug])).json()["latest_complete"]

    def test_a_step_past_the_expected_length_does_not_make_up_for_a_missing_one(self):
        self.hold("temperature_2m", 0, 6, 9)

        self.harvest()

        self.assertEqual(self.steps(), [(self.run, 0), (self.run, 6), (self.run, 9)])
        self.assertTrue(self.record().is_open)
        self.assertIsNone(self.latest_complete())

    def test_a_run_held_only_past_its_expected_length_stays_open(self):
        self.hold("temperature_2m", 9)

        self.harvest()

        self.assertTrue(self.record().is_open)
        self.assertIsNone(self.latest_complete())

    def test_a_run_holding_every_expected_step_and_more_closes(self):
        self.hold("temperature_2m", 0, 3, 6, 9)

        self.harvest()

        record = self.record()
        self.assertTrue(record.is_complete)
        self.assertEqual(record.closed_by, RunIngestion.Closer.STORE_HELD)
        self.assertEqual(self.latest_complete()["reference_time"], self.run.isoformat())

    def test_a_run_whose_expected_length_shrinks_is_still_judged_on_its_steps(self):
        self.upstream.expected_steps[self.run] = 4  # 0h to 9h
        self.hold("temperature_2m", 0, 6, 9)
        self.harvest()

        self.upstream.expected_steps[self.run] = STEPS
        self.harvest()

        self.assertTrue(self.record().is_open)

    def test_a_closed_run_with_a_hole_is_not_settled(self):
        self.hold("temperature_2m", 0, 3, 6, 9)
        self.harvest()
        self.assertTrue(self.record().is_complete)
        # Its rows lose an expected step, while still as many as it expects.
        Item.objects.filter(collection=self.feed.collection, reference_time=self.run, time=self.run + hours(3)).delete()

        self.harvest()

        self.assertIn(self.run, self.upstream.runs_asked[-1])

    def test_a_run_recorded_with_counts_not_steps_is_asked_again(self):
        self.hold_run("temperature_2m")
        self.harvest()
        # As recorded before the steps themselves were (#681): a count says not which.
        RunIngestion.objects.filter(pk=self.record().pk).update(
            expected_steps_by_variable={str(self.temperature.pk): STEPS}
        )

        self.harvest()

        self.assertIn(self.run, self.upstream.runs_asked[-1])
        self.assertTrue(self.record().is_complete)
        self.assertEqual(self.record().expected_steps_by_variable, {str(self.temperature.pk): [0, 3 * 3600, 6 * 3600]})
