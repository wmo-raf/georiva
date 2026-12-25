"""*Keep the latest run only* on a forecast a per-run product makes (#1079, ADR 0026).

Such a dataset has no record of its runs: its latest is the newest one its product has finished, with every
output the run was to give. Until then the run before it stays.
"""

from datetime import timedelta
from unittest import mock

from django.utils import timezone

from georiva.core import retention
from georiva.core.models import Asset, Collection, Item, Variable
from georiva.core.tasks import prune_forecast_items
from georiva.events.context import ensure_context
from georiva.ingestion.models import RunIngestion
from georiva.processing import products
from georiva.processing.models import DerivationRun
from georiva.processing.tasks import catch_up_product
from georiva.sources.models import DataFeed, FetchedFile, FetchRun

from .test_run_chains import DAY, QUEUE, RunChainTestCase, window_graph
from .workflow_data import RUN_TIME, publish_forecast_run

LATER = RUN_TIME + timedelta(hours=12)
Status = DerivationRun.Status


class LatestRunCase(RunChainTestCase):
    """``daily`` has made the run of ``RUN_TIME``, whole; ``later`` is the next one, not closed yet.
    Every forecast keeps its past, so that what is dropped is dropped for its run."""

    days = 2

    def setUp(self):
        super().setUp()
        Collection.objects.filter(pk=self.forecast.pk).update(retain_past_forecasts=True)
        products.edit(self.daily, arguments={"days": self.days})
        self.start(self.daily)
        self.close(self.run)
        self.daily.refresh_from_db()
        self.keep(self.daily, latest_only=True)
        self.later, self.later_items = publish_forecast_run(self.materializer, self.forecast, self.tp, LATER)

    def keep(self, product, *, latest_only):
        product.refresh_from_db()
        Collection.objects.filter(pk=product.output_collection_id).update(
            retain_past_forecasts=True, retain_latest_run_only=latest_only
        )

    def held(self, product=None):
        """The outputs left once retention has run, as ``made`` says them."""
        with self.captureOnCommitCallbacks(execute=True):
            prune_forecast_items()
        return self.made(product or self.daily)

    def units_of(self, run_time, product=None):
        engine_type = (product or self.daily).engine_type
        found = DerivationRun.objects.filter(engine_type=engine_type).order_by("pk")
        return [row for row in found if row.unit_key["run"] == f"{run_time:%Y-%m-%dT%H:%M:%SZ}"]

    def set_unit(self, run_time, day, **values):
        row = self.units_of(run_time)[day - 1]
        DerivationRun.objects.filter(pk=row.pk).update(**values)
        return row

    def retires(self, run_time, day=1):
        collection = Collection.objects.get(pk=self.daily.output_collection_id)
        return retention.retires(
            collection, valid_time_end=run_time + day * DAY, reference_time=run_time, now=timezone.now()
        )


FIRST = [(RUN_TIME, 1), (RUN_TIME, 2)]
SECOND = [(LATER, 1), (LATER, 2)]
LATEST = RUN_TIME + DAY
THIRD = [(LATEST, 1), (LATEST, 2)]


class WhichRunIsTheLatestTests(LatestRunCase):
    def test_the_first_output_of_a_new_run_does_not_drop_the_one_before(self):
        with mock.patch(QUEUE) as delay:
            self.close(self.later)
        first, second = [call.kwargs for call in delay.call_args_list]
        self.run_unit(first)

        self.assertEqual(self.held(), [*FIRST, (LATER, 1)])
        self.assertFalse(self.retires(RUN_TIME))

        self.run_unit(second)

        self.assertEqual(self.held(), SECOND)
        self.assertTrue(self.retires(RUN_TIME))

    def test_a_run_with_a_failed_day_does_not_replace_the_one_before(self):
        self.close(self.later)
        failed = self.set_unit(LATER, 2, status=Status.FAILED, failures=1)
        with self.captureOnCommitCallbacks(execute=True):
            failed.produced_item.delete()

        self.assertEqual(self.held(), [*FIRST, (LATER, 1)])
        self.assertFalse(self.retires(RUN_TIME))

        self.run_unit({"engine_type": failed.engine_type, "unit": failed.unit_key})

        self.assertEqual(self.held(), SECOND)

    def test_a_day_whose_steps_the_run_lacks_does_not_replace_the_one_before(self):
        self.later_items[0].delete()

        self.close(self.later)

        self.assertEqual(self.held(), [*FIRST, (LATER, 2)])

    def test_a_day_whose_first_steps_the_forecast_let_go_of_is_not_waited_for(self):
        """The forecast drops its steps as they pass, so a run made late may have no first day."""
        self.later_items[0].delete()
        self.close(self.later)
        Collection.objects.filter(pk=self.forecast.pk).update(retain_past_forecasts=False)

        retention.prune(Collection.objects.get(pk=self.daily.output_collection_id), timezone.now())

        self.assertEqual(self.made(self.daily), [(LATER, 2)])

    def test_a_day_never_queued_is_still_to_be_made(self):
        self.close(self.later)
        lost = self.units_of(LATER)[1]
        lost.produced_item.delete()
        lost.delete()

        self.assertEqual(self.held(), [*FIRST, (LATER, 1)])

    def test_the_newest_finished_run_stays_and_older_ones_go(self):
        self.close(self.later)
        latest, _ = publish_forecast_run(self.materializer, self.forecast, self.tp, RUN_TIME + DAY)
        with mock.patch(QUEUE) as delay:
            self.close(latest)
        self.run_unit(delay.call_args_list[0].kwargs)

        self.assertEqual(self.held(), [*SECOND, (RUN_TIME + DAY, 1)])

    def test_the_question_costs_the_same_however_many_runs_are_held(self):
        collection = Collection.objects.get(pk=self.daily.output_collection_id)

        def cost():
            from django.db import connection
            from django.test.utils import CaptureQueriesContext

            with CaptureQueriesContext(connection) as asked:
                retention.retained_items_q(collection, timezone.now())
            return len(asked)

        one = cost()
        self.close(self.later)
        self.assertEqual(cost(), one)


class DaysPastTheForecastsEndTests(LatestRunCase):
    """The forecast is two days long and three are asked for: the third is parked, of every run."""

    days = 3

    def test_a_day_the_forecast_does_not_reach_is_not_waited_for(self):
        self.close(self.later)
        self.assertEqual(self.units_of(LATER)[2].status, Status.NOT_READY)

        self.assertEqual(self.held(), SECOND)

    def lose_a_file(self):
        """The later run's fetch declared a file that never came."""
        feed = DataFeed.objects.create(name="Pull", catalog=self.ecmwf)
        fetch = FetchRun.objects.create(data_feed=feed, status=FetchRun.Status.COMPLETED)
        FetchedFile.objects.create(
            fetch_run=fetch,
            status=FetchedFile.Status.FAILED,
            file_path=f"kenya/ecmwf/aifs-tp/GR--{LATER:%Y%m%dT%H%M}--step72.grib2",
        )

    def close_short(self):
        """Closed by hand while its harvest had recorded steps it lacks (ADR 0062)."""
        RunIngestion.objects.filter(pk=self.later.pk).update(shortfall={str(self.tp.pk): [3 * 86400]})
        self.close(self.later)

    def test_nor_replaced_by_one_of_a_harvest_closed_while_short(self):
        self.close_short()

        self.assertEqual(self.held(), [*FIRST, *SECOND])
        self.assertFalse(self.retires(RUN_TIME))

        RunIngestion.objects.filter(pk=self.later.pk).update(shortfall={})
        self.assertEqual(self.held(), SECOND)

    def test_one_short_of_a_variable_the_product_does_not_read_replaces_it(self):
        RunIngestion.objects.filter(pk=self.later.pk).update(shortfall={str(self.tp.pk + 1000): [3 * 86400]})
        self.close(self.later)

        self.assertEqual(self.held(), SECOND)

    def test_one_of_a_harvest_whole_once_and_short_since_had_replaced_it(self):
        self.close(self.later, closer=RunIngestion.Closer.STORE_HELD)
        self.assertEqual(self.held(), SECOND)
        self.reopen(self.later)
        RunIngestion.objects.filter(pk=self.later.pk).update(shortfall={str(self.tp.pk): [3 * 86400]})

        self.assertTrue(self.retires(RUN_TIME))

    def test_nor_replaced_by_one_the_forecast_lost_the_end_of(self):
        self.lose_a_file()
        self.close(self.later)

        self.assertEqual(self.held(), [*FIRST, *SECOND])


class LostFileThatMattersToNoDayTests(DaysPastTheForecastsEndTests):
    days = 2

    test_a_day_the_forecast_does_not_reach_is_not_waited_for = None
    test_nor_replaced_by_one_the_forecast_lost_the_end_of = None
    test_nor_replaced_by_one_of_a_harvest_closed_while_short = None
    test_one_short_of_a_variable_the_product_does_not_read_replaces_it = None

    def test_a_run_closed_while_short_every_day_of_which_was_made_is_whole(self):
        self.close_short()

        self.assertEqual(self.held(), SECOND)

    def test_a_run_every_day_of_which_was_made_is_whole(self):
        self.lose_a_file()
        self.close(self.later)

        self.assertEqual(self.held(), SECOND)


class RunMadeAgainTests(LatestRunCase):
    """The later run replaced the first, and is then open again."""

    def test_nothing_is_dropped_and_what_was_dropped_is_not_made_again(self):
        self.close(self.later)
        self.assertEqual(self.held(), SECOND)
        self.reopen(self.later)

        self.assertTrue(self.retires(RUN_TIME))
        with ensure_context(actor="test"):
            catch_up_product.apply(args=[self.daily.pk])
        self.sweep()

        self.assertEqual(self.made(self.daily), SECOND)

    def test_a_first_run_still_there_is_kept_by_the_engine_too(self):
        """Its forecast has dropped its steps; the later run was finished once, and is not now."""
        self.close(self.later)
        self.reopen(self.later)
        Collection.objects.filter(pk=self.forecast.pk).update(retain_latest_run_only=True)
        with self.captureOnCommitCallbacks(execute=True):
            Item.objects.filter(collection=self.forecast, reference_time=RUN_TIME).delete()
        self.sweep()

        self.assertEqual(self.held(), [*FIRST, *SECOND])


class PublishedAgainTests(LatestRunCase):
    """The later run replaced the first, and the product is then published with another workflow."""

    def change(self):
        products.edit(self.daily, graph=window_graph("ecmwf/aifs-tp", "tp", undo=True, statistic="max"))

    def runs_planned(self):
        return [unit["run"] for unit in products.plan(self.daily).run]

    def test_a_run_that_was_dropped_is_not_made_again(self):
        self.close(self.later)
        self.assertEqual(self.held(), SECOND)
        self.change()

        self.assertEqual(self.runs_planned(), [f"{LATER:%Y-%m-%dT%H:%M:%SZ}"] * 2)
        with self.captureOnCommitCallbacks(execute=True):
            self.start(self.daily)
        self.sweep()

        self.assertEqual(self.made(self.daily), SECOND)
        self.assertEqual(products.plan(self.daily).run, [])

    def test_a_run_still_there_is(self):
        self.close(self.later)
        self.change()

        self.assertEqual(len(self.runs_planned()), 4)

    def test_nor_is_an_output_deleted_by_hand_left_out(self):
        with self.captureOnCommitCallbacks(execute=True):
            self.units_of(RUN_TIME)[0].produced_item.delete()
        self.change()

        self.assertEqual(len(self.runs_planned()), 2)


class ReaderOfADroppedRunTests(LatestRunCase):
    """``peak`` reads ``daily``, which keeps its latest run only, and keeps every run itself."""

    def setUp(self):
        super().setUp()
        self.start(self.peak)
        self.keep(self.peak, latest_only=False)
        self.close(self.later)

    def test_its_outputs_stay_when_what_they_were_made_from_is_dropped(self):
        self.assertEqual(self.held(self.peak), [*FIRST, *SECOND])
        self.assertEqual(self.made(self.daily), SECOND)
        self.sweep()
        self.assertEqual(self.made(self.peak), [*FIRST, *SECOND])

        self.reopen(self.later)
        products.edit(self.peak, graph=window_graph("ecmwf/daily", "tp", statistic="min"))
        self.start(self.peak)
        self.sweep()

        self.assertEqual(self.made(self.peak), [*FIRST, *SECOND])

    def test_a_reader_waits_for_what_it_reads(self):
        """``daily`` fails a day of the later run: ``peak``, which cannot make it, does not replace its first."""
        self.keep(self.peak, latest_only=True)
        failed = self.set_unit(LATER, 2, status=Status.FAILED, failures=1)
        with self.captureOnCommitCallbacks(execute=True):
            failed.produced_item.delete()
        self.assertEqual(RunIngestion.objects.get(pk=self.later.pk).status, RunIngestion.Status.CLOSED)

        self.assertEqual(self.held(self.peak), [*FIRST, (LATER, 1)])


class ForecastThatKeepsItsLatestRunOnlyTests(LatestRunCase):
    """The forecast drops a run once the next one closes, before its products have made that one."""

    def setUp(self):
        super().setUp()
        Collection.objects.filter(pk=self.forecast.pk).update(retain_latest_run_only=True)

    def close_the_latest(self):
        """A third run closes, and its units wait for a worker: returns their messages."""
        run, _ = publish_forecast_run(self.materializer, self.forecast, self.tp, LATEST)
        with mock.patch(QUEUE) as delay:
            self.close(run)
        return [call.kwargs for call in delay.call_args_list]

    def forecast_runs_held(self):
        held = Item.objects.filter(collection=self.forecast).values_list("reference_time", flat=True)
        return sorted(set(held))

    def test_a_run_lacking_a_day_is_not_whole_once_the_forecast_drops_it(self):
        self.later_items[0].delete()
        self.close(self.later)
        self.assertEqual(self.held(), [*FIRST, (LATER, 2)])

        queued = self.close_the_latest()

        self.assertEqual(self.held(), [*FIRST, (LATER, 2)])
        self.assertEqual(self.forecast_runs_held(), [LATEST])
        self.sweep()
        self.assertEqual(self.held(), [*FIRST, (LATER, 2)])

        for message in queued:
            self.run_unit(message)
        self.assertEqual(self.held(), THIRD)

    def test_nor_down_the_chain(self):
        self.start(self.peak)
        self.keep(self.peak, latest_only=True)
        self.later_items[0].delete()
        self.close(self.later)
        self.assertEqual(self.held(self.peak), [*FIRST, (LATER, 2)])

        queued = self.close_the_latest()
        with mock.patch(QUEUE) as delay:
            for message in queued:
                self.run_unit(message)
        self.held()
        self.assertEqual(self.made(self.daily), THIRD)

        self.assertEqual(self.held(self.peak), [*FIRST, (LATER, 2)])

        for call in delay.call_args_list:
            self.run_unit(call.kwargs)
        self.assertEqual(self.held(self.peak), THIRD)


class TailPastTheForecastsEndTests(ForecastThatKeepsItsLatestRunOnlyTests):
    """A run made whole, but for a third day its forecast never had, before the forecast dropped it."""

    days = 3

    test_a_run_lacking_a_day_is_not_whole_once_the_forecast_drops_it = None
    test_nor_down_the_chain = None

    def test_it_stays_until_the_next_is_whole_and_what_it_replaced_stays_gone(self):
        self.start(self.peak)
        self.keep(self.peak, latest_only=False)
        self.close(self.later)
        self.assertEqual(self.held(), SECOND)

        queued = self.close_the_latest()
        self.assertEqual(self.held(), SECOND)
        self.assertEqual(self.forecast_runs_held(), [LATEST])
        self.assertTrue(self.retires(RUN_TIME))
        with ensure_context(actor="test"):
            catch_up_product.apply(args=[self.daily.pk])
        self.sweep()

        self.assertEqual(self.held(self.peak), [*FIRST, *SECOND])
        self.assertEqual(self.made(self.daily), SECOND)

        for message in queued:
            self.run_unit(message)
        self.assertEqual(self.held(), THIRD)


class OtherVariableReachesFurtherTests(LatestRunCase):
    """Rain ends after two days; the forecast's temperature goes on for a third, which ``daily`` does not read."""

    days = 3

    def test_the_forecasts_end_is_that_of_the_variable_the_product_reads(self):
        warmth = Variable.objects.create(
            collection=self.forecast, name="Temperature", slug="t2m", source_unit=self.tp.unit, unit=self.tp.unit
        )
        for run_time in (RUN_TIME, LATER):
            item = Item.objects.create(collection=self.forecast, time=run_time + 3 * DAY, reference_time=run_time)
            Asset.objects.create(item=item, variable=warmth, href=f"{item.pk}.tif", format=Asset.Format.COG)

        self.close(self.later)

        self.assertEqual(self.held(), SECOND)


class KeptOutputsOfADeletedProductTests(LatestRunCase):
    def test_no_run_is_dropped_for_one_nobody_will_finish(self):
        with mock.patch(QUEUE) as delay:
            self.close(self.later)
        self.run_unit(delay.call_args_list[0].kwargs)
        collection = Collection.objects.get(pk=self.daily.output_collection_id)
        products.delete(self.peak, keep_outputs=True)
        products.delete(self.daily, keep_outputs=True)

        with self.captureOnCommitCallbacks(execute=True):
            prune_forecast_items()

        held = Item.objects.filter(collection=collection).values_list("reference_time", flat=True)
        self.assertEqual(sorted(held), [RUN_TIME, RUN_TIME, LATER])
