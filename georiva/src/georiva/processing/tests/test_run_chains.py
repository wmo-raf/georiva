"""A per-run product reading what another per-run product makes of the same run (#1078, bug 16).

``daily`` makes each day's total of a run of rain; ``areas`` draws the areas above 100 mm of what ``daily``
made. A dataset a product makes has no record of its runs' closing: its runs are those its product has
finished with.
"""

from datetime import timedelta
from unittest import mock

from django.core.exceptions import ValidationError
from django.utils import timezone

from georiva.core.models import Item
from georiva.events.context import ensure_context
from georiva.ingestion.models import RunIngestion
from georiva.processing import products
from georiva.processing.models import DerivationRun, DerivedProduct
from georiva.processing.tasks import catch_up_product, sweep_derivations
from georiva.processing.testing import run_queued_unit, run_units_inline

from .workflow_data import RUN_TIME, PublishedForecastRainfall, publish_forecast_run

QUEUE = "georiva.processing.tasks.run_unit_task.delay"
DAY = timedelta(days=1)


def window_graph(collection_id, band, *, undo=False, statistic="sum", also=None):
    """Each day of a run of ``collection_id``, ``statistic`` over its steps; its running total undone first."""
    load = {
        "id": collection_id,
        "bands": [band],
        "units": "mm",
        "temporal_extent": None,
        "reference_time": {"from_parameter": "run"},
    }
    nodes = {"load": {"process_id": "load_collection", "arguments": load}}
    if undo:
        nodes["undo"] = {"process_id": "deaccumulate", "arguments": {"data": {"from_node": "load"}}}
    nodes["day"] = {
        "process_id": "window_statistic",
        "arguments": {
            "data": {"from_node": "undo" if undo else "load"},
            "window": {"from_parameter": "window"},
            "statistic": statistic,
        },
    }
    if also:
        nodes["also"] = {"process_id": "load_collection", "arguments": {**load, "id": also[0], "bands": [also[1]]}}
        nodes["also_day"] = {
            "process_id": "window_statistic",
            "arguments": {
                "data": {"from_node": "also"},
                "window": {"from_parameter": "window"},
                "statistic": "max",
            },
        }
        nodes["less"] = {
            "process_id": "subtract",
            "arguments": {"x": {"from_node": "day"}, "y": {"from_node": "also_day"}},
        }
    nodes[list(nodes)[-1]]["result"] = True
    return {"process_graph": nodes}


class RunChainTestCase(PublishedForecastRainfall):
    def setUp(self):
        super().setUp()
        run_units_inline(self)
        self.daily = self.make("daily", window_graph("ecmwf/aifs-tp", "tp", undo=True))
        self.peak = self.make("peak", window_graph("ecmwf/daily", "tp", statistic="max"))

    def make(self, slug, graph, days=2, **kwargs):
        return products.new_product(
            organisation=self.organisation,
            name=slug.title(),
            slug=slug,
            graph=graph,
            arguments={"days": days},
            run_mode=DerivedProduct.RunMode.PER_RUN,
            output_catalog=self.ecmwf,
            output_variable="tp",
            **kwargs,
        )

    def start(self, *chosen):
        for product in chosen:
            with ensure_context(actor="test", organisation_id=self.organisation.pk):
                products.start(product)
            product.refresh_from_db()

    def close(self, run, closer=RunIngestion.Closer.MANUAL):
        with self.captureOnCommitCallbacks(execute=True):
            RunIngestion.objects.get(pk=run.pk).close(closer)

    def run_unit(self, queued):
        """A worker takes up what was ``queued``; what follows its commit is run too."""
        with self.captureOnCommitCallbacks(execute=True):
            run_queued_unit(**queued)

    def reopen(self, run):
        run.refresh_from_db()
        run._reopen()
        run.save()

    def made(self, product):
        """``(run, day)`` of each output of ``product``."""
        found = Item.objects.filter(collection__derived_by=product.engine_type).order_by("reference_time", "time")
        return [(item.reference_time, (item.time - item.reference_time) // DAY) for item in found]

    def sweep(self):
        return sweep_derivations.apply().get()


class ClosedRunTests(RunChainTestCase):
    def test_a_run_closing_is_made_by_the_first_and_then_by_the_second(self):
        self.start(self.daily, self.peak)

        self.close(self.run)

        self.assertEqual(self.made(self.daily), [(RUN_TIME, 1), (RUN_TIME, 2)])
        self.assertEqual(self.made(self.peak), [(RUN_TIME, 1), (RUN_TIME, 2)])

    def test_publishing_the_second_makes_the_runs_the_first_has_made(self):
        self.close(self.run)
        self.start(self.daily, self.peak)

        self.assertEqual(self.made(self.peak), [(RUN_TIME, 1), (RUN_TIME, 2)])

    def test_the_second_starts_once_every_day_of_the_first_is_ended(self):
        self.start(self.daily, self.peak)
        with mock.patch(QUEUE) as delay:
            self.close(self.run)
        first, second = [call.kwargs for call in delay.call_args_list]
        self.assertEqual(products.closed_runs(self.peak), [])

        with mock.patch(QUEUE) as delay:
            self.run_unit(first)
        delay.assert_not_called()
        self.assertEqual(products.closed_runs(self.peak), [])

        self.run_unit(second)
        self.assertEqual(self.made(self.peak), [(RUN_TIME, 1), (RUN_TIME, 2)])

    def test_a_day_the_first_never_makes_does_not_hold_up_the_others(self):
        """The forecast is two days long, and the first product asks for three."""
        products.edit(self.daily, arguments={"days": 3})
        self.start(self.daily, self.peak)

        self.close(self.run)
        self.sweep()

        self.assertEqual(self.made(self.peak), [(RUN_TIME, 1), (RUN_TIME, 2)])

    def test_a_day_that_failed_is_made_by_the_second_once_it_is_made_by_the_first(self):
        self.start(self.daily, self.peak)
        self.close(self.run)
        found = DerivationRun.objects.get(produced_item__time=RUN_TIME + 2 * DAY, engine_type=self.daily.engine_type)
        with self.captureOnCommitCallbacks(execute=True):
            found.produced_item.delete()
        self.assertEqual(self.made(self.peak), [(RUN_TIME, 1)])
        DerivationRun.objects.filter(pk=found.pk).update(status=DerivationRun.Status.FAILED)

        self.run_unit({"engine_type": found.engine_type, "unit": found.unit_key})

        self.assertEqual(self.made(self.peak), [(RUN_TIME, 1), (RUN_TIME, 2)])


class LostMessageTests(RunChainTestCase):
    def test_the_sweep_makes_what_no_message_started(self):
        self.start(self.daily, self.peak)
        with mock.patch("georiva.processing.products.arrivals.on_published"):
            self.close(self.run)
        self.assertEqual(self.made(self.peak), [])

        self.assertEqual(self.sweep()["missed"], 2)

        self.assertEqual(self.made(self.peak), [(RUN_TIME, 1), (RUN_TIME, 2)])
        self.assertEqual(self.sweep()["missed"], 0)

    def test_resuming_makes_the_runs_made_while_it_was_paused(self):
        self.start(self.daily, self.peak)
        products.pause(self.peak)
        self.close(self.run)
        products.resume(self.peak)

        with ensure_context(actor="test"):
            catch_up_product.apply(args=[self.peak.pk])

        self.assertEqual(self.made(self.peak), [(RUN_TIME, 1), (RUN_TIME, 2)])


class ReopenedRunTests(RunChainTestCase):
    def setUp(self):
        super().setUp()
        self.start(self.daily, self.peak)
        self.close(self.run)

    def test_a_reopened_run_is_not_made_until_it_closes_but_its_outputs_stand(self):
        self.reopen(self.run)

        self.assertEqual(products.closed_runs(self.peak), [])
        products.edit(self.peak, graph=window_graph("ecmwf/daily", "tp", statistic="min"))
        self.assertEqual(products.plan(self.peak).retract, [])
        self.start(self.peak)
        self.assertEqual(self.made(self.peak), [(RUN_TIME, 1), (RUN_TIME, 2)])

    def test_a_corrected_step_runs_down_the_chain_when_the_run_closes_again(self):
        self.reopen(self.run)
        item = self.run_items[0]
        asset = item.assets.get()
        before = {i.pk: i.modified for i in Item.objects.filter(collection__derived_by=self.peak.engine_type)}
        asset.save()
        self.close(self.run)

        after = {i.pk: i.modified for i in Item.objects.filter(collection__derived_by=self.peak.engine_type)}
        self.assertEqual(before.keys(), after.keys())
        self.assertNotEqual(before, after)
        self.assertEqual(self.sweep()["input_stale"], 0)


class OutputsOfAReopenedRunTests(RunChainTestCase):
    """What was made of a run stands while it is open again, whatever a sweep finds; closing makes it anew."""

    def setUp(self):
        super().setUp()
        self.start(self.daily, self.peak)
        self.close(self.run)
        self.before = self.written()
        self.reopen(self.run)

    def written(self):
        found = Item.objects.filter(collection__derived_by__in=[self.daily.engine_type, self.peak.engine_type])
        return {item.pk: item.modified for item in found}

    def publish_a_change(self):
        """Another workflow for each; publishing marks what they made stale, and writes those Items for it."""
        products.edit(self.daily, graph=window_graph("ecmwf/aifs-tp", "tp", undo=True, statistic="max"))
        products.edit(self.peak, graph=window_graph("ecmwf/daily", "tp", statistic="min"))
        self.start(self.daily, self.peak)
        self.before = self.written()

    def assert_made_anew_once_closed(self):
        self.assertEqual(self.written(), self.before)
        self.close(self.run)
        after = self.written()
        self.assertEqual(after.keys(), self.before.keys())
        self.assertFalse(after.items() & self.before.items())

    def test_a_published_change_waits_for_it_to_close(self):
        self.publish_a_change()

        self.assertEqual(self.sweep()["input_stale"], 0)

        self.assert_made_anew_once_closed()

    def test_so_do_units_that_failed_lost_their_worker_or_were_not_ready(self):
        self.publish_a_change()
        past = timezone.now() - timedelta(days=1)
        for status in ("failed", "running", "not_ready"):
            with self.subTest(status):
                DerivationRun.objects.update(status=status, completed_at=past, locked_at=past, failures=1)
                swept = self.sweep()
                self.assertEqual([swept[name] for name in ("retried", "reclaimed", "revived")], [0, 0, 0])

        self.assert_made_anew_once_closed()

    def test_so_does_a_later_version_of_a_process(self):
        from .test_process_versions import changed

        attempts = dict(DerivationRun.objects.values_list("pk", "attempts"))
        with changed("window_statistic"):
            self.assertEqual(self.sweep()["rebuilt"], 2)
            self.before = self.written()
            self.sweep()

            self.assertEqual(dict(DerivationRun.objects.values_list("pk", "attempts")), attempts)
            self.assert_made_anew_once_closed()

    def test_a_run_beside_it_is_swept_all_the_same(self):
        later, _ = publish_forecast_run(self.materializer, self.forecast, self.tp, RUN_TIME + timedelta(hours=12))
        self.close(later)
        self.before = self.written()
        products.mark_outputs_stale(self.peak)
        DerivationRun.objects.filter(engine_type=self.peak.engine_type).update(input_hash="")

        self.assertEqual(self.sweep()["input_stale"], 2)


class ChainOfThreeTests(RunChainTestCase):
    def setUp(self):
        super().setUp()
        self.third = self.make("third", window_graph("ecmwf/peak", "tp", statistic="max"))

    def test_a_run_goes_down_the_whole_chain(self):
        self.start(self.daily, self.peak, self.third)
        self.close(self.run)

        self.assertEqual(self.made(self.third), [(RUN_TIME, 1), (RUN_TIME, 2)])
        self.assertEqual(self.sweep()["missed"], 0)

    def test_one_reading_a_product_and_the_forecast_waits_for_both(self):
        both = self.make("both", window_graph("ecmwf/peak", "tp", statistic="max", also=("ecmwf/aifs-tp", "tp")))
        self.start(self.daily, self.peak, both)
        self.close(self.run)

        self.assertEqual(self.made(both), [(RUN_TIME, 1), (RUN_TIME, 2)])

    def test_a_later_run_is_made_beside_the_first(self):
        self.start(self.daily, self.peak, self.third)
        self.close(self.run)
        later, _ = publish_forecast_run(self.materializer, self.forecast, self.tp, RUN_TIME + timedelta(hours=12))
        self.close(later)

        self.assertEqual(len(self.made(self.third)), 4)


class RetentionTests(RunChainTestCase):
    """What retention takes from the middle of the chain withdraws nothing after it, and starts nothing."""

    def test_outputs_kept_past_what_they_were_made_from_survive_a_publish(self):
        from georiva.core import retention
        from georiva.core.models import Collection

        self.start(self.daily, self.peak)
        self.close(self.run)
        self.daily.refresh_from_db()
        self.peak.refresh_from_db()
        Collection.objects.filter(pk=self.peak.output_collection_id).update(retain_past_forecasts=True)
        Collection.objects.filter(pk=self.forecast.pk).update(retain_past_forecasts=True)
        with self.captureOnCommitCallbacks(execute=True):
            retention.prune(self.daily.output_collection, now=RUN_TIME + 5 * DAY)
        self.assertEqual(self.made(self.daily), [])
        self.assertEqual(self.made(self.peak), [(RUN_TIME, 1), (RUN_TIME, 2)])

        products.edit(self.peak, graph=window_graph("ecmwf/daily", "tp", statistic="min"))
        self.start(self.peak)
        self.sweep()

        self.assertEqual(self.made(self.peak), [(RUN_TIME, 1), (RUN_TIME, 2)])

    def test_a_run_the_first_holds_nothing_of_is_not_begun(self):
        self.close(self.run)
        self.start(self.daily)
        Item.objects.filter(collection=self.daily.output_collection).delete()

        self.assertEqual(products.units(self.peak), [])


class SaidInWordsTests(RunChainTestCase):
    def test_what_it_waits_for_is_said(self):
        self.assertIn("Daily", products.why_no_units(self.peak))
        self.start(self.daily)
        self.assertIn("Daily", products.why_no_units(self.peak))

    def test_a_product_making_no_forecast_is_refused_before_it_has_run(self):
        fixed = products.new_product(
            organisation=self.organisation,
            name="Mean",
            slug="mean",
            graph=window_graph("ecmwf/aifs-tp", "tp"),
            arguments={"range": ["2026-01-01T00:00:00Z", "2026-01-04T00:00:00Z"]},
            output_catalog=self.ecmwf,
            output_variable="tp",
        )
        reader = self.make("reader", window_graph("ecmwf/mean", "tp"))

        with self.assertRaises(ValidationError) as refused:
            products.validate(reader)

        self.assertIn(f"{fixed.name}, which is not", " ".join(refused.exception.messages))


class MissingDayTests(RunChainTestCase):
    """The first product's day 1 is never made: the run lacks that day's first step."""

    def setUp(self):
        super().setUp()
        self.highest = self.make("highest", window_graph("ecmwf/aifs-tp", "tp", statistic="max"))
        self.reader = self.make("reader", window_graph("ecmwf/highest", "tp", statistic="max"))
        self.run_items[0].delete()
        self.start(self.highest, self.reader)
        self.close(self.run)

    def test_it_holds_up_the_same_day_of_the_second_only(self):
        self.assertEqual(self.made(self.highest), [(RUN_TIME, 2)])
        self.assertEqual(self.made(self.reader), [(RUN_TIME, 2)])

    def test_a_correction_to_the_next_day_still_reaches_the_second(self):
        before = Item.objects.get(collection__derived_by=self.reader.engine_type).modified
        self.run_items[-1].assets.get().save()

        self.sweep()
        self.sweep()

        self.assertEqual(self.made(self.reader), [(RUN_TIME, 2)])
        self.assertGreater(Item.objects.get(collection__derived_by=self.reader.engine_type).modified, before)
