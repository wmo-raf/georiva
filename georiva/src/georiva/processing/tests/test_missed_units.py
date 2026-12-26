"""A unit whose arrival was lost, or came while its product was paused, is made all the same (#1078, bugs 5 to 7).

A dekadal anomaly is run per arriving dekad. What an arrival queues is the queue's: a unit is queued once,
however often the sweep looks, until a worker takes it up.
"""

from datetime import UTC, datetime, timedelta
from unittest import mock

import numpy as np
from django.utils import timezone

from georiva.core.models import Item
from georiva.events.context import ensure_context
from georiva.ingestion.models import RunIngestion
from georiva.processing import products
from georiva.processing.invocation import sweep_stale_units
from georiva.processing.models import DerivationRun, DerivedProduct
from georiva.processing.tasks import catch_up_product, sweep_derivations
from georiva.processing.testing import run_queued_unit

from .test_arrival_products import ArrivalTestCase
from .test_threshold_products import ThresholdProductTestCase, inline_unit_tasks
from .workflow_data import (
    ARRIVING,
    CHIRPS_REFERENCE,
    RUN_TIME,
    arrive,
    publish_forecast_run,
    reduce_over_t,
)

NEXT = datetime(2022, 6, 21, tzinfo=UTC)
QUEUE = "georiva.processing.tasks.run_unit_task.delay"


def broker_down():
    return mock.patch(QUEUE, side_effect=ConnectionError("Redis is unreachable"))


class MissedArrivalTestCase(ArrivalTestCase):
    """The anomaly live and made for every dekad there: one unit per dekad, of the absolute anomaly only.
    Two years of dekads are kept, to run few units."""

    def setUp(self):
        super().setUp()
        Item.objects.filter(collection=self.rainfall, time__year__lt=2020).delete()
        self.make_normal()
        self.anomaly.arguments["relative"] = [False]
        self.anomaly.save()
        products.start(self.anomaly)
        self.anomaly.refresh_from_db()

    def made(self, moment=ARRIVING):
        return self.outputs().filter(time=moment).exists()

    def arrive(self, moment=ARRIVING):
        return arrive(self.materializer, self.rainfall, self.precip, moment)

    def sweep(self):
        return sweep_derivations.apply().get()

    def correct(self):
        """The last dekad there, published again with other values."""
        item = Item.objects.filter(collection=self.rainfall).latest("time")
        self.materializer.materialize_variable(
            item=item,
            variable=self.precip,
            data=CHIRPS_REFERENCE["value"] + 5,
            bounds=item.bounds,
            crs="EPSG:4326",
            timestamp=item.time,
        )
        return item


class LostArrivalTests(MissedArrivalTestCase):
    def test_a_period_whose_dispatch_failed_is_made_by_the_sweep(self):
        with broker_down():
            self.arrive()
        self.assertFalse(self.made())

        self.assertEqual(self.sweep()["missed"], 1)
        self.assertTrue(self.made())
        self.assertEqual(self.sweep()["missed"], 0)

    def test_a_period_never_announced_is_made_by_the_sweep(self):
        """The worker died between committing the period and saying so."""
        with mock.patch("georiva.ingestion.domain_signals.items_published.send"):
            self.arrive()

        self.assertEqual(self.sweep()["missed"], 1)
        self.assertTrue(self.made())

    def test_nothing_missed_is_nothing_to_queue(self):
        with mock.patch(QUEUE) as delay:
            swept = self.sweep()
        delay.assert_not_called()
        self.assertEqual(swept["missed"], 0)

    def test_one_product_that_cannot_run_does_not_stop_anothers_arrivals(self):
        other = products.new_product(
            organisation=self.organisation,
            name="Second anomaly",
            slug="second-anomaly",
            graph=self.anomaly.graph,
            arguments=self.anomaly.arguments,
            run_mode=DerivedProduct.RunMode.PER_ARRIVAL,
            variants=self.anomaly.variants,
            output_catalog=self.chirps,
            output_variable="precip",
        )
        products.start(other)

        def refused_for_the_first(**kwargs):
            if kwargs["engine_type"] == self.anomaly.engine_type:
                raise ConnectionError("Redis is unreachable")
            return run_queued_unit(**kwargs)

        with mock.patch(QUEUE, side_effect=refused_for_the_first):
            self.arrive()

        self.assertTrue(self.outputs("second-anomaly").filter(time=ARRIVING).exists())

    def test_one_product_that_cannot_say_its_units_does_not_stop_the_sweep(self):
        with mock.patch("georiva.ingestion.domain_signals.items_published.send"):
            self.arrive()
        broken = products.new_product(
            organisation=self.organisation,
            name="Broken",
            slug="broken",
            graph=reduce_over_t("mean"),
            arguments={"range": ["2026-01-01T00:00:00Z", "2026-01-04T00:00:00Z"]},
            output_variable="t2m",
        )
        products.publish(broken)
        DerivedProduct.objects.filter(pk=broken.pk).update(run_mode="per_arrival", created=self.anomaly.created)
        real = products.unit_list.units

        def units(product, **kwargs):
            if product.pk == broken.pk:
                raise ValueError("its units cannot be told")
            return real(product, **kwargs)

        with mock.patch("georiva.processing.products.unit_list.units", side_effect=units):
            self.assertEqual(self.sweep()["missed"], 1)
        self.assertTrue(self.made())


class QueuedOnceTests(MissedArrivalTestCase):
    """What waits in the queue is not queued again by each sweep: a product may have thousands."""

    def test_a_unit_waiting_for_a_worker_is_not_queued_again(self):
        with mock.patch(QUEUE) as delay:
            self.arrive()
            self.sweep()
            self.sweep()
        self.assertEqual(delay.call_count, 1)

    def test_nor_is_one_whose_input_changed(self):
        with mock.patch("georiva.ingestion.domain_signals.items_published.send"):
            self.correct()
        with mock.patch(QUEUE) as delay:
            self.assertEqual(sweep_stale_units(), 1)
            self.assertEqual(sweep_stale_units(), 0)
        self.assertEqual(delay.call_count, 1)

    def test_one_the_queue_lost_is_queued_again(self):
        with mock.patch(QUEUE):
            self.arrive()
        past = timezone.now() - DerivationRun.QUEUED_FOR - timedelta(minutes=1)
        DerivationRun.objects.filter(status=DerivationRun.Status.PENDING).update(queued_at=past)

        self.assertEqual(self.sweep()["missed"], 1)
        self.assertTrue(self.made())

    def test_one_refused_the_lock_may_be_queued_again(self):
        """Its message is gone, whatever came of it: a correction arriving mid-run is the next sweep's."""
        found = DerivationRun.objects.filter(engine_type=self.anomaly.engine_type).first()
        DerivationRun.objects.filter(pk=found.pk).update(
            status=DerivationRun.Status.RUNNING, locked_at=timezone.now(), queued_at=timezone.now()
        )
        run_queued_unit(engine_type=found.engine_type, unit=found.unit_key)

        found.refresh_from_db()
        self.assertEqual((found.status, found.queued_at), (DerivationRun.Status.RUNNING, None))


class ResumedTests(MissedArrivalTestCase):
    """A product resumed makes what it would have made had it not been paused."""

    def catch_up(self):
        with self.captureOnCommitCallbacks() as committed:
            products.resume(self.anomaly)
        self.assertEqual(len(committed), 1)
        with mock.patch.object(catch_up_product, "delay", side_effect=lambda pk: catch_up_product.apply(args=[pk])):
            committed[0]()

    def test_periods_that_arrived_while_it_was_paused_are_made(self):
        products.pause(self.anomaly)
        self.arrive()
        self.arrive(NEXT)
        self.assertFalse(self.made())

        self.catch_up()

        self.assertTrue(self.made())

    def test_one_queued_before_it_was_paused_is_made(self):
        with mock.patch(QUEUE) as delay:
            self.arrive()
        products.pause(self.anomaly)
        run_queued_unit(**delay.call_args.kwargs)
        self.assertFalse(self.made())

        self.catch_up()

        self.assertTrue(self.made())

    def test_an_output_whose_input_was_corrected_meanwhile_is_made_again(self):
        products.pause(self.anomaly)
        item = self.correct()
        made = self.outputs().get(time=item.time)
        before = self.field(made)

        self.catch_up()

        self.assertFalse(np.allclose(self.field(self.outputs().get(time=item.time)), before, equal_nan=True))

    def test_an_output_whose_input_was_deleted_meanwhile_is_withdrawn(self):
        products.pause(self.anomaly)
        item = Item.objects.filter(collection=self.rainfall).latest("time")
        moment = item.time
        with self.captureOnCommitCallbacks(execute=True):
            item.delete()
        self.assertTrue(self.made(moment))

        self.catch_up()

        self.assertFalse(self.made(moment))

    def test_an_output_deleted_meanwhile_is_made_again(self):
        products.pause(self.anomaly)
        item = self.outputs().latest("time")
        moment = item.time
        item.delete()

        self.catch_up()

        self.assertTrue(self.made(moment))

    def test_a_unit_that_failed_for_good_is_tried_again(self):
        found = DerivationRun.objects.filter(engine_type=self.anomaly.engine_type).first()
        found.mark_failed("the disk was full")
        DerivationRun.objects.filter(pk=found.pk).update(failures=99)
        products.pause(self.anomaly)

        self.catch_up()

        found.refresh_from_db()
        self.assertNotEqual(found.status, DerivationRun.Status.FAILED)

    def test_what_is_current_is_left_alone(self):
        products.pause(self.anomaly)
        with mock.patch(QUEUE) as delay:
            self.catch_up()
        delay.assert_not_called()

    def test_resuming_works_with_the_broker_down(self):
        products.pause(self.anomaly)
        down = mock.patch.object(catch_up_product, "delay", side_effect=ConnectionError("Redis is unreachable"))
        with down, self.captureOnCommitCallbacks(execute=True):
            products.resume(self.anomaly)
        self.anomaly.refresh_from_db()
        self.assertEqual(self.anomaly.state, DerivedProduct.State.LIVE)


class RunClosedWhilePausedTests(ThresholdProductTestCase):
    def test_a_run_that_closed_while_it_was_paused_is_made(self):
        self.start()
        later = RUN_TIME + timedelta(hours=12)
        products.pause(self.product)
        run, _ = publish_forecast_run(self.materializer, self.forecast, self.tp, later)
        run.close(RunIngestion.Closer.MANUAL)
        products.resume(self.product)

        with inline_unit_tasks(), ensure_context(actor="test"):
            catch_up_product.apply(args=[self.product.pk])

        self.product.refresh_from_db()
        self.assertTrue(Item.objects.filter(collection=self.product.output_collection, reference_time=later).exists())
