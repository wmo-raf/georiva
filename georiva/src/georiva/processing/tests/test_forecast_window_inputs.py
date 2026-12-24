"""A forecast's day is made from the whole of it, or not at all (#1078, bug 2)."""

from datetime import timedelta

from django.utils import timezone

from georiva.core import retention
from georiva.core.models import Item
from georiva.events.context import ensure_context
from georiva.ingestion.models import RunIngestion
from georiva.processing import products
from georiva.processing.invocation import sweep_stale_units
from georiva.processing.models import DerivationLink, DerivationRun
from georiva.processing.testing import run_units_inline

from .test_threshold_products import ThresholdProductTestCase
from .workflow_data import publish_forecast_run


class _RunUnderway(ThresholdProductTestCase):
    """A run that began 15 hours ago, its steps six-hourly from +6 h: two of its first day have passed."""

    def setUp(self):
        super().setUp()
        self.now = timezone.now()
        Item.objects.filter(collection=self.forecast).delete()
        RunIngestion.objects.filter(collection=self.forecast).delete()
        self.began = self.now.replace(minute=0, second=0, microsecond=0) - timedelta(hours=15)
        self.run, self.run_items = publish_forecast_run(self.materializer, self.forecast, self.tp, run_time=self.began)
        run_units_inline(self)

    def step(self, hours):
        return Item.objects.get(collection=self.forecast, reference_time=self.began, time=self.at(hours))

    def at(self, hours):
        return self.began + timedelta(hours=hours)

    def prune(self):
        with self.captureOnCommitCallbacks(execute=True), ensure_context(actor="test"):
            self.assertGreater(retention.prune(self.forecast, now=self.now), 0)

    def close_and_publish(self):
        self.run.close(RunIngestion.Closer.MANUAL)
        with ensure_context(actor="test", organisation_id=self.organisation.pk):
            products.start(self.product)
        self.product.refresh_from_db()

    def days_made(self):
        found = Item.objects.filter(collection__derived_by=self.product.engine_type).order_by("time")
        return [(item.time - self.began) // timedelta(days=1) for item in found]

    def sources(self, day):
        links = DerivationLink.objects.filter(derived_item__time=self.at(24 * day))
        times = links.values_list("source_item__time", flat=True)
        return sorted((time - self.began) // timedelta(hours=1) for time in times)


class NotMadeFromWhatIsLeftTests(_RunUnderway):
    def test_a_first_day_retention_has_begun_to_delete_is_not_made(self):
        self.prune()
        self.close_and_publish()

        self.assertEqual(self.days_made(), [2])

    def test_a_first_day_whose_first_step_has_not_come_waits_for_it(self):
        type(self.forecast).objects.filter(pk=self.forecast.pk).update(retain_past_forecasts=True)
        self.step(6).delete()
        self.close_and_publish()

        self.assertEqual(self.days_made(), [2])

    def test_a_first_step_as_far_from_the_start_as_the_steps_are_apart_is_the_first(self):
        self.close_and_publish()

        self.assertEqual(self.days_made(), [1, 2])

    def test_a_run_of_one_step_a_day_has_its_first_day(self):
        Item.objects.filter(collection=self.forecast).exclude(time__in=[self.at(24), self.at(48)]).delete()
        self.close_and_publish()

        self.assertEqual(self.days_made(), [1, 2])

    def test_a_later_first_step_is_the_first_where_every_run_begins_there(self):
        """A forecast that begins at +12 h, six-hourly after: said by its other runs."""
        type(self.forecast).objects.filter(pk=self.forecast.pk).update(retain_past_forecasts=True)
        earlier = self.began - timedelta(days=1)
        publish_forecast_run(self.materializer, self.forecast, self.tp, run_time=earlier)
        for start in (earlier, self.began):
            Item.objects.filter(reference_time=start, time=start + timedelta(hours=6)).delete()
        self.close_and_publish()

        self.assertEqual(self.days_made(), [1, 2])

    def test_the_steps_a_store_is_expected_to_hold_say_the_first(self):
        type(self.forecast).objects.filter(pk=self.forecast.pk).update(retain_past_forecasts=True)
        self.step(6).delete()
        self.run.expected_steps_by_variable = {str(self.tp.pk): [h * 3600 for h in (12, 18, 24, 30, 36, 42, 48)]}
        self.run.save()
        self.close_and_publish()

        self.assertEqual(self.days_made(), [1, 2])


class NotMadeAgainFromWhatIsLeftTests(_RunUnderway):
    def setUp(self):
        super().setUp()
        self.close_and_publish()
        self.first = Item.objects.get(collection=self.product.output_collection, time=self.at(24))
        self.made = self.first.modified

    def assert_kept(self):
        self.first.refresh_from_db()
        self.assertEqual(self.first.modified, self.made)
        self.assertEqual(sweep_stale_units(), 0)

    def test_an_output_is_kept_as_it_is_while_retention_deletes_its_steps(self):
        self.prune()

        self.assert_kept()
        self.assertEqual(DerivationRun.objects.get(produced_item=self.first).status, DerivationRun.Status.SKIPPED)

    def test_a_correction_to_a_step_left_does_not_make_it_from_what_is_left(self):
        self.prune()
        self.step(18).assets.get().save()

        self.assert_kept()

    def test_a_rebuild_keeps_it_too(self):
        self.prune()
        with ensure_context(actor="test", organisation_id=self.organisation.pk):
            products.run_units(self.product, rebuild=True)

        self.assertEqual(self.days_made(), [1, 2])
        self.assertEqual(self.sources(1), [18, 24])

    def test_a_step_an_admin_deletes_that_is_still_to_come_withdraws_it(self):
        with self.captureOnCommitCallbacks(execute=True), ensure_context(actor="test"):
            self.step(24).delete()

        self.assertEqual(self.days_made(), [])

    def test_a_past_output_goes_with_its_run_unless_past_forecasts_are_kept(self):
        output = self.product.output_collection
        type(output).objects.filter(pk=output.pk).update(retain_past_forecasts=True)
        self.now = self.at(30)
        self.prune()

        self.assertIn(1, self.days_made())

    def test_it_is_made_again_once_its_steps_are_back(self):
        self.prune()
        for hours in (6, 12):
            item = Item.objects.create(
                collection=self.forecast,
                reference_time=self.began,
                time=self.at(hours),
                bounds=self.run_items[0].bounds,
            )
            asset = self.step(18).assets.get()
            asset.pk, asset.item = None, item
            asset.save()

        self.assertGreaterEqual(sweep_stale_units(), 1)
        self.assertEqual(self.sources(1), [6, 12, 18, 24])
