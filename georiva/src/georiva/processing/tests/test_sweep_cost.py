"""What the derivations sweep asks the database: of each product once, however many units it has (#1078)."""

from datetime import timedelta
from unittest import mock

from django.db import connection
from django.test.utils import CaptureQueriesContext

from georiva.processing import products
from georiva.processing.models import DerivationRun
from georiva.processing.tasks import sweep_derivations

from .test_arrival_products import ArrivalTestCase
from .test_run_chains import RunChainTestCase
from .workflow_data import RUN_TIME, publish_forecast_run


def queries(test) -> int:
    """How many queries a sweep with nothing to queue makes."""
    with mock.patch("georiva.processing.tasks.run_unit_task.delay") as delay:
        with CaptureQueriesContext(connection) as asked:
            sweep_derivations.apply().get()
    delay.assert_not_called()
    return len(asked)


class ArrivalSweepCostTests(ArrivalTestCase):
    """The anomaly of each dekad there: its normal, matched by slot, is what may hold it back."""

    def setUp(self):
        super().setUp()
        self.make_normal()
        self.anomaly.arguments["relative"] = [False]
        self.anomaly.save()
        products.start(self.anomaly)

    def cost(self, *, units, **state):
        runs = DerivationRun.objects.filter(engine_type=self.anomaly.engine_type)
        kept = list(runs.order_by("pk").values_list("pk", flat=True)[:units])
        self.assertEqual(len(kept), units)
        runs.exclude(pk__in=kept).update(produced_item=None)
        runs.filter(pk__in=kept).update(**state)
        return queries(self)

    def test_made_units_cost_no_more_the_more_there_are(self):
        many = self.cost(units=40)
        self.assertEqual(self.cost(units=4), many)

    def test_nor_do_failed_ones(self):
        many = self.cost(units=40, status="failed", failures=99)
        DerivationRun.objects.filter(status="failed").update(status="completed")
        self.assertEqual(self.cost(units=4, status="failed", failures=99), many)


class RunSweepCostTests(RunChainTestCase):
    def test_nor_do_the_runs_of_a_forecast(self):
        self.start(self.daily, self.peak)
        self.close(self.run)
        few = queries(self)
        for later in range(1, 5):
            run, _ = publish_forecast_run(
                self.materializer, self.forecast, self.tp, RUN_TIME + timedelta(hours=12 * later)
            )
            self.close(run)
        self.assertEqual(len(self.made(self.peak)), 10)

        self.assertEqual(queries(self), few)
