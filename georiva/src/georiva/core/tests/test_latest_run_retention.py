"""*Keep the latest run only* holds the latest complete run, and what is arriving after it (#1079, ADR 0026)."""

from datetime import timedelta

from django.test import TestCase
from django.urls import reverse
from django.utils import timezone

from georiva.core import retention
from georiva.core.models import Asset, Item
from georiva.core.tasks import prune_forecast_items
from georiva.ingestion.models import RunIngestion
from georiva.organisations.testing import dial_org, make_org_tree, make_organisation


class LatestRunCase(TestCase):
    """Three runs, twelve hours apart; ``run(0)`` is the oldest. Every step is still to come."""

    past_kept = False

    def setUp(self):
        self.tree = make_org_tree(make_organisation("kenya"))
        self.tree["item"].delete()
        self.collection = self.tree["collection"]
        self.collection.is_forecast = True
        self.collection.retain_past_forecasts = self.past_kept
        self.collection.retain_latest_run_only = True
        self.collection.save()
        self.now = timezone.now().replace(minute=0, second=0, microsecond=0)

    def run_time(self, n):
        return self.now - timedelta(hours=36 - 12 * n)

    def hold(self, n, *leads, closed=None):
        """Items of run ``n`` at ``leads`` hours from now, and its record where ``closed`` says how it stands."""
        for lead in leads:
            Item.objects.create(
                collection=self.collection, time=self.now + timedelta(hours=lead), reference_time=self.run_time(n)
            )
        if closed is None:
            return None
        run, _ = RunIngestion.record_file(self.collection, self.run_time(n))
        if closed:
            run.close(RunIngestion.Closer.QUIET_PERIOD)
        return run

    def held(self):
        """The runs left, by number, with how many items each has."""
        numbers = {self.run_time(n): n for n in range(3)}
        found = {}
        for reference_time in Item.objects.filter(collection=self.collection).values_list("reference_time", flat=True):
            n = numbers.get(reference_time)
            found[n] = found.get(n, 0) + 1
        return found

    def retires(self, n, lead=48):
        return retention.retires(
            self.collection,
            valid_time_end=self.now + timedelta(hours=lead),
            reference_time=self.run_time(n),
            now=timezone.now(),
        )


class WhichRunIsKeptTests(LatestRunCase):
    def test_the_previous_run_stays_until_the_new_one_is_complete(self):
        self.hold(0, 24, 48, 72, closed=True)
        run = self.hold(1, 24, closed=False)

        prune_forecast_items()

        self.assertEqual(self.held(), {0: 3, 1: 1})
        self.assertFalse(self.retires(0))

        run.close(RunIngestion.Closer.QUIET_PERIOD)
        prune_forecast_items()

        self.assertEqual(self.held(), {1: 1})
        self.assertTrue(self.retires(0))

    def test_nothing_is_dropped_while_no_run_is_complete(self):
        self.hold(0, 24, closed=False)
        self.hold(1, 24, closed=False)

        prune_forecast_items()

        self.assertEqual(self.held(), {0: 1, 1: 1})

    def test_a_run_opened_again_stops_the_previous_one_being_dropped(self):
        self.hold(0, 24, closed=True)
        self.hold(1, 24, closed=True)
        self.hold(1, 48, closed=False)

        prune_forecast_items()

        self.assertEqual(self.held(), {0: 1, 1: 2})

    def test_a_run_dropped_already_is_not_brought_back_when_the_newer_one_opens_again(self):
        self.hold(0, 24, closed=True)
        self.hold(1, 24, closed=True)
        prune_forecast_items()
        self.hold(1, 48, closed=False)

        self.assertTrue(self.retires(0))

    def test_an_older_run_that_arrives_late_is_dropped_complete_or_not(self):
        self.hold(2, 24, closed=True)
        self.hold(0, 24, closed=True)
        self.hold(1, 24, closed=False)

        prune_forecast_items()

        self.assertEqual(self.held(), {2: 1})

    def test_an_older_run_that_completes_late_does_not_displace_one_arriving(self):
        self.hold(0, 24, closed=True)
        self.hold(2, 24, closed=False)
        self.hold(1, 24, closed=True)

        prune_forecast_items()

        self.assertEqual(self.held(), {1: 1, 2: 1})

    def test_a_complete_run_with_nothing_left_drops_no_other(self):
        """A short run whose every step has passed, of a forecast whose other runs reach further."""
        self.hold(0, 24, closed=True)
        self.hold(1, -2, closed=True)

        prune_forecast_items()

        self.assertEqual(self.held(), {0: 1})

    def test_without_run_records_no_run_is_known_to_be_complete_and_none_is_dropped(self):
        self.hold(0, 24)
        self.hold(1, 24)

        prune_forecast_items()

        self.assertEqual(self.held(), {0: 1, 1: 1})
        self.assertFalse(self.retires(0))

    def test_runs_from_before_run_records_go_once_a_recorded_one_is_complete(self):
        self.hold(0, 24)
        self.hold(1, 24)
        self.hold(2, 24, closed=True)

        prune_forecast_items()

        self.assertEqual(self.held(), {2: 1})

    def test_items_of_no_run_are_not_an_older_run(self):
        self.hold(0, 24, closed=True)
        Item.objects.create(collection=self.collection, time=self.now + timedelta(hours=24))

        prune_forecast_items()

        self.assertEqual(self.held(), {None: 1, 0: 1})


class LatestRunWithPastKeptTests(LatestRunCase):
    """The two settings are independent: the latest run is held whole, its past steps too."""

    past_kept = True

    def test_older_runs_go_and_the_latest_keeps_its_past(self):
        self.hold(0, -6, 24, closed=True)
        self.hold(1, -6, 24, closed=True)

        prune_forecast_items()

        self.assertEqual(self.held(), {1: 2})
        self.assertTrue(self.retires(0))
        self.assertFalse(self.retires(1, lead=-6))

    def test_stac_serves_the_past_steps_kept(self):
        self.hold(1, -6, 24, closed=True)
        for item in Item.objects.filter(collection=self.collection):
            Asset.objects.create(
                item=item, variable=self.tree["variable"], href=f"{item.pk}.tif", format=Asset.Format.COG
            )
        dial_org(self.client, "kenya")
        slugs = [self.tree[name].slug for name in ("catalog", "collection", "variable")]

        listed = self.client.get(reverse("stac:items", args=slugs)).json()["features"]
        past = f"{self.run_time(1):%Y%m%dT%H%M%SZ}_{self.now - timedelta(hours=6):%Y%m%dT%H%M%SZ}"

        self.assertEqual(len(listed), 2)
        self.assertEqual(self.client.get(reverse("stac:item-detail", args=[*slugs, past])).status_code, 200)


class PruneCountTests(LatestRunCase):
    def test_the_task_counts_items_not_what_went_with_them(self):
        self.hold(0, -6, 24, closed=True)
        self.hold(1, 24, closed=True)
        for item in Item.objects.filter(reference_time=self.run_time(0)):
            for name in ("a", "b"):
                Asset.objects.create(
                    item=item,
                    variable=self.tree["variable"],
                    href=f"{name}{item.pk}.{name}",
                    format=Asset.Format.COG if name == "a" else Asset.Format.PNG,
                )

        self.assertEqual(prune_forecast_items(), "Pruned 2 forecast items")
