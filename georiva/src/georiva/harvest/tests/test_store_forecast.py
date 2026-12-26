"""
A harvested store with runs is a forecast (#760), and the wizard says so
rather than asking: the operator sees it as a fact of the data. Its forecast
horizon is filled from the lead times the store lists, wherever none is set (#851).
"""

from datetime import timedelta

from django.test import TestCase

from georiva.core.models import Collection

from .test_harvest_wizard import step
from .test_harvest_wizard_store import StoreWizardMixin
from .test_store_harvest import StoreFeedMixin, hours

FORECAST_SAID = "This is a forecast"


class TheWizardSaysAForecastIsOneTests(StoreWizardMixin, TestCase):
    def test_the_verdict_on_a_store_with_runs_says_it_is_a_forecast(self):
        self.reach_fields()

        self.assertContains(self.client.get(step(3)), FORECAST_SAID)

    def test_the_review_says_it_too_and_how_long_forecasts_stay(self):
        self.reach_fields()
        self.choose_temperature()

        page = self.client.get(step(5))

        self.assertContains(page, FORECAST_SAID)
        self.assertNotContains(page, 'name="is_forecast"')

    def test_an_analysis_store_is_not_said_to_be_one(self):
        self.arrays = {"precipitation": (("time", "latitude", "longitude"), (1, 721, 1440), {"unit": "°C"})}
        self.store(dimensions={"time": None, "latitude": 721, "longitude": 1440})
        self.reach_fields()
        self.choose_temperature()

        self.assertNotContains(self.client.get(step(3)), FORECAST_SAID)
        self.assertNotContains(self.client.get(step(5)), FORECAST_SAID)


class TheHarvestFillsTheHorizonTests(StoreFeedMixin, TestCase):
    def setUp(self):
        super().setUp()
        # Leads of 0, 3 and 6 hours: the fake store's three-hourly steps.
        self.upstream.steps_per_run = 3
        self.hold("temperature_2m", 0, 3)

    def horizon(self):
        return Collection.objects.get(pk=self.feed.collection.pk).forecast_horizon_hours

    def test_a_forecast_with_no_horizon_gets_the_furthest_lead_its_runs_expect(self):
        self.assertTrue(self.feed.collection.is_forecast)

        self.harvest()

        self.assertEqual(self.horizon(), 6)

    def test_an_array_the_store_holds_no_step_of_yet_still_counts(self):
        """The horizon is set once, and the arrays of a run land one after another (#1077)."""
        self.map_variable("wind_u_10m", "wind-u-10m")
        self.upstream.leads_of["wind_u_10m"] = [hours(3 * n) for n in range(9)]

        self.harvest()

        self.assertEqual(self.horizon(), 24)

    def test_a_lead_between_two_hours_is_rounded_up(self):
        """A horizon short of the furthest lead would say that step is not there; 30 minutes said 0 h (#1079)."""
        for minutes, expected in ((30, 1), (140, 3), (150, 3), (180, 3)):
            with self.subTest(minutes=minutes):
                Collection.objects.filter(pk=self.feed.collection.pk).update(forecast_horizon_hours=None)
                self.upstream.leads_of["temperature_2m"] = [timedelta(0), timedelta(minutes=minutes)]

                self.harvest()

                self.assertEqual(self.horizon(), expected)

    def test_a_horizon_already_set_is_left_as_it_is(self):
        Collection.objects.filter(pk=self.feed.collection.pk).update(forecast_horizon_hours=240)

        self.harvest()

        self.assertEqual(self.horizon(), 240)

    def test_a_collection_that_is_not_a_forecast_gets_none(self):
        Collection.objects.filter(pk=self.feed.collection.pk).update(is_forecast=False)

        self.harvest()

        self.assertIsNone(self.horizon())
