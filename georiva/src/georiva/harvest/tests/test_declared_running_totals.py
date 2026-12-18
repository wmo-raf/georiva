"""Harvest Variables a store declares a running total of, kept as instant, are corrected (round 5).

A Variable created before setup took its array's declaration (#818) says `instant`
while its mapping keeps what the store says: a total since the run started. The
correction reads what was stored only, and leaves alone a Variable whose time
statistic an operator saved on its Time statistic tab.
"""

from django.apps import apps
from django.contrib.contenttypes.models import ContentType
from django.test import TestCase
from django.utils import timezone
from wagtail.models import ModelLogEntry

from georiva.core.models import Catalog, Collection, Unit, Variable
from georiva.harvest.declared_statistics import correct_running_totals
from georiva.harvest.models import HarvestFeed, VariableMapping
from georiva.organisations.testing import make_organisation

RUNNING_TOTAL = {"statistic": "sum", "window": "run_start"}


class CorrectRunningTotalsTests(TestCase):
    def setUp(self):
        organisation = make_organisation()
        mm, _ = Unit.objects.get_or_create(symbol="mm", defaults={"name": "Millimetres"})
        catalog = Catalog.objects.create(organisation=organisation, name="Forecasts", slug="forecasts")
        collection = Collection.objects.create(catalog=catalog, name="AIFS", slug="aifs")
        feed = HarvestFeed.objects.create(
            name="AIFS",
            catalog=catalog,
            upstream_url="https://stac.upstream.example/api",
            upstream_collection_id="aifs",
        )

        def variable(slug, declared=None, **fields):
            made = Variable.objects.create(
                collection=collection, slug=slug, name=slug, source_unit=mm, unit=mm, **fields
            )
            VariableMapping.objects.create(feed=feed, asset_key=slug, variable=made, store_declared=declared or {})
            return made

        self.total = variable("total_precipitation_run_total_surface", RUNNING_TOTAL)
        self.already = variable(
            "convective_precipitation_run_total_surface",
            RUNNING_TOTAL,
            time_statistic="sum",
            statistic_window="run_start",
        )
        self.interval = variable("precipitation_6hr", {"statistic": "sum", "window": "preceding_interval"})
        self.silent = variable("temperature_2m")
        self.chosen = variable("tp_operator", RUNNING_TOTAL)
        self.other_tab = variable("tp_renamed", RUNNING_TOTAL)
        kind = ContentType.objects.get_for_model(Variable)
        # An operator saved it as instant on its Time statistic tab: theirs is kept.
        ModelLogEntry.objects.create(
            content_type=kind,
            object_id=str(self.chosen.pk),
            label="tp_operator",
            action="wagtail.edit",
            timestamp=timezone.now(),
            data={"settings_tab": "time-statistic", "fields": ["time_statistic"]},
        )
        # A save on another tab says nothing of its time statistic.
        ModelLogEntry.objects.create(
            content_type=kind,
            object_id=str(self.other_tab.pk),
            label="tp_renamed",
            action="wagtail.edit",
            timestamp=timezone.now(),
            data={"settings_tab": "general", "fields": ["name"]},
        )

    def correct(self):
        return correct_running_totals(
            apps.get_model("georivacore", "Variable"),
            apps.get_model("georivaharvest", "VariableMapping"),
            apps.get_model("wagtailcore", "ModelLogEntry"),
            apps.get_model("contenttypes", "ContentType"),
        )

    def statistic(self, variable):
        variable.refresh_from_db()
        return variable.time_statistic, variable.statistic_window

    def test_an_instant_running_total_is_corrected_and_nothing_else(self):
        self.assertEqual(self.correct(), 2)
        self.assertEqual(self.statistic(self.total), ("sum", "run_start"))
        self.assertEqual(self.statistic(self.other_tab), ("sum", "run_start"))
        self.assertEqual(self.statistic(self.already), ("sum", "run_start"))
        # Only a running total is corrected; anything else the store declares stays the Variable's.
        self.assertEqual(self.statistic(self.interval), ("instant", ""))
        self.assertEqual(self.statistic(self.silent), ("instant", ""))

    def test_an_operators_time_statistic_is_kept(self):
        self.correct()
        self.assertEqual(self.statistic(self.chosen), ("instant", ""))

    def test_a_second_pass_changes_nothing(self):
        self.correct()
        self.assertEqual(self.correct(), 0)

    def test_the_mapping_no_longer_disagrees(self):
        self.correct()
        self.assertFalse(VariableMapping.objects.get(variable=self.total).store_disagrees)
