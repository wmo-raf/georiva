"""A Variable can be left out of its Collection's Timeseries store (#911, ADR 0058).

Over the Timeseries API — what it answers and which COGs it opened — and over
the store's committed snapshot: which Variables have an array in it.
"""

from unittest import mock

from django.contrib.auth import get_user_model
from django.test import TestCase
from django.urls import reverse

from georiva.analysis.timeseries.tests import at
from georiva.core.models import Variable
from georiva.core.values.timeseries_store import repository
from georiva.timeseries_store.models import TimeseriesStore
from georiva.timeseries_store.tasks import update_timeseries_store

from .support import FullZarrCollectionMixin

RUN = at(1, 0)
NEXT = at(1, 12)
STEPS = {at(1, 0): 10.0, at(1, 6): 20.0, at(1, 12): 30.0}
EXPECTED = [("2026-03-01T00", 13.0), ("2026-03-01T06", 23.0), ("2026-03-01T12", 33.0)]


class VariableOptOutTests(FullZarrCollectionMixin, TestCase):
    """``t2`` is kept in the store; ``rh`` starts left out of it."""

    def setUp(self):
        super().setUp()
        self.rh = self.save_variable(
            Variable(
                collection=self.collection,
                name="Humidity",
                slug="rh",
                source_unit=self.variable.source_unit,
                unit=self.variable.unit,
                value_min=0,
                value_max=100,
                in_timeseries_store=False,
            )
        )
        self.add_run(RUN, STEPS)
        self.add_run(RUN, STEPS, variable=self.rh)
        self.close_run(RUN)
        self.opened.clear()

    def save_variable(self, variable):
        """Save ``variable`` as its Describe tab does, letting what it dispatches on commit run."""
        with self.captureOnCommitCallbacks(execute=True):
            variable.save()
        return variable

    def keep(self, variable, kept: bool):
        variable.in_timeseries_store = kept
        self.save_variable(variable)
        self.opened.clear()

    def point_of(self, variable, **params):
        return self.point(variable=f"nwp/surface/{variable.slug}", **params)

    def cogs_opened_of(self, variable) -> list[str]:
        return [key for key in self.opened if f"/{variable.slug}/" in key]

    def arrays_in_store(self) -> set[str]:
        import zarr

        store = TimeseriesStore.objects.get(collection=self.collection)
        session = repository(store.repo_path).readonly_session(snapshot_id=store.committed_snapshot_id)
        return set(zarr.open_group(session.store, mode="r").array_keys()) - {"reference_time", "step"}

    def test_a_variables_describe_tab_offers_keep_in_timeseries_store_on_by_default(self):
        self.client.force_login(get_user_model().objects.create_superuser("root", "r@x.com", "pw"))

        def field(variable):
            address = reverse("variable_settings", args=[self.collection.pk, variable.pk, "describe"])
            return self.client.get(address).context["form"]["in_timeseries_store"]

        self.assertEqual(field(self.variable).label, "Keep in timeseries store")
        self.assertTrue(field(self.variable).value())
        self.assertFalse(field(self.rh).value())
        self.assertTrue(Variable._meta.get_field("in_timeseries_store").default)

    def test_a_left_out_variable_is_read_directly_while_the_others_come_from_the_store(self):
        self.assertEqual(self.values(self.point_of(self.rh)), EXPECTED)
        self.assertEqual(len(self.cogs_opened_of(self.rh)), 3)

        self.assertEqual(self.values(self.point_of(self.variable)), EXPECTED)
        self.assertEqual(self.cogs_opened_of(self.variable), [])

    def test_a_left_out_variables_area_series_is_read_directly_and_matches_the_stores_for_a_kept_one(self):
        left_out = self.area(variable="nwp/surface/rh")
        self.assertEqual(len(self.cogs_opened_of(self.rh)), 3)

        kept = self.area()
        self.assertEqual(self.cogs_opened_of(self.variable), [])
        self.assertEqual(left_out.json()["data"], kept.json()["data"])

    def test_a_left_out_variable_has_no_array_in_the_store(self):
        self.assertEqual(self.arrays_in_store(), {"t2"})

    def test_keeping_a_variable_again_backfills_its_array_and_reads_it_from_the_store(self):
        self.keep(self.rh, True)

        self.assertEqual(self.arrays_in_store(), {"t2", "rh"})
        self.assertEqual(self.values(self.point_of(self.rh)), EXPECTED)
        self.assertEqual(self.opened, [])

    def test_until_its_backfill_is_written_a_kept_variable_is_read_directly(self):
        with mock.patch.object(update_timeseries_store, "delay"):
            self.keep(self.rh, True)

        self.assertEqual(self.values(self.point_of(self.rh)), EXPECTED)
        self.assertEqual(len(self.cogs_opened_of(self.rh)), 3)

    def test_leaving_a_variable_out_reads_it_directly_at_once_and_drops_its_array_in_the_next_commit(self):
        # Left out without a save of its own (as a bulk edit would): nothing is dispatched for it.
        Variable.objects.filter(pk=self.variable.pk).update(in_timeseries_store=False)

        self.assertEqual(self.values(self.point_of(self.variable)), EXPECTED)
        self.assertEqual(len(self.cogs_opened_of(self.variable)), 3)

        self.add_run(NEXT, {at(1, 12): 50.0})
        self.close_run(NEXT)

        self.assertEqual(self.arrays_in_store(), set())

    def test_leaving_a_variable_out_drops_its_array_when_the_store_updates(self):
        self.keep(self.variable, False)

        self.assertEqual(self.arrays_in_store(), set())
        self.assertEqual(self.values(self.point_of(self.variable)), EXPECTED)

    def test_a_new_variable_kept_from_the_start_is_read_from_the_store_once_its_run_is_written(self):
        wind = self.save_variable(
            Variable(
                collection=self.collection,
                name="Wind",
                slug="ws",
                source_unit=self.variable.source_unit,
                unit=self.variable.unit,
                value_min=0,
                value_max=50,
            )
        )
        self.add_run(NEXT, {at(1, 12): 50.0, at(2, 0): 60.0}, variable=wind)
        self.close_run(NEXT)
        self.opened.clear()

        self.assertEqual(self.values(self.point_of(wind)), [("2026-03-01T12", 53.0), ("2026-03-02T00", 63.0)])
        self.assertEqual(self.opened, [])
