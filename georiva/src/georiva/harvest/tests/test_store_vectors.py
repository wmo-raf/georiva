"""
A store harvest indexes a vector Variable over two of its mapped arrays (ADR 0048).

Wind speed and direction are not arrays of the store: they are a collection's
Variables computed from its u and v when read. The harvest gives such a
Variable a Store asset at each step where both of its arrays are held, and
judges it as it judges every other Store asset.
"""

import json

from django.core.exceptions import ValidationError
from django.test import TestCase
from django.urls import reverse
from django_redis import get_redis_connection

from georiva.core.machine_plane import remote_assets
from georiva.core.models import Asset, Collection, Unit, Variable
from georiva.harvest.models import VariableMapping
from georiva.harvest.upstream import CubeDimension
from georiva.organisations.testing import dial_org

from .support import assert_its_version_is_published
from .test_store_harvest import RUN_STEP_GRID, STORE, WHOLE_FIELD, StoreFeedMixin, hours
from .test_store_runs import STEPS, StoreRunsMixin

U, V = "wind_u_10m", "wind_v_10m"


class VectorFeedMixin(StoreFeedMixin):
    arrays = {
        "temperature_2m": (RUN_STEP_GRID, WHOLE_FIELD),
        U: (RUN_STEP_GRID, WHOLE_FIELD),
        V: (RUN_STEP_GRID, WHOLE_FIELD),
    }

    def setUp(self):
        super().setUp()
        self.u = self.map_variable(U, "wind-u-10m")
        self.v = self.map_variable(V, "wind-v-10m")

    def vector(self, slug="wind-speed-10m", transform=Variable.TransformType.VECTOR_MAGNITUDE, u=U, v=V):
        unit, _ = Unit.objects.get_or_create(symbol="m/s", defaults={"name": "Metres per second"})
        return Variable.objects.create(
            collection=self.feed.collection,
            slug=slug,
            name=slug.title(),
            source_unit=unit,
            unit=unit,
            transform_type=transform,
            sources=[
                {"type": "u_component", "value": {"source_name": u}},
                {"type": "v_component", "value": {"source_name": v}},
            ],
        )


class VectorHarvestTests(VectorFeedMixin, TestCase):
    def test_a_vector_variable_has_an_asset_wherever_both_its_arrays_are_held(self):
        speed = self.vector()
        self.hold(U, 0, 3, 6)
        self.hold(V, 0, 3)

        result = self.harvest()

        self.assertEqual(self.steps(speed), [(self.run, 0), (self.run, 3)])
        self.assertEqual(result.indexed, 3 + 2 + 2)

    def test_its_asset_points_at_the_store_and_names_no_array_of_its_own(self):
        speed = self.vector()
        self.hold(U, 0)
        self.hold(V, 0)

        self.harvest()

        asset = Asset.objects.get(variable=speed)
        self.assertEqual((asset.href, asset.format, asset.store_array), (STORE, Asset.Format.ZARR, ""))
        self.assertEqual(asset.harvested_by_id, self.feed.pk)
        # Both on the one item of that step, with u's and v's own assets.
        self.assertEqual(Asset.objects.filter(item=asset.item).count(), 3)

    def test_speed_and_direction_are_both_indexed(self):
        speed = self.vector()
        direction = self.vector("wind-direction-10m", Variable.TransformType.VECTOR_DIRECTION)
        self.hold(U, 0)
        self.hold(V, 0)

        self.harvest()

        self.assertEqual(self.steps(speed), [(self.run, 0)])
        self.assertEqual(self.steps(direction), [(self.run, 0)])

    def test_a_harvest_of_the_same_window_twice_changes_nothing(self):
        self.vector()
        self.hold(U, 0, 3)
        self.hold(V, 0, 3)
        self.harvest()
        before = list(Asset.objects.order_by("pk").values_list("pk", "modified"))

        result = self.harvest()

        self.assertEqual((result.indexed, result.updated, result.removed), (0, 0, 0))
        self.assertEqual(list(Asset.objects.order_by("pk").values_list("pk", "modified")), before)

    def test_a_step_one_of_its_arrays_no_longer_holds_loses_its_row(self):
        speed = self.vector()
        self.hold(U, 0, 3)
        self.hold(V, 0, 3)
        self.harvest()

        self.upstream.release(V, self.run + hours(3), run=self.run)
        self.harvest()

        self.assertEqual(self.steps(speed), [(self.run, 0)])
        self.assertEqual(self.steps(self.u), [(self.run, 0), (self.run, 3)])

    def test_a_vector_over_an_array_the_feed_does_not_map_is_not_indexed(self):
        VariableMapping.objects.filter(variable=self.v).delete()
        speed = self.vector()
        self.hold(U, 0)
        self.hold(V, 0)

        self.harvest()

        self.assertEqual(self.steps(speed), [])

    def test_a_passthrough_variable_with_no_mapping_is_not_indexed(self):
        unit = Unit.objects.get(symbol="°C")
        loose = Variable.objects.create(
            collection=self.feed.collection, slug="loose", name="Loose", source_unit=unit, unit=unit
        )
        self.hold(U, 0)
        self.hold(V, 0)

        self.harvest()

        self.assertEqual(self.steps(loose), [])


class VectorRunTests(VectorFeedMixin, StoreRunsMixin, TestCase):
    def hold_both(self):
        self.hold_run("temperature_2m")
        self.hold_run(U)
        self.hold_run(V)

    def test_a_run_its_arrays_hold_whole_closes_with_the_vector_whole_too(self):
        speed = self.vector()
        self.hold_both()

        self.harvest()

        self.assertTrue(self.record().is_complete)
        self.assertEqual(self.steps(speed), [(self.run, 3 * n) for n in range(STEPS)])

    def test_a_vector_declared_after_its_run_closed_is_completed_on_the_next_harvest(self):
        self.hold_both()
        self.harvest()
        self.assertTrue(self.record().is_complete)

        speed = self.vector()
        self.harvest()

        self.assertEqual(self.steps(speed), [(self.run, 3 * n) for n in range(STEPS)])
        self.assertTrue(self.record().is_complete)


class VectorOverAStatisticTests(VectorFeedMixin, StoreRunsMixin, TestCase):
    """A wind whose parts are statistics over the interval before each step,
    which no store holds at a run's first step (#1077, ADR 0051). The vector
    Variable is declared `instant`, as the wizard used to make every one."""

    def setUp(self):
        super().setUp()
        self.speed = self.vector()
        self.hold_run("temperature_2m")

    def declare(self, variable, statistic="mean", window="preceding_interval"):
        Variable.objects.filter(pk=variable.pk).update(time_statistic=statistic, statistic_window=window)

    def test_a_run_closes_though_the_vector_itself_is_declared_instant(self):
        self.declare(self.u)
        self.declare(self.v)
        self.hold(U, 3, 6)
        self.hold(V, 3, 6)

        self.harvest()

        self.assertTrue(self.record().is_complete)
        self.assertEqual(self.steps(self.speed), [(self.run, 3), (self.run, 6)])

    def test_it_has_no_row_at_a_first_step_either_of_its_parts_has_none_at(self):
        # The store holds a map there all the same, of zeros: a sum over nothing.
        self.hold_run(U)
        self.hold_run(V)
        self.harvest()
        self.assertEqual(self.steps(self.speed), [(self.run, 0), (self.run, 3), (self.run, 6)])

        self.declare(self.v)
        self.harvest(recheck=True)

        self.assertEqual(self.steps(self.v), [(self.run, 3), (self.run, 6)])
        self.assertEqual(self.steps(self.speed), [(self.run, 3), (self.run, 6)])
        self.assertTrue(self.record().is_complete)

    def test_a_run_missing_a_later_step_of_one_part_stays_open_naming_it(self):
        self.declare(self.u)
        self.declare(self.v)
        self.hold(U, 3, 6)
        self.hold(V, 3)

        self.harvest()

        self.assertTrue(self.record().is_open)
        self.assertEqual(self.record().shortfall_by_variable(), {self.v.pk: [hours(6)], self.speed.pk: [hours(6)]})

    def test_parts_with_different_statistics_make_a_vector_expected_where_both_are(self):
        # One part has a first step and the other does not, whichever way round.
        for statistic, plain in ((self.u, self.v), (self.v, self.u)):
            self.declare(statistic, "max")
            self.declare(plain, "instant", "")
            run = self.run - hours(6 if statistic == self.u else 12)
            self.hold_run("temperature_2m", run=run)
            self.hold(U, *((3, 6) if statistic == self.u else (0, 3, 6)), run=run)
            self.hold(V, *((3, 6) if statistic == self.v else (0, 3, 6)), run=run)

            self.harvest()

            self.assertTrue(self.record(run).is_complete)

    def test_a_vector_declared_a_statistic_over_plain_parts_is_not_expected_at_a_first_step(self):
        self.declare(self.speed)
        self.hold_run(U)
        self.hold_run(V)

        self.harvest()

        self.assertTrue(self.record().is_complete)
        self.assertEqual(self.steps(self.speed), [(self.run, 3), (self.run, 6)])

    def test_a_run_left_open_before_closes_at_the_next_scheduled_harvest(self):
        # Its parts declared instant, the vector is expected at the first step, as it was by mistake before.
        self.hold(U, 3, 6)
        self.hold(V, 3, 6)
        self.harvest()
        self.assertIn(hours(0), self.record().shortfall_by_variable()[self.speed.pk])

        self.declare(self.u)
        self.declare(self.v)
        self.harvest()

        self.assertTrue(self.record().is_complete)


class VectorVariableCleanTests(VectorFeedMixin, TestCase):
    """A vector Variable of a store collection names two of the feed's mapped arrays."""

    def unsaved(self, sources, transform=Variable.TransformType.VECTOR_MAGNITUDE):
        unit = Unit.objects.get(symbol="°C")
        return Variable(
            collection=self.feed.collection,
            slug="wind-speed-10m",
            name="Wind speed",
            source_unit=unit,
            unit=unit,
            transform_type=transform,
            sources=[{"type": kind, "value": {"source_name": name}} for kind, name in sources],
        )

    def errors(self, variable) -> str:
        with self.assertRaises(ValidationError) as refused:
            variable.clean()
        return " ".join(refused.exception.message_dict.get("sources", []))

    def test_one_over_two_mapped_arrays_is_clean(self):
        self.unsaved([("u_component", U), ("v_component", V)]).clean()

    def test_one_missing_its_v_is_refused(self):
        self.assertIn("v_component", self.errors(self.unsaved([("u_component", U)])))

    def test_one_over_an_array_the_feed_does_not_map_is_refused_naming_it(self):
        said = self.errors(self.unsaved([("u_component", U), ("v_component", "wind_v_100m")]))

        self.assertIn("wind_v_100m", said)

    def test_a_passthrough_variable_of_a_store_collection_still_needs_no_source(self):
        self.unsaved([], transform=Variable.TransformType.PASSTHROUGH).clean()

    def test_a_mapped_variable_cannot_be_made_a_vector(self):
        # It shows its own array as it is: a transform on it would be ignored by every reader.
        self.u.transform_type = Variable.TransformType.VECTOR_MAGNITUDE
        self.u.sources = [
            {"type": "u_component", "value": {"source_name": U}},
            {"type": "v_component", "value": {"source_name": V}},
        ]

        with self.assertRaises(ValidationError) as refused:
            self.u.clean()

        self.assertIn("transform_type", refused.exception.message_dict)

    def test_one_over_parts_stored_in_different_units_is_refused(self):
        kelvin, _ = Unit.objects.get_or_create(symbol="K", defaults={"name": "Kelvin"})
        Variable.objects.filter(pk=self.v.pk).update(source_unit=kelvin)

        for transform in (Variable.TransformType.VECTOR_MAGNITUDE, Variable.TransformType.VECTOR_DIRECTION):
            with self.subTest(transform):
                said = self.errors(self.unsaved([("u_component", U), ("v_component", V)], transform=transform))
                self.assertIn("unit", said)

    def test_a_speed_stored_in_another_unit_than_its_parts_is_refused(self):
        speed = self.unsaved([("u_component", U), ("v_component", V)])
        speed.source_unit = speed.unit = Unit.objects.get_or_create(symbol="K", defaults={"name": "Kelvin"})[0]

        with self.assertRaises(ValidationError) as refused:
            speed.clean()

        self.assertIn("source_unit", refused.exception.message_dict)


class VectorPublishedEntryTests(VectorFeedMixin, TestCase):
    """What Titiler is told of a vector Store asset: the store, and the two arrays it is computed from."""

    def setUp(self):
        super().setUp()
        self.speed = self.vector()
        self.hold(U, 0)
        self.hold(V, 0)
        self.harvest()

    def test_its_entry_names_its_u_and_v_and_which_quantity_it_is(self):
        entry = remote_assets.remote_source(self.speed, self.run, self.run)

        self.assertEqual(
            entry,
            {
                "store": STORE,
                "vector": {"u": U, "v": V, "transform": "vector_magnitude"},
                "chunk_locations": {},
                "allow_http": False,
            },
        )

    def test_an_arrays_entry_still_names_its_array(self):
        entry = remote_assets.remote_source(self.u, self.run, self.run)

        self.assertEqual(entry["array"], U)
        self.assertNotIn("vector", entry)

    def test_the_harvest_publishes_the_entry_to_the_variables_hash(self):
        published = get_redis_connection("default").hget(
            remote_assets.variable_key(self.speed), remote_assets.timestep_field(self.run, self.run)
        )

        self.assertEqual(json.loads(published)["vector"]["v"], V)

    def test_a_vector_computed_from_another_array_has_a_version_of_its_new_data(self):
        """Its rows are rewritten with no save, and no harvest rewrites them (#1080)."""
        mapping = VariableMapping.objects.get(variable=self.u)
        mapping.asset_key = "wind_u_100m"
        with self.captureOnCommitCallbacks(execute=True):
            mapping.save()

        for asset in Asset.objects.filter(variable=self.speed):
            assert_its_version_is_published(self, asset)


class VectorStacTests(VectorFeedMixin, TestCase):
    def test_stac_names_the_two_arrays_a_vector_asset_is_computed_from(self):
        dial_org(self.client, self.organisation.slug)
        self.vector()
        self.hold(U, 0)
        self.hold(V, 0)
        self.harvest()
        Collection.objects.filter(pk=self.feed.collection.pk).update(visibility=Collection.Visibility.PUBLIC)

        response = self.client.get(reverse("stac:items", args=["gfs", self.feed.collection.slug, "wind-speed-10m"]))

        self.assertEqual(response.status_code, 200, response.content)
        asset = response.json()["features"][0]["assets"]["wind-speed-10m_zarr"]
        self.assertEqual(asset["href"], STORE)
        self.assertNotIn("georiva:array", asset)
        self.assertEqual(asset["georiva:vector"], {"u": U, "v": V, "transform": "vector_magnitude"})


ENSEMBLE_GRID = ("init_time", "lead_time", "ensemble_member", "latitude", "longitude")
#: The control's u and v, as their Variables are mapped and named (#830).
U0, V0 = (f'{path}{{"ensemble_member":0}}' for path in (U, V))
V1 = f'{V}{{"ensemble_member":1}}'


class VectorAtASelectionTests(VectorFeedMixin, TestCase):
    """A vector over arrays with an extra axis is computed from its u and v at one Selection, the same for both."""

    dimensions = {**StoreFeedMixin.dimensions, "ensemble_member": CubeDimension("ensemble_member", values=(0, 1))}
    arrays = {
        "temperature_2m": (RUN_STEP_GRID, WHOLE_FIELD),
        U: (ENSEMBLE_GRID, (1, 1, 1, 721, 1440)),
        V: (ENSEMBLE_GRID, (1, 1, 1, 721, 1440)),
    }

    def setUp(self):
        StoreFeedMixin.setUp(self)
        self.u = self.map_variable(U, "wind-u-10m", selection={"ensemble_member": 0})
        self.v = self.map_variable(V, "wind-v-10m", selection={"ensemble_member": 0})
        self.v1 = self.map_variable(V, "wind-v-10m-1", selection={"ensemble_member": 1})

    def test_its_asset_is_read_at_its_parts_selection(self):
        speed = self.vector(u=U0, v=V0)
        self.hold(U0, 0, 3)
        self.hold(V0, 0)

        self.harvest()

        asset = Asset.objects.get(variable=speed)
        self.assertEqual((asset.store_array, asset.store_selection), ("", {"ensemble_member": 0}))
        self.assertEqual(
            remote_assets.remote_source(speed, self.run, self.run),
            {
                "store": STORE,
                "vector": {"u": U, "v": V, "transform": "vector_magnitude"},
                "selection": {"ensemble_member": 0},
                "chunk_locations": {},
                "allow_http": False,
            },
        )

    def test_one_over_parts_at_two_selections_is_refused_and_not_indexed(self):
        unit = Unit.objects.get(symbol="°C")
        mixed = Variable(
            collection=self.feed.collection,
            slug="wind-speed-mixed",
            name="Wind speed",
            source_unit=unit,
            unit=unit,
            transform_type=Variable.TransformType.VECTOR_MAGNITUDE,
            sources=[
                {"type": "u_component", "value": {"source_name": U0}},
                {"type": "v_component", "value": {"source_name": V1}},
            ],
        )
        with self.assertRaises(ValidationError) as refused:
            mixed.clean()
        self.assertIn("ensemble member", " ".join(refused.exception.message_dict["sources"]))

        Variable.objects.bulk_create([mixed])  # as if made before the rule, by hand
        self.hold(U0, 0)
        self.hold(V1, 0)
        with self.assertLogs("georiva.harvest.harvester", "WARNING"):
            self.harvest()
        self.assertFalse(Asset.objects.filter(variable__slug="wind-speed-mixed").exists())
