"""Existing Collections keep computing their area statistics when the choice arrives (ADR 0065, #982)."""

from django.db import connection
from django.db.migrations.executor import MigrationExecutor
from django.test import TestCase

from georiva.organisations.testing import make_organisation

BEFORE = [("georivacore", "0040_alter_collection_timeseries_route_help_text")]
AFTER = [("georivacore", "0041_collection_boundary_stats_timing")]
ON_VIEW = [("georivacore", "0042_collection_boundary_stats_on_view")]


class BoundaryStatsTimingMigrationTests(TestCase):
    """The migration run forwards over rows the historical models made, inside the test's transaction."""

    def migrate(self, targets):
        executor = MigrationExecutor(connection)
        executor.loader.build_graph()
        executor.migrate(targets)
        return executor.loader.project_state(targets).apps

    def test_a_collection_with_levels_computes_as_data_arrives_and_one_without_is_off(self):
        old = self.migrate(BEFORE).get_model
        catalog = old("georivacore", "Catalog").objects.create(
            organisation_id=make_organisation().pk, name="Models", slug="models", file_format="geotiff"
        )
        for slug, fields in {
            "default": {},
            "one-level": {"boundary_stats_levels": [3]},
            "inactive": {"is_active": False},
            "no-level": {"boundary_stats_levels": []},
            "null": {"boundary_stats_levels": None},
        }.items():
            old("georivacore", "Collection").objects.create(catalog=catalog, name=slug, slug=slug, **fields)

        # The rows' foreign keys are checked now, not at commit: a table with checks pending cannot be altered.
        connection.check_constraints()

        new = self.migrate(AFTER).get_model

        self.assertEqual(
            dict(new("georivacore", "Collection").objects.values_list("slug", "boundary_stats_timing")),
            {
                "default": "on_arrival",
                "one-level": "on_arrival",
                "inactive": "on_arrival",
                "no-level": "off",
                "null": "off",
            },
        )

    def test_a_collection_computing_as_data_arrives_then_moves_to_on_view(self):
        old = self.migrate(AFTER).get_model
        catalog = old("georivacore", "Catalog").objects.create(
            organisation_id=make_organisation().pk, name="Models", slug="models", file_format="geotiff"
        )
        for timing in ("on_arrival", "off"):
            old("georivacore", "Collection").objects.create(
                catalog=catalog, name=timing, slug=timing, boundary_stats_timing=timing
            )
        connection.check_constraints()

        new = self.migrate(ON_VIEW).get_model

        self.assertEqual(
            dict(new("georivacore", "Collection").objects.values_list("slug", "boundary_stats_timing")),
            {"on_arrival": "on_view", "off": "off"},
        )
