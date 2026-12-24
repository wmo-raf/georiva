"""Files ingested before their times were recorded are judged as they were (#1074)."""

from datetime import UTC, datetime

from django.db import connection
from django.db.migrations.executor import MigrationExecutor
from django.test import TestCase

from georiva.organisations.testing import make_organisation

BEFORE = [("georivaingestion", "0031_file_ingestion_variables_written")]
AFTER = [("georivaingestion", "0032_written_variable")]


class WrittenVariableMigrationTests(TestCase):
    """The migration run over rows the historical models made, inside the test's transaction."""

    def migrate(self, targets):
        executor = MigrationExecutor(connection)
        executor.loader.build_graph()
        executor.migrate(targets)
        # Core's tables are not migrated, so its models are read as they stand now, not as they were then.
        core = executor.loader.graph.leaf_nodes("georivacore")
        return executor.loader.project_state([*targets, *core]).apps.get_model

    def test_each_variable_keeps_its_file_s_valid_times_as_a_range_there_and_back(self):
        old = self.migrate(BEFORE)
        catalog = old("georivacore", "Catalog").objects.create(
            organisation_id=make_organisation().pk, name="Models", slug="models", file_format="geotiff"
        )
        collection = old("georivacore", "Collection").objects.create(catalog=catalog, name="c", slug="c")
        unit = old("georivacore", "Unit").objects.create(name="Test unit", symbol="tu")
        variables = [
            old("georivacore", "Variable").objects.create(
                collection=collection, name=slug, slug=slug, source_unit=unit, unit=unit
            )
            for slug in ("t", "rain")
        ]
        start, end = datetime(2026, 1, 1, tzinfo=UTC), datetime(2026, 1, 2, tzinfo=UTC)
        files = old("georivaingestion", "FileIngestion").objects
        ended = files.create(bucket="sources", file_path="a", valid_time_start=start, valid_time_end=end)
        partial = files.create(bucket="sources", file_path="b")
        for file in (ended, partial):
            file.variables_written.set(variables)
        connection.check_constraints()

        new = self.migrate(AFTER)
        self.assertCountEqual(
            new("georivaingestion", "WrittenVariable").objects.values_list(
                "ingestion__file_path", "variable__slug", "times", "first_time", "last_time"
            ),
            [("a", "t", None, start, end), ("a", "rain", None, start, end)],
        )

        connection.check_constraints()
        back = self.migrate(BEFORE)
        ended = back("georivaingestion", "FileIngestion").objects.get(file_path="a")
        self.assertCountEqual(ended.variables_written.values_list("slug", flat=True), ["t", "rain"])
