"""A deployment that ran virtual Zarr loses it cleanly on migrate (#905, ADR 0058).

The app is gone, so its tables, its beat entries and its per-Variable repos on the
zarr bucket are left behind by everything but this migration. The test builds that
leftover state on a database that never had it, runs the migration's step, and
looks at what remains: the tables, the repos and the sweep are gone, and the zarr
bucket and everything else in it stay.
"""

import importlib
import os
import shutil
import tempfile

from django.apps import apps
from django.conf import settings
from django.db import connection
from django.test import TestCase, override_settings

from georiva.core.models import Catalog, Collection, Unit, Variable
from georiva.core.storage import Bucket, BucketType
from georiva.organisations.testing import make_organisation

migration = importlib.import_module("georiva.core.migrations.0036_forget_virtual_zarr")

MANIFESTS = "georivavirtualzarr_virtualzarrmanifest"
BUILD_LOGS = "georivavirtualzarr_virtualzarrbuildlog"


class ForgetVirtualZarrTests(TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="georiva-zarr-")
        self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)
        override = override_settings(
            STORAGES={
                **settings.STORAGES,
                "georiva-zarr": {
                    "BACKEND": "django.core.files.storage.FileSystemStorage",
                    "OPTIONS": {"location": self.tmp},
                },
            }
        )
        override.enable()
        self.addCleanup(override.disable)
        self.bucket = Bucket(BucketType.ZARR, "georiva-zarr")

        organisation = make_organisation("kmsa")
        catalog = Catalog.objects.create(organisation=organisation, name="NWP", slug="kmsa-nwp")
        collection = Collection.objects.create(catalog=catalog, name="Surface", slug="kmsa-nwp-surface")
        unit, _ = Unit.objects.get_or_create(symbol="C", defaults={"name": "Celsius"})
        self.t2 = Variable.objects.create(collection=collection, name="T2", slug="t2", source_unit=unit, unit=unit)
        self.rh = Variable.objects.create(collection=collection, name="RH", slug="rh2", source_unit=unit, unit=unit)

        with connection.cursor() as cursor:
            cursor.execute(
                f"CREATE TABLE {MANIFESTS} (id bigserial PRIMARY KEY, repo_path varchar(500) NOT NULL,"
                " variable_id bigint NOT NULL REFERENCES georivacore_variable (id) DEFERRABLE INITIALLY DEFERRED)"
            )
            cursor.execute(
                f"CREATE TABLE {BUILD_LOGS} (id bigserial PRIMARY KEY,"
                f" manifest_id bigint NOT NULL REFERENCES {MANIFESTS} (id) DEFERRABLE INITIALLY DEFERRED)"
            )
            # One manifest records its repo path; the other left it blank and derived it.
            cursor.execute(
                f"INSERT INTO {MANIFESTS} (repo_path, variable_id) VALUES (%s, %s), ('', %s) RETURNING id",
                ["kmsa/kmsa-nwp/kmsa-nwp-surface/t2/", self.t2.pk, self.rh.pk],
            )
            cursor.execute(f"INSERT INTO {BUILD_LOGS} (manifest_id) VALUES (%s)", [cursor.fetchone()[0]])
            cursor.execute(
                "INSERT INTO django_migrations (app, name, applied) VALUES (%s, '0001_initial', now())",
                ["georivavirtualzarr"],
            )
            # Those rows were committed long before the migration runs: no FK check may still be pending.
            cursor.execute("SET CONSTRAINTS ALL IMMEDIATE")

        from django_celery_beat.models import IntervalSchedule, PeriodicTask

        every_day = IntervalSchedule.objects.create(every=1, period=IntervalSchedule.DAYS)
        for name in ("sweep_virtual_zarr_pending", "gc_virtual_zarr_repos"):
            PeriodicTask.objects.create(
                name=f"georiva.virtual_zarr.{name}", task=f"georiva.virtual_zarr.tasks.{name}", interval=every_day
            )
        PeriodicTask.objects.create(name="keep me", task="georiva.core.tasks.something", interval=every_day)

        for key in (
            "kmsa/kmsa-nwp/kmsa-nwp-surface/t2/config.yaml",
            "kmsa/kmsa-nwp/kmsa-nwp-surface/t2/snapshots/ABC",
            "kmsa/kmsa-nwp/kmsa-nwp-surface/rh2/refs/branch.main/ref.json",
            "kmsa/kmsa-nwp/kmsa-nwp-surface/timeseries/keep.json",
        ):
            self._write(key)

    def _write(self, key):
        path = os.path.join(self.tmp, key)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w") as f:
            f.write("{}")

    def _drop_tables(self):
        with connection.cursor() as cursor:
            cursor.execute(f"DROP TABLE IF EXISTS {BUILD_LOGS}, {MANIFESTS} CASCADE")

    def _forget(self):
        with connection.schema_editor() as schema_editor:
            migration.forget_virtual_zarr(apps, schema_editor, bucket=self.bucket)

    def test_the_tables_and_their_migration_history_are_dropped(self):
        self._forget()

        tables = connection.introspection.table_names()
        self.assertNotIn(MANIFESTS, tables)
        self.assertNotIn(BUILD_LOGS, tables)
        with connection.cursor() as cursor:
            cursor.execute("SELECT count(*) FROM django_migrations WHERE app = 'georivavirtualzarr'")
            self.assertEqual(cursor.fetchone()[0], 0)

    def test_each_variables_repo_is_removed_and_the_bucket_keeps_the_rest(self):
        self._forget()

        self.assertEqual(self.bucket.list_keys("kmsa/kmsa-nwp/kmsa-nwp-surface/t2"), [])
        self.assertEqual(self.bucket.list_keys("kmsa/kmsa-nwp/kmsa-nwp-surface/rh2"), [])
        self.assertEqual(
            self.bucket.list_keys("kmsa"),
            ["kmsa/kmsa-nwp/kmsa-nwp-surface/timeseries/keep.json"],
        )

    def test_the_sweep_and_retention_leave_the_beat_schedule(self):
        from django_celery_beat.models import PeriodicTask

        self._forget()

        self.assertFalse(PeriodicTask.objects.filter(task__contains="virtual_zarr").exists())
        self.assertTrue(PeriodicTask.objects.filter(name="keep me").exists())

    def test_a_database_that_never_had_virtual_zarr_is_left_alone(self):
        self._drop_tables()
        with connection.cursor() as cursor:
            cursor.execute("DELETE FROM django_migrations WHERE app = 'georivavirtualzarr'")

        self._forget()

        self.assertEqual(len(self.bucket.list_keys("kmsa")), 4)
