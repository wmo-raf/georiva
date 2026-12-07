"""Forget virtual Zarr on a deployment that ran it (#905, ADR 0058).

Timeseries are read directly now, and the ``georivavirtualzarr`` app is gone with
its migrations, so nothing else would clear what it left behind:

- each Variable's Icechunk repo on the zarr bucket, found from the manifest rows
  (the recorded ``repo_path``, or ``{org}/{catalog}/{collection}/{variable}/``
  where none was recorded). Only those prefixes are deleted; the zarr bucket and
  anything else in it stay, since the Timeseries store lives there too;
- its two tables and its rows in ``django_migrations``;
- its beat entries (the sweep and the daily retention pass).

A repo that cannot be deleted is logged by prefix and left; the migration goes on.
Raw SQL throughout: the app's models no longer exist, even as history. Stale
content types are left to ``georiva remove_stale_contenttypes``.

A build task still queued when this deploys names a task no worker registers any
more; Celery logs it as unregistered and discards it.
"""

import logging

from django.db import migrations

logger = logging.getLogger(__name__)

APP_LABEL = "georivavirtualzarr"
MANIFESTS = "georivavirtualzarr_virtualzarrmanifest"
BUILD_LOGS = "georivavirtualzarr_virtualzarrbuildlog"
TASK_PREFIX = "georiva.virtual_zarr."


def _repo_prefixes(cursor) -> list[str]:
    cursor.execute(
        f"""
        SELECT m.repo_path, o.slug, cat.slug, col.slug, v.slug
        FROM {MANIFESTS} m
        JOIN georivacore_variable v ON v.id = m.variable_id
        JOIN georivacore_collection col ON col.id = v.collection_id
        JOIN georivacore_catalog cat ON cat.id = col.catalog_id
        JOIN organisations_organisation o ON o.id = cat.organisation_id
        """
    )
    prefixes = set()
    for repo_path, *segments in cursor.fetchall():
        prefix = (repo_path or "/".join(segments)).strip("/")
        if prefix.count("/") >= 3:  # never wider than one Variable's prefix
            prefixes.add(prefix)
    return sorted(prefixes)


def _remove_repo(bucket, prefix: str) -> None:
    try:
        keys = bucket.list_keys(prefix)
        for key in keys:
            bucket.storage.delete(key)
        logger.info("Removed virtual-Zarr repo %s (%d objects)", prefix, len(keys))
    except Exception:
        logger.exception("Could not remove virtual-Zarr repo %s from the zarr bucket; delete it by hand", prefix)


def forget_virtual_zarr(apps, schema_editor, bucket=None):
    connection = schema_editor.connection
    tables = set(connection.introspection.table_names())

    with connection.cursor() as cursor:
        if MANIFESTS in tables:
            if bucket is None:
                from georiva.core.storage import storage

                bucket = storage.zarr
            for prefix in _repo_prefixes(cursor):
                _remove_repo(bucket, prefix)

        cursor.execute(f"DROP TABLE IF EXISTS {BUILD_LOGS}, {MANIFESTS} CASCADE")
        cursor.execute("DELETE FROM django_migrations WHERE app = %s", [APP_LABEL])

        if "django_celery_beat_periodictask" in tables:
            cursor.execute(
                "DELETE FROM django_celery_beat_periodictask WHERE task LIKE %s OR name LIKE %s",
                [TASK_PREFIX + "%", TASK_PREFIX + "%"],
            )
            if cursor.rowcount and "django_celery_beat_periodictasks" in tables:
                # A running beat reloads its schedule when this changes.
                cursor.execute("UPDATE django_celery_beat_periodictasks SET last_update = now() WHERE ident = 1")


class Migration(migrations.Migration):
    dependencies = [
        ("georivacore", "0035_download_access"),
        ("organisations", "__first__"),
    ]

    operations = [
        migrations.RunPython(forget_virtual_zarr, migrations.RunPython.noop, elidable=True),
    ]
