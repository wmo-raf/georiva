"""Item lineage moves into processing, and the staging tier is forgotten (#1017, ADR 0066).

``DerivationLink`` lived in the ``georivastaging`` app so an edge could start at a
staged item. Products read published data only now, so an edge joins two Items and
the staging app is gone with its migrations. On a database that ran it:

- each link from a published Item is copied into the new table; a link from a
  staged item has no source left and is dropped;
- the staging app's tables and its rows in ``django_migrations`` are removed;
- its beat entry (``sweep_staging``) is removed.

Objects in the ``staging`` bucket are left where they are; nothing reads them now.
Raw SQL throughout: the staging models no longer exist, even as history.
"""

import django.db.models.deletion
from django.db import migrations, models

APP_LABEL = "georivastaging"
OLD_LINKS = "georivastaging_derivationlink"
STAGING_TABLES = (
    OLD_LINKS,
    "georivastaging_stagingasset",
    "georivastaging_stagingitem",
    "georivastaging_stagingcollection",
)
SWEEP_TASK = "georiva.ingestion.tasks.sweep_staging"


def forget_staging(apps, schema_editor):
    connection = schema_editor.connection
    tables = set(connection.introspection.table_names())
    new_links = apps.get_model("georivaprocessing", "DerivationLink")._meta.db_table

    with connection.cursor() as cursor:
        if OLD_LINKS in tables:
            cursor.execute(
                f"""
                INSERT INTO {new_links}
                    (derived_item_id, source_item_id, recipe_id, recipe_version, input_hash, created)
                SELECT derived_item_id, source_published_item_id, recipe_id, recipe_version, input_hash, created
                FROM {OLD_LINKS}
                WHERE source_published_item_id IS NOT NULL
                """
            )
        cursor.execute(f"DROP TABLE IF EXISTS {', '.join(STAGING_TABLES)} CASCADE")
        cursor.execute("DELETE FROM django_migrations WHERE app = %s", [APP_LABEL])

        if "django_celery_beat_periodictask" in tables:
            cursor.execute("DELETE FROM django_celery_beat_periodictask WHERE task = %s", [SWEEP_TASK])
            if cursor.rowcount and "django_celery_beat_periodictasks" in tables:
                # A running beat reloads its schedule when this changes.
                cursor.execute("UPDATE django_celery_beat_periodictasks SET last_update = now() WHERE ident = 1")


class Migration(migrations.Migration):
    dependencies = [
        ("georivaprocessing", "0007_alter_derivationrun_last_retry_reason"),
        ("georivacore", "0045_variable_has_area_map"),
    ]

    operations = [
        migrations.CreateModel(
            name="DerivationLink",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("recipe_id", models.CharField(max_length=100)),
                ("recipe_version", models.CharField(max_length=50)),
                ("input_hash", models.CharField(max_length=64)),
                ("created", models.DateTimeField(auto_now_add=True)),
                (
                    "derived_item",
                    models.ForeignKey(
                        help_text="The item this lineage edge describes",
                        on_delete=django.db.models.deletion.CASCADE,
                        related_name="derivation_links",
                        to="georivacore.item",
                    ),
                ),
                (
                    "source_item",
                    models.ForeignKey(
                        help_text="The input item it was derived from",
                        on_delete=django.db.models.deletion.CASCADE,
                        related_name="derived_into",
                        to="georivacore.item",
                    ),
                ),
            ],
            options={
                "indexes": [
                    models.Index(fields=["derived_item"], name="derivationlink_derived_idx"),
                    models.Index(fields=["source_item"], name="derivationlink_source_idx"),
                ],
            },
        ),
        migrations.RunPython(forget_staging, migrations.RunPython.noop, elidable=True),
    ]
