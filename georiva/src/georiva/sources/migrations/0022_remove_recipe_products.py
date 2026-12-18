"""Recipes are removed (ADR 0066): a feed no longer declares derived products.

Its derived products (``DerivedProduct`` with its pinned input and output
bindings) go, with the beat entry that ran the scheduled ones and the engine runs
recipes left. What those runs made stays as plain data. A derived product is a
``georivaprocessing.DerivedProduct`` now, owned by its organisation.
"""

from django.db import migrations

SCHEDULED_PRODUCTS_TASK = "georiva.sources.tasks.sweep_scheduled_products"


def forget_recipes(apps, schema_editor):
    connection = schema_editor.connection
    tables = set(connection.introspection.table_names())

    DerivationRun = apps.get_model("georivaprocessing", "DerivationRun")
    DerivationRun.objects.exclude(recipe_type__startswith="product:").delete()

    if "django_celery_beat_periodictask" in tables:
        with connection.cursor() as cursor:
            cursor.execute("DELETE FROM django_celery_beat_periodictask WHERE task = %s", [SCHEDULED_PRODUCTS_TASK])
            if cursor.rowcount and "django_celery_beat_periodictasks" in tables:
                # A running beat reloads its schedule when this changes.
                cursor.execute("UPDATE django_celery_beat_periodictasks SET last_update = now() WHERE ident = 1")


class Migration(migrations.Migration):
    dependencies = [
        ("georivasources", "0021_remove_derivedproductinput_tier"),
        ("georivaprocessing", "0014_derivedproduct_per_arrival"),
    ]

    operations = [
        migrations.RunPython(forget_recipes, migrations.RunPython.noop),
        migrations.DeleteModel(name="DerivedProductInput"),
        migrations.DeleteModel(name="DerivedProductOutput"),
        migrations.DeleteModel(name="DerivedProduct"),
    ]
