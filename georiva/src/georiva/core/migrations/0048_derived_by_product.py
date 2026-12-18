"""Recipes are gone (ADR 0066): a collection a product writes says so in ``derived_by``."""

from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("georivacore", "0047_asset_format_geojson"),
    ]

    operations = [
        migrations.RenameField(model_name="collection", old_name="derived_by_recipe", new_name="derived_by"),
        migrations.AlterField(
            model_name="collection",
            name="derived_by",
            field=models.CharField(
                blank=True,
                default="",
                editable=False,
                help_text="The engine type of the derived product writing this collection (product:<id>), if one does.",
                max_length=100,
            ),
        ),
        migrations.AlterField(
            model_name="productpublished",
            name="origin",
            field=models.CharField(
                choices=[("ingested", "Ingested from a file"), ("derived", "Derived by a product")],
                default="ingested",
                max_length=10,
            ),
        ),
    ]
