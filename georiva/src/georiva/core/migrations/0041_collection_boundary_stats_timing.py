import django.contrib.postgres.fields
from django.db import migrations, models

import georiva.core.models.collection


def keep_computing(apps, schema_editor):
    """A collection with levels computes its area statistics as data arrives today, and goes on doing so."""
    Collection = apps.get_model("georivacore", "Collection")
    Collection.objects.exclude(boundary_stats_levels=None).exclude(boundary_stats_levels=[]).update(
        boundary_stats_timing="on_arrival"
    )


class Migration(migrations.Migration):
    dependencies = [
        ("georivacore", "0040_alter_collection_timeseries_route_help_text"),
    ]

    operations = [
        migrations.AddField(
            model_name="collection",
            name="boundary_stats_timing",
            field=models.CharField(
                choices=[("off", "Off"), ("on_arrival", "As data arrives")],
                default="off",
                help_text=(
                    "Off computes no area statistics and offers no area map. As data arrives computes them for every "
                    "file saved, at the boundary levels chosen."
                ),
                max_length=10,
                verbose_name="When area statistics are computed",
            ),
        ),
        migrations.AlterField(
            model_name="collection",
            name="boundary_stats_levels",
            field=django.contrib.postgres.fields.ArrayField(
                base_field=models.IntegerField(choices=[(1, "Level 1"), (2, "Level 2"), (3, "Level 3")]),
                blank=True,
                default=georiva.core.models.collection.default_adm_levels,
                help_text=(
                    "Administrative boundary levels for zonal statistics. 1 = region, 2 = district, "
                    "3 = sub-district. Stats are computed for all selected levels."
                ),
                null=True,
            ),
        ),
        migrations.RunPython(keep_computing, migrations.RunPython.noop),
    ]
