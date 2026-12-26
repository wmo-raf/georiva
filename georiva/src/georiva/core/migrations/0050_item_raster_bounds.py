import django.contrib.postgres.fields
from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [("georivacore", "0049_variable_statistic_reset_hours")]

    operations = [
        migrations.AddField(
            model_name="item",
            name="raster_bounds",
            field=django.contrib.postgres.fields.ArrayField(
                base_field=models.FloatField(),
                blank=True,
                help_text=(
                    "The raster's own edges [west, south, east, north] in its CRS, where the bounding box differs"
                ),
                null=True,
                size=4,
            ),
        ),
        migrations.AlterField(
            model_name="item",
            name="bounds",
            field=django.contrib.postgres.fields.ArrayField(
                base_field=models.FloatField(),
                blank=True,
                help_text="Bounding box [west, south, east, north] in longitude and latitude",
                null=True,
                size=4,
            ),
        ),
        migrations.AlterField(
            model_name="item",
            name="crs",
            field=models.TextField(default="EPSG:4326"),
        ),
    ]
