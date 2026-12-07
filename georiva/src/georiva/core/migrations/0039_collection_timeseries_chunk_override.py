from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("georivacore", "0038_variable_in_timeseries_store"),
    ]

    operations = [
        migrations.AddField(
            model_name="collection",
            name="timeseries_chunk_period",
            field=models.CharField(
                blank=True,
                choices=[("day", "Day"), ("month", "Month"), ("year", "Year")],
                default="",
                help_text=(
                    "Advanced, for a collection without forecast runs: the calendar period one chunk of the "
                    "timeseries store spans. Leave blank to let GeoRiva choose from the collection's cadence."
                ),
                max_length=5,
                verbose_name="Timeseries store period",
            ),
        ),
        migrations.AddField(
            model_name="collection",
            name="timeseries_tile_height",
            field=models.PositiveIntegerField(
                blank=True,
                help_text=(
                    "Advanced. The rows of the grid one chunk of the timeseries store spans. Leave blank, with the "
                    "width, to let GeoRiva choose a tile that keeps each chunk about 4–8 MB. Changing it rewrites "
                    "the store."
                ),
                null=True,
                verbose_name="Timeseries store tile height",
            ),
        ),
        migrations.AddField(
            model_name="collection",
            name="timeseries_tile_width",
            field=models.PositiveIntegerField(
                blank=True,
                help_text="Advanced. The columns of the grid one chunk of the timeseries store spans.",
                null=True,
                verbose_name="Timeseries store tile width",
            ),
        ),
    ]
