from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("georivacore", "0039_collection_timeseries_chunk_override"),
    ]

    operations = [
        migrations.AlterField(
            model_name="collection",
            name="timeseries_route",
            field=models.CharField(
                choices=[("direct", "Direct"), ("full_zarr", "Full Zarr")],
                default="direct",
                help_text=(
                    "Direct reads a timeseries from each file in the requested window. Full Zarr also keeps a "
                    "time-chunked copy of the values, written as each forecast run closes or, for a collection "
                    "without runs, as each calendar period ends, so long series read fast; what the copy does not "
                    "hold yet is still read directly."
                ),
                max_length=10,
                verbose_name="Timeseries route",
            ),
        ),
    ]
