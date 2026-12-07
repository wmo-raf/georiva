from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("georivacore", "0036_forget_virtual_zarr"),
    ]

    operations = [
        migrations.AddField(
            model_name="collection",
            name="timeseries_route",
            field=models.CharField(
                choices=[("direct", "Direct"), ("full_zarr", "Full Zarr")],
                default="direct",
                help_text=(
                    "Direct reads a timeseries from each file in the requested window. Full Zarr also keeps a "
                    "time-chunked copy of the values, written as each forecast run closes, so long series read "
                    "fast; what the copy does not hold yet is still read directly."
                ),
                max_length=10,
                verbose_name="Timeseries route",
            ),
        ),
    ]
