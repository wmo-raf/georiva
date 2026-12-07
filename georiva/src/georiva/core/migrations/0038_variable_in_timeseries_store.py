from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("georivacore", "0037_collection_timeseries_route"),
    ]

    operations = [
        migrations.AddField(
            model_name="variable",
            name="in_timeseries_store",
            field=models.BooleanField(
                default=True,
                help_text=(
                    "On a collection whose timeseries route is Full Zarr, keep this variable's values in the "
                    "time-chunked copy, so its long series read fast. Turn it off for a variable nobody charts: "
                    "its series are then read directly from its files."
                ),
                verbose_name="Keep in timeseries store",
            ),
        ),
    ]
