from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("georivatimeseriesstore", "0002_timeseriesstore_held_variables"),
    ]

    operations = [
        migrations.AddField(
            model_name="timeseriesstore",
            name="period",
            field=models.CharField(
                blank=True,
                default="",
                editable=False,
                help_text="For a collection without runs: the calendar period one time chunk spans (day, month or year).",
                max_length=10,
            ),
        ),
        migrations.AddField(
            model_name="timeseriesstore",
            name="committed_periods",
            field=models.JSONField(
                blank=True,
                default=dict,
                editable=False,
                help_text=(
                    "For a collection without runs: the periods committed in the store, each period's start "
                    "(ISO 8601) → the fingerprint of the assets written (how many, and when the newest last changed)."
                ),
            ),
        ),
        migrations.AlterField(
            model_name="timeseriesstore",
            name="chunk_shape",
            field=models.JSONField(
                blank=True,
                default=list,
                editable=False,
                help_text=(
                    "The chunk the store was built with: (runs, steps, tile height, tile width), or for a collection "
                    "without runs (period slots, tile height, tile width)."
                ),
            ),
        ),
    ]
