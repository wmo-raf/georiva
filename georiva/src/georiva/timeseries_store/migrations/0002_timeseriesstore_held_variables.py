from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("georivatimeseriesstore", "0001_initial"),
    ]

    operations = [
        migrations.AddField(
            model_name="timeseriesstore",
            name="held_variables",
            field=models.JSONField(
                blank=True,
                default=list,
                editable=False,
                help_text=(
                    "The Variables (by slug) whose array holds every committed run; only these are read from the "
                    "store. A Variable kept again is added once its array is backfilled, and one left out is removed "
                    "once its array is dropped."
                ),
            ),
        ),
    ]
