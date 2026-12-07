from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("georivatimeseriesstore", "0004_timeseriesstore_rewrite"),
    ]

    operations = [
        migrations.AddField(
            model_name="timeseriesstore",
            name="committed_run_assets",
            field=models.JSONField(
                blank=True,
                default=dict,
                editable=False,
                help_text=(
                    "The fingerprint of the assets written for each committed run (how many, and when the newest "
                    "last changed), by reference time (ISO 8601). A run whose assets no longer match is rewritten."
                ),
            ),
        ),
    ]
