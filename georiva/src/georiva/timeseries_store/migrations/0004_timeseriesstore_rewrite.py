from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("georivatimeseriesstore", "0003_timeseriesstore_periods"),
    ]

    operations = [
        migrations.AddField(
            model_name="timeseriesstore",
            name="rewrite",
            field=models.JSONField(
                blank=True,
                default=dict,
                editable=False,
                help_text=(
                    "A rewrite in another chunk in progress (#915): the chunk and period it writes, the Variables kept "
                    "when it began, and the runs or periods written so far, on the repository's rewrite branch. Empty "
                    "when none is; readers keep the committed snapshot until it is done."
                ),
            ),
        ),
    ]
