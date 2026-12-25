import django.db.models.deletion
from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("georivacore", "0054_town_deactivated_by_import"),
        ("georivaharvest", "0015_rolling_window_help_text"),
    ]

    operations = [
        migrations.CreateModel(
            name="HarvestDrop",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("reference_time", models.DateTimeField()),
                ("steps", models.JSONField(blank=True, default=dict)),
                ("replaced_by", models.DateTimeField(blank=True, null=True)),
                ("ends", models.DateTimeField(blank=True, null=True)),
                (
                    "collection",
                    models.ForeignKey(
                        on_delete=django.db.models.deletion.CASCADE, related_name="+", to="georivacore.collection"
                    ),
                ),
                (
                    "feed",
                    models.ForeignKey(
                        blank=True,
                        null=True,
                        on_delete=django.db.models.deletion.SET_NULL,
                        related_name="+",
                        to="georivaharvest.harvestfeed",
                    ),
                ),
            ],
            options={
                "constraints": [
                    models.UniqueConstraint(
                        fields=("feed", "collection", "reference_time"), name="unique_drop_per_feed_and_run"
                    )
                ],
            },
        ),
    ]
