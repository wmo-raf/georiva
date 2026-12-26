from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("georivaharvest", "0012_variablemapping_harvested_as"),
    ]

    operations = [
        migrations.AddField(
            model_name="harvestfeed",
            name="last_read_from",
            field=models.JSONField(
                blank=True,
                db_default={},
                default=dict,
                editable=False,
                help_text="The field each unmapped Variable was last read from, by the Variable's id. Mapped again to another, it takes the vectors still computed from that field along (ADR 0048).",
            ),
        ),
    ]
