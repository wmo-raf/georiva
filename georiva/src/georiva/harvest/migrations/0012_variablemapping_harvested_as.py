from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("georivaharvest", "0011_fill_more_standard_names"),
    ]

    operations = [
        migrations.AddField(
            model_name="variablemapping",
            name="harvested_as",
            field=models.JSONField(
                blank=True,
                db_default={},
                default=dict,
                editable=False,
                help_text="What this row said (`read_from`) when a harvest that looked at the feed's whole window last completed. While it says otherwise now, the rows harvested before are due a re-check (ADR 0042 §6).",
            ),
        ),
    ]
