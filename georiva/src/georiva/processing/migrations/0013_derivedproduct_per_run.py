"""A product may run for every closed forecast run (#1024, ADR 0066 §9)."""

from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("georivaprocessing", "0012_derivedproduct_draft"),
    ]

    operations = [
        migrations.AlterField(
            model_name="derivedproduct",
            name="run_mode",
            field=models.CharField(
                choices=[("fixed", "Once over a fixed range"), ("per_run", "For every closed forecast run")],
                default="fixed",
                max_length=20,
            ),
        ),
    ]
