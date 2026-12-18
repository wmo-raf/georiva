"""Draft beside live (#1022, ADR 0066 §12): a published product's edits wait in ``draft``."""

from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("georivaprocessing", "0011_derivedproduct_variants"),
    ]

    operations = [
        migrations.AddField(
            model_name="derivedproduct",
            name="draft",
            field=models.JSONField(
                blank=True,
                null=True,
                help_text=(
                    "A published product's edits, waiting to be published: {'graph': …, 'arguments': …, 'variants': …}. "
                    "The live version runs as it is until then (ADR 0066 §12)."
                ),
            ),
        ),
    ]
