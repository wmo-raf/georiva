"""Draft beside live (#1022, ADR 0066 §12): a published product's edits wait in ``draft``;
``variants`` names the arguments whose values multiply its units, outside the digest (§10, §11)."""

from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("georivaprocessing", "0010_derivedproduct_template_permissions"),
    ]

    operations = [
        migrations.AddField(
            model_name="derivedproduct",
            name="variants",
            field=models.JSONField(
                blank=True,
                default=dict,
                help_text=(
                    "The arguments that are variants, each a list whose values multiply the units: "
                    "{argument: 'items' | 'collections'} (ADR 0066 §10). Their values are not in the digest."
                ),
            ),
        ),
        migrations.AddField(
            model_name="derivedproduct",
            name="draft",
            field=models.JSONField(
                blank=True,
                null=True,
                help_text=(
                    "A published product's edits, waiting to be published: {'graph': …, 'arguments': …}. "
                    "The live version runs as it is until then (ADR 0066 §12)."
                ),
            ),
        ),
    ]
