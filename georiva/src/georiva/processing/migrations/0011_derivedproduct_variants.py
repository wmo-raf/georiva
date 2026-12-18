"""A product's variants (#1021, ADR 0066 §10): the list-valued arguments that multiply its units."""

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
                    "The list-valued arguments that multiply its units, and what each becomes: 'items' in its one "
                    "output collection (a calendar slot), or separate 'collections'."
                ),
            ),
        ),
    ]
