from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("georivaprocessing", "0014_derivedproduct_per_arrival"),
    ]

    operations = [
        migrations.AddField(
            model_name="derivedproduct",
            name="published_versions",
            field=models.JSONField(
                blank=True,
                default=dict,
                help_text=(
                    "The version of each process its graph called when it was published: a later one changes its "
                    "digest, and it rebuilds by itself (ADR 0066 §11)."
                ),
            ),
        ),
    ]
