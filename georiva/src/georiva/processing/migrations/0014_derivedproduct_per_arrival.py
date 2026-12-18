from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("georivaprocessing", "0013_derivedproduct_per_run"),
    ]

    operations = [
        migrations.AlterField(
            model_name="derivedproduct",
            name="run_mode",
            field=models.CharField(
                choices=[
                    ("fixed", "Once over a fixed range"),
                    ("per_arrival", "For each period that arrives"),
                    ("per_run", "For every closed forecast run"),
                ],
                default="fixed",
                max_length=20,
            ),
        ),
    ]
