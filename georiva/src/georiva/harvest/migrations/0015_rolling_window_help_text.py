import django.core.validators
from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("georivaharvest", "0014_keep_past_forecasts_harvested"),
    ]

    operations = [
        migrations.AlterField(
            model_name="harvestfeed",
            name="rolling_window_days",
            field=models.PositiveIntegerField(
                blank=True,
                help_text="For a forecast store: only runs started in the last this many days are indexed, and older ones are dropped as time passes. A run inside the window keeps all its steps, however far ahead they reach, unless the collection's Forecast retention keeps less.",
                null=True,
                validators=[
                    django.core.validators.MinValueValidator(1),
                    django.core.validators.MaxValueValidator(366),
                ],
                verbose_name="Keep runs from the last (days)",
            ),
        ),
    ]
