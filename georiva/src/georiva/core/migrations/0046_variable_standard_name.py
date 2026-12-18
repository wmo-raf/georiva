import django.core.validators
from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("georivacore", "0045_variable_has_area_map"),
    ]

    operations = [
        migrations.AddField(
            model_name="variable",
            name="standard_name",
            field=models.CharField(
                blank=True,
                help_text=(
                    "What this variable measures, as a CF standard name, e.g. 'air_temperature', "
                    "'precipitation_amount'. Products are suggested for a variable by it."
                ),
                max_length=255,
                validators=[
                    django.core.validators.RegexValidator(
                        "^[a-z][a-z0-9_]*$", "A CF standard name: lowercase words joined by underscores."
                    )
                ],
            ),
        ),
    ]
