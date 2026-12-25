import django.core.validators
from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("datasets", "0002_create_datasets_page"),
    ]

    operations = [
        migrations.AlterField(
            model_name="datasetsindexpage",
            name="collections_per_page",
            field=models.PositiveIntegerField(
                default=20,
                help_text="Number of collections to show per page.",
                validators=[django.core.validators.MinValueValidator(1)],
            ),
        ),
    ]
