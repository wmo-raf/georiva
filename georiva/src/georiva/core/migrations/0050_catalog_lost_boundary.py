from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("georivacore", "0049_variable_statistic_reset_hours"),
    ]

    operations = [
        migrations.AddField(
            model_name="catalog",
            name="lost_boundary",
            field=models.JSONField(blank=True, editable=False, null=True),
        ),
    ]
