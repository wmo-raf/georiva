from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("georivacore", "0054_town_deactivated_by_import"),
    ]

    operations = [
        migrations.AddIndex(
            model_name="item",
            index=models.Index(fields=["time", "id"], name="item_time_id"),
        ),
    ]
