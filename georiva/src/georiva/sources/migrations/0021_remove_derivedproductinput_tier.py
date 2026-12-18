from django.db import migrations


class Migration(migrations.Migration):
    dependencies = [
        ("georivasources", "0020_fetchrun_phases"),
    ]

    operations = [
        migrations.RemoveField(
            model_name="derivedproductinput",
            name="tier",
        ),
    ]
