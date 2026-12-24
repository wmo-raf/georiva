from django.db import migrations


class Migration(migrations.Migration):

    dependencies = [
        ('georivacore', '0052_asset_grid'),
    ]

    operations = [
        migrations.RemoveField(
            model_name='collection',
            name='item_count',
        ),
    ]
