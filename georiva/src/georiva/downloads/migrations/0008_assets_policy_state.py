import uuid

import django.db.models.deletion
import django.utils.timezone
from django.db import migrations, models

from georiva.events.operations import AppendOnlyTable


class Migration(migrations.Migration):

    dependencies = [
        ('georivadownloads', '0007_download_log_requests'),
        ('organisations', '0001_initial'),
    ]

    operations = [
        migrations.CreateModel(
            name='AssetsPolicyState',
            fields=[
                ('id', models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name='ID')),
                ('applied_prefixes', models.JSONField(default=list)),
                ('applied_at', models.DateTimeField(blank=True, null=True)),
                ('failing_since', models.DateTimeField(blank=True, help_text='Empty when the last attempt succeeded.', null=True)),
                ('error', models.TextField(blank=True, default='')),
            ],
        ),
        migrations.CreateModel(
            name='AssetsPolicyNotApplied',
            fields=[
                ('id', models.UUIDField(default=uuid.uuid4, editable=False, primary_key=True, serialize=False)),
                ('occurred_at', models.DateTimeField(db_index=True, default=django.utils.timezone.now)),
                ('correlation_id', models.UUIDField(db_index=True)),
                ('caused_by_id', models.UUIDField(blank=True, null=True)),
                ('actor', models.CharField(max_length=100)),
                ('prefixes', models.JSONField(help_text='The storage prefixes to be denied and not denied yet.')),
                ('error', models.TextField()),
                ('organisation', models.ForeignKey(blank=True, help_text='Null means unattributed: visible to the instance administrator only.', null=True, on_delete=django.db.models.deletion.PROTECT, related_name='+', to='organisations.organisation')),
            ],
            options={
                'ordering': ['-occurred_at'],
                'abstract': False,
            },
        ),
        AppendOnlyTable('AssetsPolicyNotApplied'),
    ]
