import django.contrib.postgres.fields
import django.db.models.deletion
from django.db import migrations, models

# A file ingested before its times were recorded keeps being judged by its valid-time range: times stay null.
KEEP = """
INSERT INTO georivaingestion_writtenvariable (ingestion_id, variable_id, times, first_time, last_time)
SELECT wrote.fileingestion_id, wrote.variable_id, NULL, file.valid_time_start, file.valid_time_end
FROM georivaingestion_fileingestion_variables_written wrote
JOIN georivaingestion_fileingestion file ON file.id = wrote.fileingestion_id
WHERE file.valid_time_start IS NOT NULL AND file.valid_time_end IS NOT NULL
"""
PUT_BACK = """
INSERT INTO georivaingestion_fileingestion_variables_written (fileingestion_id, variable_id)
SELECT ingestion_id, variable_id FROM georivaingestion_writtenvariable
"""


class Migration(migrations.Migration):

    dependencies = [
        ('georivacore', '0051_catalog_lost_boundary'),
        ('georivaingestion', '0031_file_ingestion_variables_written'),
    ]

    operations = [
        migrations.CreateModel(
            name='WrittenVariable',
            fields=[
                ('id', models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name='ID')),
                ('times', django.contrib.postgres.fields.ArrayField(base_field=models.DateTimeField(), help_text='Every valid time it was written at, in order. Null for a file ingested before they were recorded: any time from the first to the last may be one.', null=True, size=None)),
                ('first_time', models.DateTimeField()),
                ('last_time', models.DateTimeField()),
                ('ingestion', models.ForeignKey(db_index=False, on_delete=django.db.models.deletion.CASCADE, related_name='written', to='georivaingestion.fileingestion')),
                ('variable', models.ForeignKey(on_delete=django.db.models.deletion.CASCADE, related_name='+', to='georivacore.variable')),
            ],
            options={
                'constraints': [models.UniqueConstraint(fields=('ingestion', 'variable'), name='unique_variable_written_per_file')],
            },
        ),
        migrations.RunSQL(KEEP, PUT_BACK),
        migrations.RemoveField(model_name='fileingestion', name='variables_written'),
    ]
