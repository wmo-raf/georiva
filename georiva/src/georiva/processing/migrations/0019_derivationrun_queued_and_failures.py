from django.db import migrations, models


class Migration(migrations.Migration):

    dependencies = [
        ('georivaprocessing', '0018_derivationrun_workers_lost'),
    ]

    operations = [
        migrations.AddField(
            model_name='derivationrun',
            name='queued_at',
            field=models.DateTimeField(blank=True, null=True),
        ),
        migrations.AddField(
            model_name='derivationrun',
            name='failures',
            field=models.PositiveIntegerField(db_default=0, default=0),
        ),
        migrations.AddField(
            model_name='derivationrun',
            name='failed_inputs',
            field=models.CharField(blank=True, db_default='', default='', max_length=64),
        ),
        migrations.AlterField(
            model_name='derivationrun',
            name='last_retry_reason',
            field=models.CharField(choices=[('initial', 'Initial run'), ('celery_retry', 'Celery auto-retry'), ('stale_running_reclaim', 'Stale RUNNING reclaimed'), ('input_stale', 'Input changed (recompute)'), ('manual_rerun', 'Manual re-run'), ('not_ready_sweep', 'Inputs ready (sweep revival)'), ('input_arrived', 'Required input arrived'), ('input_deleted', 'Input deleted'), ('item_deleted', 'Item deleted (recompute)'), ('failed_retry', 'Failed (sweep retry)'), ('missed', 'Never queued, or lost while paused')], default='initial', max_length=32),
        ),
    ]
