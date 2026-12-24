"""Remove the schedules of feeds that were deleted before a feed took its own with it (#1076).

Beat went on firing each at its old interval, for a run that found no feed.
"""

from django.db import migrations
from django.utils import timezone

# As `georiva.sources.tasks.schedule_name` spells it.
NAME_PREFIX = "georiva.sources.tasks.run_data_feed_loader:"


def remove_orphans(apps, schema_editor):
    DataFeed = apps.get_model("georivasources", "DataFeed")
    PeriodicTask = apps.get_model("django_celery_beat", "PeriodicTask")
    PeriodicTasks = apps.get_model("django_celery_beat", "PeriodicTasks")

    feeds = {str(pk) for pk in DataFeed._base_manager.values_list("pk", flat=True)}
    orphans = [
        pk
        for pk, name in PeriodicTask.objects.filter(name__startswith=NAME_PREFIX).values_list("pk", "name")
        if (feed := name.removeprefix(NAME_PREFIX)).isdigit() and feed not in feeds
    ]
    if orphans:
        PeriodicTask.objects.filter(pk__in=orphans).delete()
        # A running beat loads its schedule again when this changes.
        PeriodicTasks.objects.update_or_create(ident=1, defaults={"last_update": timezone.now()})


class Migration(migrations.Migration):
    dependencies = [
        ("georivasources", "0027_fetchrun_cancel_requested_at"),
        ("django_celery_beat", "0001_initial"),
    ]

    operations = [
        migrations.RunPython(remove_orphans, migrations.RunPython.noop, elidable=True),
    ]
