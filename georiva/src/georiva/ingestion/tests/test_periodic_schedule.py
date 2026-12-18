"""The ingestion app's beat schedule: its recovery sweep is on it (#973)."""

from django.test import TestCase
from django_celery_beat.models import IntervalSchedule, PeriodicTask

from georiva.ingestion.tasks import setup_periodic_tasks


class RecoverySweepsAreScheduledTests(TestCase):
    def setUp(self):
        setup_periodic_tasks(sender=None)

    def _interval(self, task):
        interval = PeriodicTask.objects.get(task=task).interval
        return interval.every, interval.period

    def test_the_unprocessed_sweep_runs_every_five_minutes(self):
        self.assertEqual(
            self._interval("georiva.ingestion.tasks.sweep_unprocessed"),
            (5, IntervalSchedule.MINUTES),
        )
