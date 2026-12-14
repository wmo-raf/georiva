"""The ingestion app's beat schedule: both recovery sweeps are on it (#973)."""

from django.test import TestCase
from django_celery_beat.models import IntervalSchedule, PeriodicTask

from georiva.ingestion.tasks import setup_periodic_tasks


class RecoverySweepsAreScheduledTests(TestCase):
    def setUp(self):
        setup_periodic_tasks(sender=None)

    def _interval(self, task):
        interval = PeriodicTask.objects.get(task=task).interval
        return interval.every, interval.period

    def test_the_staging_sweep_runs_as_often_as_the_unprocessed_sweep(self):
        self.assertEqual(
            self._interval("georiva.ingestion.tasks.sweep_staging"),
            self._interval("georiva.ingestion.tasks.sweep_unprocessed"),
        )
        self.assertEqual(
            self._interval("georiva.ingestion.tasks.sweep_staging"),
            (5, IntervalSchedule.MINUTES),
        )
