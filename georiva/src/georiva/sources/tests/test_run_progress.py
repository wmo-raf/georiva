"""
A run's page says what the run is doing: the stage it is in, how far through,
and when its worker was last heard from — refreshed while it runs — and, once
it has ended, how long each stage took (ADR 0031 §10).
"""

from datetime import timedelta

from bs4 import BeautifulSoup
from django.contrib.auth import get_user_model
from django.test import TestCase
from django.urls import reverse
from django.utils import timezone

from georiva.core.models import Catalog
from georiva.organisations.testing import dial_org, make_organisation
from georiva.sources.models import DataFeed, FetchRun

STAGES = [
    {"name": "Listing window", "status": "done", "duration": 42.0, "position": 0, "total": None, "counts": {}},
    {
        "name": "Indexing items",
        "status": "running",
        "duration": None,
        "position": 120,
        "total": 340,
        "counts": {"indexed": 118, "updated": 2, "rejected": 0},
    },
    {"name": "Removing gone", "status": "pending", "duration": None, "position": 0, "total": None, "counts": {}},
]


class RunProgressPageTests(TestCase):
    def setUp(self):
        user = get_user_model().objects.create_superuser("admin_progress", "p@test.com", "pw")
        self.organisation = make_organisation()
        dial_org(self.client)
        self.client.force_login(user)
        catalog = Catalog.objects.create(organisation=self.organisation, name="Test", slug="test", file_format="grib2")
        self.feed = DataFeed.objects.create(name="Feed", catalog=catalog)

    def _run(self, *, status=FetchRun.Status.RUNNING, beat_minutes_ago=0, phases=STAGES):
        run = FetchRun.objects.create(
            data_feed=self.feed,
            status=status,
            phases=phases,
            heartbeat_at=timezone.now() - timedelta(minutes=beat_minutes_ago),
        )
        if status != FetchRun.Status.RUNNING:
            FetchRun.objects.filter(pk=run.pk).update(finished_at=timezone.now())
        return run

    def _panel(self, url):
        response = self.client.get(url)
        self.assertEqual(response.status_code, 200)
        return BeautifulSoup(response.content, "html.parser").find(class_="gr-run-progress-panel")

    def _detail(self, run):
        return reverse("data_feed_fetch_run_detail", kwargs={"feed_pk": self.feed.pk, "run_pk": run.pk})

    def _fragment(self, run):
        return reverse("data_feed_fetch_run_progress", kwargs={"feed_pk": self.feed.pk, "run_pk": run.pk})

    def test_a_running_run_shows_its_stages_and_how_far_through_it_is(self):
        panel = self._panel(self._detail(self._run()))

        text = panel.get_text(" ", strip=True)
        for name in ("Listing window", "Indexing items", "Removing gone"):
            self.assertIn(name, text)
        self.assertIn("120 / 340", text)
        self.assertIn("118 indexed", text)

    def test_a_running_run_says_when_its_worker_was_last_heard_from(self):
        panel = self._panel(self._detail(self._run()))

        self.assertIn("Worker last heard from", panel.get_text(" ", strip=True))
        self.assertIsNone(panel.find(class_="gr-run-progress-quiet"))

    def test_a_run_whose_worker_has_gone_quiet_warns_that_the_sweep_will_interrupt_it(self):
        panel = self._panel(self._detail(self._run(beat_minutes_ago=7)))

        quiet = panel.find(class_="gr-run-progress-quiet")
        self.assertIsNotNone(quiet)
        self.assertIn("will interrupt it", quiet.get_text(" ", strip=True))

    def test_a_running_run_asks_to_be_refreshed_and_its_fragment_is_the_panel_alone(self):
        run = self._run()
        self.assertEqual(self._panel(self._detail(run))["data-refresh-url"], self._fragment(run))

        response = self.client.get(self._fragment(run))

        soup = BeautifulSoup(response.content, "html.parser")
        self.assertIsNone(soup.find("html"))
        panel = soup.find(class_="gr-run-progress-panel")
        self.assertEqual(panel["data-running"], "true")
        self.assertIn("Indexing items", panel.get_text(" ", strip=True))

    def test_a_finished_run_shows_how_long_each_stage_took_and_is_not_refreshed(self):
        phases = [{**stage, "status": "done", "duration": 42.0} for stage in STAGES]
        panel = self._panel(self._detail(self._run(status=FetchRun.Status.COMPLETED, phases=phases)))

        self.assertEqual(panel["data-running"], "false")
        self.assertIn("42s", panel.get_text(" ", strip=True))
        self.assertNotIn("Worker last heard from", panel.get_text(" ", strip=True))

    def test_a_run_with_no_stages_has_no_panel(self):
        response = self.client.get(self._detail(self._run(status=FetchRun.Status.COMPLETED, phases=[])))

        soup = BeautifulSoup(response.content, "html.parser")
        self.assertIsNone(soup.find(class_="gr-run-progress-panel"))

    def test_another_organisations_run_fragment_is_not_found(self):
        catalog = Catalog.objects.create(
            organisation=make_organisation("other-org"), name="Other", slug="other", file_format="grib2"
        )
        other = DataFeed.objects.create(name="Other feed", catalog=catalog)
        run = FetchRun.objects.create(data_feed=other, status=FetchRun.Status.RUNNING, phases=STAGES)

        response = self.client.get(
            reverse("data_feed_fetch_run_progress", kwargs={"feed_pk": other.pk, "run_pk": run.pk})
        )

        self.assertEqual(response.status_code, 404)
