"""An operator cancels a running fetch from the admin, whatever started it (#1074).

The cancel is the admin's own button, posted while a file is being fetched. As in
`test_cancel_fetch_job`, only the source, the transfer and the look into storage are faked.
"""

from datetime import timedelta
from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.contrib.messages import get_messages
from django.db.models import F
from django.urls import reverse
from django.utils import timezone
from django.utils.html import strip_tags

from georiva.events.testing import event_context
from georiva.ingestion.models import LoaderJob
from georiva.organisations.testing import dial_org, make_organisation
from georiva.sources.acquisition_recovery import sweep_stale_fetch_runs
from georiva.sources.fetch.base import FailureScope, FetchResult
from georiva.sources.models import DataFeed, FetchedFile, FetchRun
from georiva.sources.tasks import continue_data_feed_tick, run_data_feed_loader

from .test_cancel_fetch_job import NOT_FETCHED, STORED, FetchJobTestCase

CANCELLED, COMPLETED, RUNNING = FetchRun.Status.CANCELLED, FetchRun.Status.COMPLETED, FetchRun.Status.RUNNING


class CancelFromTheAdminTestCase(FetchJobTestCase):
    def setUp(self):
        super().setUp()
        dial_org(self.client)
        self.client.force_login(get_user_model().objects.create_superuser("root", "r@x.com", "pw"))

    def url(self, name, run=None):
        run = run or FetchRun.objects.latest("pk")
        return reverse(f"data_feed_fetch_run_{name}", args=[run.data_feed_id, run.pk])

    def press_cancel(self, run=None):
        return self.client.post(self.url("cancel", run))

    def said(self, response):
        return " ".join(str(message) for message in get_messages(response.wsgi_request))

    def tick(self):
        """One scheduled wake-up of the feed, its continuations included."""
        waiting = []
        with self.source_faked(), patch.object(continue_data_feed_tick, "delay", lambda *args: waiting.append(args)):
            run_data_feed_loader(self.feed.pk)
            while waiting:
                with event_context():
                    continue_data_feed_tick(*waiting.pop())


class CancelAScheduledRunTests(CancelFromTheAdminTestCase):
    def test_it_stops_at_the_next_file_and_keeps_what_it_stored(self):
        self.during["surface1"] = self.press_cancel

        self.tick()

        self.assertEqual(self.fetched, ["surface0", "surface1"])
        run = FetchRun.objects.get()
        self.assertEqual((run.status, run.retry_due_at, run.parked), (CANCELLED, None, False))
        self.assertEqual(self.rows(), [STORED, STORED, NOT_FETCHED, NOT_FETCHED])

    def test_the_other_collections_of_the_tick_are_left_to_the_next_wake_up(self):
        waves = self.link("waves")
        self.during["surface1"] = self.press_cancel

        self.tick()

        self.assertEqual(self.fetched, ["surface0", "surface1"])
        self.fetched.clear()
        self.tick()
        self.assertEqual(self.fetched, [f"waves{n}" for n in range(4)])
        self.assertEqual(FetchRun.objects.latest("pk").collection, waves)

    def test_the_cancelled_collection_is_fetched_again_once_its_interval_has_passed(self):
        self.during["surface1"] = self.press_cancel
        self.tick()
        self.during.clear()
        self.feed.collection_links.update(last_run_at=timezone.now() - timedelta(days=30))

        self.tick()

        self.assertEqual(FetchRun.objects.latest("pk").status, COMPLETED)

    def test_the_source_going_down_at_the_same_file_does_not_make_it_a_failure_to_retry(self):
        def happens():
            self.press_cancel()
            return FetchResult(request=None).fail("HTTP 503", FailureScope.SOURCE)

        self.during["surface1"] = happens

        self.tick()

        run = FetchRun.objects.get()
        self.assertEqual((run.status, run.retry_due_at), (CANCELLED, None))


class CancelARunOfAJobTests(CancelFromTheAdminTestCase):
    def test_it_cancels_the_job_whoever_started_it_and_starts_none_of_its_later_collections(self):
        self.link("waves")
        self.during["surface1"] = self.press_cancel

        job = self.run_job(self.make_job(user=get_user_model().objects.create_user("someone", "s@x.com", "pw")))

        self.assertEqual((job.state, self.fetched), ("cancelled", ["surface0", "surface1"]))
        self.assertEqual(FetchRun.objects.get().status, CANCELLED)

    def test_a_retry_nobody_started_ends_cancelled_and_is_not_retried(self):
        failed = FetchRun.begin(data_feed=self.feed, collection=self.surface)
        failed.mark_failed(error="Stopped: source unavailable")
        self.during["surface1"] = self.press_cancel

        self.run_job(self.make_job(resume_of_run=failed, collection=self.surface))

        retry = failed.resumes.get()
        self.assertEqual((retry.status, retry.retry_due_at), (CANCELLED, None))
        with patch("task_ferry.handler.get_executor"):
            FetchRun.objects.update(retry_due_at=F("retry_due_at") - timedelta(hours=1))
            self.assertEqual(sweep_stale_fetch_runs()["resumed"], 0)


class AskedOfARunThatCannotHearTests(CancelFromTheAdminTestCase):
    def setUp(self):
        super().setUp()
        self.run_ = FetchRun.begin(data_feed=self.feed, collection=self.surface)

    def refreshed(self):
        self.run_.refresh_from_db()
        return self.run_

    def test_a_worker_that_dies_before_hearing_it_still_ends_the_run_cancelled(self):
        FetchedFile.objects.create(fetch_run=self.run_, file_path="test-org/models/surface/a", status="fetching")
        self.press_cancel()
        FetchRun.objects.update(heartbeat_at=timezone.now() - timedelta(hours=1))

        self.assertEqual(sweep_stale_fetch_runs()["resumed"], 0)

        run = self.refreshed()
        self.assertEqual((run.status, run.retry_due_at), (CANCELLED, None))
        self.assertIn("cancelled by operator", run.fetched_files.get().error)

    def test_a_run_that_fails_past_its_last_look_is_not_retried(self):
        self.press_cancel()

        self.run_.mark_failed(error="Stopped: out of disk")

        self.assertIsNone(self.refreshed().retry_due_at)

    def test_a_run_that_ended_in_the_meantime_is_left_as_it_ended(self):
        self.run_.mark_completed()

        response = self.press_cancel()

        self.assertRedirects(response, self.url("detail"))
        self.assertIn("already ended", self.said(response))
        run = self.refreshed()
        self.assertEqual((run.status, run.cancel_requested_at), (COMPLETED, None))

    def test_a_run_that_ended_leaves_its_job_to_its_other_collections(self):
        job = self.make_job(state="started")
        FetchRun.objects.update(loader_job=job)
        self.refreshed().mark_completed()

        self.press_cancel()

        self.assertEqual(LoaderJob.objects.get().state, "started")

    def test_pressing_twice_asks_once(self):
        self.press_cancel()
        asked = self.refreshed().cancel_requested_at

        response = self.press_cancel()

        self.assertIn("already been asked", self.said(response))
        self.assertEqual(self.refreshed().cancel_requested_at, asked)
        self.assertEqual(self.run_.status, RUNNING)

    def test_a_job_that_has_already_ended_does_not_stand_in_the_way(self):
        FetchRun.objects.update(loader_job=self.make_job(state="failed"))

        self.press_cancel()

        self.assertIsNotNone(self.refreshed().cancel_requested_at)


class WhatThePagesSayTests(CancelFromTheAdminTestCase):
    def setUp(self):
        super().setUp()
        self.run_ = FetchRun.begin(data_feed=self.feed, collection=self.surface)
        self.runs_tab = reverse("data_feed_detail", args=[self.feed.pk])

    def test_a_running_run_offers_it_on_its_page_and_in_the_feeds_runs(self):
        for page in (self.url("detail"), self.url("progress"), self.runs_tab):
            with self.subTest(page):
                self.assertContains(self.client.get(page), self.url("cancel"))

    def test_it_asks_first_and_says_what_happens_next(self):
        response = self.client.get(self.url("cancel"))

        self.assertContains(response, "finished first")
        self.assertContains(response, "The feed's schedule does not change")
        self.run_.refresh_from_db()
        self.assertIsNone(self.run_.cancel_requested_at)

    def test_it_says_when_the_collections_not_started_are_fetched(self):
        """A tick's were due. A job's need not have been, and each then waits for its own turn."""
        self.assertContains(self.client.get(self.url("cancel")), "are still due: the feed's next run starts them")

        FetchRun.objects.update(loader_job=self.make_job(state="started"))
        page = self.client.get(self.url("cancel"))

        self.assertContains(page, "each is fetched when its own interval has passed")
        self.assertNotContains(page, "are still due")

    def test_a_feed_switched_off_promises_no_next_run(self):
        DataFeed.objects.update(is_active=False)

        response = self.client.get(self.url("cancel"))

        self.assertContains(response, "switched off")
        self.assertNotContains(response, "The feed's schedule does not change")

    def test_once_asked_they_say_so_and_offer_it_no_more(self):
        self.press_cancel()

        for page in (self.url("detail"), self.url("progress"), self.runs_tab):
            with self.subTest(page):
                response = self.client.get(page)
                self.assertContains(response, "Cancel asked for")
                self.assertNotContains(response, self.url("cancel"))
        self.assertRedirects(self.client.get(self.url("cancel")), self.url("detail"))

    def test_recovering_it_then_promises_no_retry(self):
        self.press_cancel()

        for page in ("detail", "recover"):
            with self.subTest(page):
                response = self.client.get(self.url(page))
                self.assertContains(response, "ends it cancelled")
                self.assertNotContains(response, "queue a fresh fetch")
                self.assertNotContains(response, "queues a fresh fetch")

    def test_a_cancel_made_through_the_jobs_api_shows_too(self):
        self.job = self.make_job(state="started")
        FetchRun.objects.update(loader_job=self.job)
        self.cancel()

        self.assertContains(self.client.get(self.url("detail")), "Cancel asked for")

    def test_an_ended_run_offers_none(self):
        self.run_.mark_completed()

        for page in (self.url("detail"), self.runs_tab):
            self.assertNotContains(self.client.get(page), self.url("cancel"))

    def test_another_organisations_run_cannot_be_cancelled(self):
        make_organisation("other")
        dial_org(self.client, "other")

        self.assertEqual(self.press_cancel().status_code, 404)
        self.run_.refresh_from_db()
        self.assertIsNone(self.run_.cancel_requested_at)


class WhatARunThatStoppedSaysTests(CancelFromTheAdminTestCase):
    """The files it never tried did not fail, and neither did the stage it was stopped in."""

    def text(self, response):
        return " ".join(strip_tags(response.content.decode()).split())

    def test_its_page_and_its_row_count_the_files_it_did_not_try_apart(self):
        self.during["surface1"] = self.press_cancel
        self.tick()

        said = "4 requested · 2 fetched · 0 skipped · 0 failed · 2 not attempted"
        self.assertIn(said, self.text(self.client.get(self.url("detail"))))
        self.assertIn(said, self.text(self.client.get(reverse("data_feed_detail", args=[self.feed.pk]))))

    def test_a_file_that_did_fail_is_still_counted_and_shown_failed(self):
        self.during["surface0"] = lambda: FetchResult(request=None, success=False, status="failed", error="404")
        self.during["surface1"] = self.press_cancel
        self.tick()

        page = self.client.get(self.url("detail"))

        self.assertIn("1 fetched · 0 skipped · 1 failed · 2 not attempted", self.text(page))
        self.assertContains(page, '<span class="gaqd-badge gaqd-badge--failed">Failed</span>', count=1, html=True)
        self.assertContains(page, ">Not attempted</span>", count=2)

    def test_the_stage_it_stopped_in_is_cancelled(self):
        self.during["surface1"] = self.press_cancel
        self.tick()

        page = self.client.get(self.url("detail"))

        self.assertContains(page, '<li class="gr-run-progress-stage gr-run-progress-stage--cancelled">')
        self.assertNotContains(page, '<li class="gr-run-progress-stage gr-run-progress-stage--failed">')

    def test_a_run_that_failed_or_was_interrupted_counts_them_apart_too_but_its_stage_failed(self):
        self.during["surface1"] = self.press_cancel
        self.tick()
        for status in (FetchRun.Status.FAILED, FetchRun.Status.INTERRUPTED):
            with self.subTest(status.value):
                FetchRun.objects.update(status=status)

                page = self.client.get(self.url("detail"))

                said = "4 requested · 2 fetched · 0 skipped · 0 failed · 2 not attempted"
                self.assertIn(said, self.text(page))
                self.assertIn(said, self.text(self.client.get(reverse("data_feed_detail", args=[self.feed.pk]))))
                # The one "Failed" badge is the failed run's own, none is a file's.
                badge = '<span class="gaqd-badge gaqd-badge--failed">Failed</span>'
                self.assertContains(page, badge, count=int(status == FetchRun.Status.FAILED), html=True)
                self.assertContains(page, '<li class="gr-run-progress-stage gr-run-progress-stage--failed">')
