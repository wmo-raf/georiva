"""A feed's Calendar view: its runs or deliveries as a month of days.

How a day is judged (month_calendar), what a feed's day holds (feed_calendar), and the tab
drawing it, with the List view narrowed to the day a square opens.
"""

from collections import Counter
from datetime import UTC, date, datetime, timedelta
from unittest import mock

from django.test import SimpleTestCase
from django.urls import reverse

from georiva.core.views import month_calendar as mc
from georiva.ingestion.models import Delivery, FileIngestion
from georiva.sources.models import DataFeed, FetchRun

from .test_feed_page import FeedPageBase, _pull, _push

#: Every test's "now": the middle of December, so November is a whole past month.
NOW = datetime(2026, 12, 14, 12, 0, tzinfo=UTC)
NOVEMBER = {"view": "calendar", "month": "2026-11"}


def at(day, hour=0, minute=2):
    return datetime(2026, 11, day, hour, minute, tzinfo=UTC)


def _run(feed, when, status="completed", fetched=10, failed=0, resumed_from=None):
    run = FetchRun.objects.create(
        data_feed=feed, status=status, files_fetched=fetched, files_failed=failed, resumed_from=resumed_from
    )
    FetchRun.objects.filter(pk=run.pk).update(started_at=when, finished_at=when)
    run.started_at = when
    return run


def _deliver(feed, when, status="accepted", ingestion=FileIngestion.Status.COMPLETED, name="f.nc"):
    path = f"{feed.catalog.storage_prefix}/{when:%d%H%M}-{name}"
    delivery = Delivery.objects.create(
        push_feed=feed, original_filename=name, file_path=path, status=status, bytes=1024
    )
    Delivery.objects.filter(pk=delivery.pk).update(received_at=when)
    if status == "accepted":
        FileIngestion.objects.create(bucket="incoming", file_path=path, status=ingestion)
    return delivery


class HowADayIsJudgedTests(SimpleTestCase):
    groups = {
        "ok": mc.SUCCESS,
        "none": mc.NOTHING,
        "part": mc.PARTIAL,
        "bad": mc.FAILURE,
        "go": mc.IN_PROGRESS,
        "off": mc.IGNORED,
    }

    def state(self, ingest_failed=0, ingest_ok=0, **outcomes):
        return mc.day_state(mc.Tally(Counter(outcomes), ingest_failed, ingest_ok), self.groups)

    def test_every_success_is_healthy(self):
        self.assertEqual(self.state(ok=4), mc.HEALTHY)

    def test_nothing_new_beside_data_is_still_healthy(self):
        self.assertEqual(self.state(ok=3, none=1), mc.HEALTHY)

    def test_every_run_finding_nothing_is_its_own_state(self):
        self.assertEqual(self.state(none=4), mc.NOTHING_NEW)

    def test_a_failure_beside_a_success_is_mixed(self):
        self.assertEqual(self.state(ok=3, bad=1), mc.MIXED)
        self.assertEqual(self.state(part=2), mc.MIXED)

    def test_nothing_succeeding_is_failed(self):
        self.assertEqual(self.state(bad=3), mc.FAILED)

    def test_files_failing_to_ingest_count(self):
        self.assertEqual(self.state(ok=4, ingest_failed=2, ingest_ok=40), mc.MIXED)
        self.assertEqual(self.state(ok=4, ingest_failed=2), mc.FAILED)

    def test_only_running_is_running_and_running_beside_finished_is_ignored(self):
        self.assertEqual(self.state(go=1), mc.RUNNING)
        self.assertEqual(self.state(ok=2, go=1), mc.HEALTHY)

    def test_cancelled_is_left_out_of_the_colour(self):
        self.assertEqual(self.state(ok=1, off=3), mc.HEALTHY)
        self.assertIsNone(self.state(off=2))

    def test_strength_is_count_against_expected(self):
        self.assertEqual([mc.level(n, 4) for n in (0, 1, 2, 3, 4, 9)], [0, 1, 2, 3, 4, 4])
        self.assertEqual(mc.level(1, 1 / 3), 4)

    def test_a_month_asked_for_is_kept_between_the_first_and_today(self):
        today, earliest = date(2026, 12, 14), date(2026, 11, 3)
        self.assertEqual(mc.parse_month("2026-11", earliest, today), date(2026, 11, 1))
        self.assertEqual(mc.parse_month("2025-01", earliest, today), date(2026, 11, 1))
        self.assertEqual(mc.parse_month("2027-05", earliest, today), date(2026, 12, 1))
        self.assertEqual(mc.parse_month("rubbish", earliest, today), date(2026, 12, 1))


@mock.patch("georiva.core.views.feed_calendar.timezone.now", return_value=NOW)
class PullFeedMonthTests(FeedPageBase):
    def setUp(self):
        super().setUp()
        self.feed = _pull(interval_minutes=360)
        DataFeed.objects.filter(pk=self.feed.pk).update(created=at(3))
        self.url = reverse("data_feed_detail", kwargs={"pk": self.feed.pk})

    def days(self, _now=None):
        soup = self.soup(self.url, **NOVEMBER)
        return soup, {
            int(square.select_one(".gr-cal__num").get_text()): square for square in soup.select(".gr-cal__day")
        }

    def classes(self, square):
        return set(square["class"])

    def test_four_runs_with_data_is_a_full_healthy_day(self, _now):
        for hour in (0, 6, 12, 18):
            _run(self.feed, at(4, hour))
        _soup, days = self.days()
        self.assertTrue({"gr-cal__day--healthy", "gr-cal__day--l4"} <= self.classes(days[4]))
        self.assertIn("4 runs: 4 with data", days[4]["aria-label"])
        self.assertIn("40 files", days[4]["aria-label"])
        self.assertEqual(days[4]["href"], f"{self.url}?day=2026-11-04")

    def test_fewer_runs_than_expected_is_paler(self, _now):
        _run(self.feed, at(4, 0))
        _run(self.feed, at(4, 6))
        _soup, days = self.days()
        self.assertIn("gr-cal__day--l2", self.classes(days[4]))

    def test_a_retry_that_recovers_counts_as_one_healthy_run(self, _now):
        failed = _run(self.feed, at(5, 6), status="failed", fetched=0)
        _run(self.feed, at(5, 6, 17), resumed_from=failed)
        _soup, days = self.days()
        self.assertIn("gr-cal__day--healthy", self.classes(days[5]))
        self.assertIn("1 run: 1 with data", days[5]["aria-label"])
        self.assertIn("1 recovered after retry", days[5]["aria-label"])

    def test_a_day_where_nothing_succeeded_is_failed_and_crossed(self, _now):
        _run(self.feed, at(6, 0), status="failed", fetched=0)
        _run(self.feed, at(6, 6), status="interrupted", fetched=0)
        _soup, days = self.days()
        self.assertIn("gr-cal__day--failed", self.classes(days[6]))
        self.assertIsNotNone(days[6].select_one(".gr-cal__mark--cross"))
        self.assertIn("1 failed, 1 interrupted", days[6]["aria-label"])

    def test_runs_finding_nothing_new_all_day(self, _now):
        _run(self.feed, at(7, 0), fetched=0)
        _soup, days = self.days()
        self.assertIn("gr-cal__day--nothing_new", self.classes(days[7]))

    def test_files_failing_to_ingest_make_the_day_mixed(self, _now):
        _run(self.feed, at(8, 0))
        prefix = self.feed.catalog.storage_prefix
        for name, status in (("a", FileIngestion.Status.FAILED), ("b", FileIngestion.Status.COMPLETED)):
            ingestion = FileIngestion.objects.create(bucket="incoming", file_path=f"{prefix}/{name}", status=status)
            FileIngestion.objects.filter(pk=ingestion.pk).update(created_at=at(8, 0, 10))
        _soup, days = self.days()
        self.assertIn("gr-cal__day--mixed", self.classes(days[8]))
        self.assertIsNotNone(days[8].select_one(".gr-cal__mark--dot"))
        self.assertIn("1 file failed to ingest", days[8]["aria-label"])

    def test_a_day_with_no_run_when_one_was_due_is_missed(self, _now):
        _run(self.feed, at(9, 18))
        _run(self.feed, at(11, 0))
        _soup, days = self.days()
        self.assertIn("gr-cal__day--missed", self.classes(days[10]))
        self.assertIn("No runs (4 expected)", days[10]["aria-label"])
        self.assertFalse(days[10].has_attr("href"))

    def test_days_before_the_feed_existed_are_plain(self, _now):
        _soup, days = self.days()
        self.assertIn("gr-cal__day--plain", self.classes(days[1]))
        self.assertIn("gr-cal__day--missed", self.classes(days[4]))

    def test_an_inactive_feed_misses_nothing(self, _now):
        DataFeed.objects.filter(pk=self.feed.pk).update(is_active=False)
        _soup, days = self.days()
        self.assertIn("gr-cal__day--plain", self.classes(days[10]))

    def test_a_day_of_only_cancelled_runs_is_plain_but_opens(self, _now):
        _run(self.feed, at(12, 0), status="cancelled", fetched=0)
        _soup, days = self.days()
        self.assertIn("gr-cal__day--plain", self.classes(days[12]))
        self.assertEqual(days[12]["href"], f"{self.url}?day=2026-11-12")

    def test_the_month_line_counts_each_state(self, _now):
        for day in range(3, 31):
            _run(self.feed, at(day, 0), status="failed" if day == 20 else "completed")
        soup, _days = self.days()
        summary = {
            row.get_text(" ", strip=True).split(" ", 1)[1]: int(row.select_one(".gr-cal__count").get_text())
            for row in soup.select(".gr-cal__summary li")
        }
        self.assertEqual(summary["Healthy"], 27)
        self.assertEqual(summary["Failed"], 1)
        self.assertEqual(summary["Missed"], 0)

    def test_it_pages_from_the_feeds_first_month_to_todays(self, _now):
        soup, _days = self.days()
        self.assertIsNone(soup.select_one('a[aria-label="Previous month"]'))
        self.assertIn("month=2026-12", soup.select_one('a[aria-label="Next month"]')["href"])

    def test_the_switch_marks_the_view_shown(self, _now):
        soup, _days = self.days()
        self.assertEqual(soup.select_one('.gr-views [aria-current="page"]').get_text(strip=True), "Calendar")
        self.assertIsNone(soup.select_one("table.gr-object-activity"))


class TheListNarrowedToADayTests(FeedPageBase):
    def test_the_day_narrows_the_rows_and_the_chips(self):
        feed = _pull()
        _run(feed, at(18, 0))
        _run(feed, at(18, 6), status="failed", fetched=0)
        _run(feed, at(19, 0))
        url = reverse("data_feed_detail", kwargs={"pk": feed.pk})
        soup = self.soup(url, day="2026-11-18")
        self.assertEqual(len(soup.select("table.gr-object-activity tbody tr")), 2)
        chips = [chip.get_text(" ", strip=True) for chip in soup.select(".gr-object-activity__chips a")]
        self.assertEqual(chips[0], "Day: Wed 18 Nov 2026")
        self.assertIn("All 2", chips)

    def test_its_chip_clears_the_day_and_keeps_the_outcome(self):
        feed = _pull()
        _run(feed, at(18, 0), status="failed", fetched=0)
        soup = self.soup(reverse("data_feed_detail", kwargs={"pk": feed.pk}), day="2026-11-18", outcome="failed")
        self.assertEqual(soup.select_one(".gr-filter--day")["href"], "?outcome=failed")

    def test_the_calendar_opens_on_the_days_month(self):
        feed = _pull()
        soup = self.soup(reverse("data_feed_detail", kwargs={"pk": feed.pk}), day="2026-11-18")
        calendar = soup.select(".gr-views a")[1]
        self.assertTrue(calendar["href"].endswith("?view=calendar&month=2026-11"))


@mock.patch("georiva.core.views.feed_calendar.timezone.now", return_value=NOW)
class PushFeedMonthTests(FeedPageBase):
    def days(self, feed):
        soup = self.soup(reverse("push_feed_page", args=[feed.pk]), **NOVEMBER)
        return {int(square.select_one(".gr-cal__num").get_text()): square for square in soup.select(".gr-cal__day")}

    def test_a_day_of_deliveries_says_how_they_ended(self, _now):
        feed = _push()
        _deliver(feed, at(10, 1))
        _deliver(feed, at(10, 2), status="rejected", ingestion=None)
        days = self.days(feed)
        self.assertIn("gr-cal__day--mixed", days[10]["class"])
        self.assertIn("2 deliveries: 1 ingested, 1 rejected", days[10]["aria-label"])

    def test_without_an_expected_interval_no_day_is_missed(self, _now):
        feed = _push()
        _deliver(feed, at(10, 1))
        _deliver(feed, at(20, 1))
        self.assertIn("gr-cal__day--plain", self.days(feed)[15]["class"])

    def test_with_one_a_quiet_day_is_missed(self, _now):
        feed = _push(expected_interval=timedelta(hours=6))
        type(feed).objects.filter(pk=feed.pk).update(expected_since=at(9, 0))
        _deliver(feed, at(10, 1))
        _deliver(feed, at(20, 1))
        days = self.days(feed)
        self.assertIn("gr-cal__day--missed", days[15]["class"])
        self.assertIn("gr-cal__day--plain", days[8]["class"])


@mock.patch("georiva.core.views.feed_calendar.timezone.now", return_value=NOW)
class HarvestFeedMonthTests(FeedPageBase):
    def test_a_harvest_counts_items_and_a_run_that_changed_nothing_is_nothing_new(self, _now):
        from .test_feed_page import _harvest

        feed = _harvest()
        DataFeed.objects.filter(pk=feed.pk).update(created=at(3))
        indexed = _run(feed, at(4, 0), fetched=0)
        FetchRun.objects.filter(pk=indexed.pk).update(harvest_indexed=12)
        _run(feed, at(5, 0), fetched=0)
        soup = self.soup(reverse("data_feed_detail", kwargs={"pk": feed.pk}), **NOVEMBER)
        days = {int(s.select_one(".gr-cal__num").get_text()): s for s in soup.select(".gr-cal__day")}
        self.assertIn("gr-cal__day--healthy", days[4]["class"])
        self.assertIn("12 items indexed", days[4]["aria-label"])
        self.assertIn("gr-cal__day--nothing_new", days[5]["class"])
