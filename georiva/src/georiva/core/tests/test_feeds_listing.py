"""The Feeds listing: pull, push and harvest feeds in one status board (#939).

Each kind's own rows are covered where its listing used to be tested
(sources/tests/test_data_feed_index.py, test_data_feed_rows.py,
ingestion/tests/test_push_feed_index.py). Here: what only a mixed listing has —
the kind tag and filter, health chips shared across kinds, one order over both,
and the old addresses leading here.
"""

from datetime import timedelta

from bs4 import BeautifulSoup
from django.contrib.auth import get_user_model
from django.db import connection
from django.test import TestCase
from django.test.utils import CaptureQueriesContext
from django.urls import reverse
from django.utils import timezone
from django_celery_beat.models import IntervalSchedule, PeriodicTask

from georiva.core.models import Catalog
from georiva.core.views.catalog_tree import index_url
from georiva.core.views.feed_history import HISTORY_LENGTH
from georiva.core.views.feeds import CHIP_LABELS, HEALTH_KEYS
from georiva.harvest.models import HarvestFeed
from georiva.ingestion.models import Delivery, PushFeed
from georiva.ingestion.push_health import PushHealth
from georiva.organisations.testing import dial_org, make_organisation
from georiva.sources.health import Health
from georiva.sources.models import DataFeed, FetchRun

User = get_user_model()


def _ago(**kwargs):
    return timezone.now() - timedelta(**kwargs)


def _catalog(slug, organisation=None):
    return Catalog.objects.create(
        organisation=organisation or make_organisation(), name=slug.title(), slug=slug, file_format="geotiff"
    )


def _pull(name, slug, organisation=None, **kwargs):
    return DataFeed.objects.create(name=name, catalog=_catalog(slug, organisation), **kwargs)


def _harvest(name, slug, **kwargs):
    return HarvestFeed.objects.create(
        name=name,
        catalog=_catalog(slug),
        upstream_url="https://stac.upstream.example/catalog.json",
        upstream_collection_id="rain",
        **kwargs,
    )


def _push(name, slug, organisation=None, accepted_at=None, rejected_at=None, overdue=False):
    feed = PushFeed.objects.create(catalog=_catalog(slug, organisation), name=name, valid_time_format="YYYYMMDD")
    if overdue:
        feed.expected_interval = timedelta(hours=6)
        feed.save()
        PushFeed.objects.filter(pk=feed.pk).update(expected_since=_ago(days=1))
    for status, at in (("accepted", accepted_at), ("rejected", rejected_at)):
        if at is not None:
            delivery = Delivery.objects.create(
                push_feed=feed, original_filename="f.nc", file_path="f.nc", correlation_id=None, status=status
            )
            Delivery.objects.filter(pk=delivery.pk).update(
                received_at=at, accepted_at=at if status == "accepted" else None
            )
    return feed


class FeedsListingBase(TestCase):
    def setUp(self):
        from georiva.sources.tests.support import ensure_base_datafeed_viewset

        ensure_base_datafeed_viewset()
        self.user = User.objects.create_superuser("op", "op@test.com", "pw")
        dial_org(self.client)
        self.client.force_login(self.user)
        self.url = reverse("feed_list")

    def names(self, **params):
        return [row.name for row in self.client.get(self.url, params).context["object_list"]]


class OneListingOfEveryKindTests(FeedsListingBase):
    def setUp(self):
        super().setUp()
        _pull("CHIRPS Daily", "chirps", last_run_status="success", last_run_at=_ago(minutes=5))
        _harvest("Upstream rain", "upstream", last_run_status="success", last_run_at=_ago(minutes=5))
        _push("WRF surface", "wrf", accepted_at=_ago(hours=1))

    def test_every_kind_is_listed_with_its_tag(self):
        rows = {row.name: str(row.kind_label) for row in self.client.get(self.url).context["rows"]}
        self.assertEqual(rows, {"CHIRPS Daily": "Pull", "Upstream rain": "Harvest", "WRF surface": "Push"})

    def test_each_kind_keeps_its_own_main_action(self):
        response = self.client.get(self.url)
        self.assertContains(response, ">Runs<", count=2)
        self.assertContains(response, ">Upload<")

    def test_the_kind_filter_narrows_to_one_kind(self):
        self.assertEqual(self.names(kind="pull"), ["CHIRPS Daily"])
        self.assertEqual(self.names(kind="harvest"), ["Upstream rain"])
        self.assertEqual(self.names(kind="push"), ["WRF surface"])

    def test_an_unknown_kind_shows_every_kind(self):
        self.assertEqual(len(self.names(kind="carrier-pigeon")), 3)

    def test_kind_chips_count_every_kind_whatever_the_filters(self):
        response = self.client.get(self.url, {"kind": "push", "health": "ok", "q": "wrf"})
        counts = {chip["key"]: chip["count"] for chip in response.context["chip_groups_by_param"]["kind"]["chips"]}
        self.assertEqual(counts, {"pull": 1, "push": 1, "harvest": 1})
        self.assertEqual(response.context["chip_groups_by_param"]["kind"]["all_count"], 3)

    def test_search_matches_the_catalog_as_well_as_the_name(self):
        self.assertEqual(self.names(q="Wrf"), ["WRF surface"])
        self.assertEqual(self.names(q="chirps"), ["CHIRPS Daily"])

    def test_the_header_adds_a_feed_through_the_add_data_chooser(self):
        self.assertContains(self.client.get(self.url), reverse("add_data"))


class SharedHealthTests(FeedsListingBase):
    def test_states_that_read_the_same_are_one_chip(self):
        _pull("Pull fine", "pull-fine", last_run_status="success", last_run_at=_ago(minutes=5))
        _push("Push fine", "push-fine", accepted_at=_ago(hours=1))
        _pull("Pull late", "pull-late", last_run_status="success", last_run_at=_ago(days=5), interval_minutes=360)
        _push("Push late", "push-late", overdue=True)

        health = self.client.get(self.url).context["chip_groups_by_param"]["health"]
        chips = {chip["key"]: chip["count"] for chip in health["chips"]}
        self.assertEqual(chips, {"attention": 2, "ok": 2, "overdue": 2})
        self.assertEqual(self.names(health="overdue"), ["Pull late", "Push late"])

    def test_health_chips_count_within_the_selected_kind(self):
        _pull("Pull broken", "pull-broken", last_run_status="failed", last_run_at=_ago(minutes=5))
        _push("Push rejecting", "push-rejecting", rejected_at=_ago(hours=1))

        response = self.client.get(self.url, {"kind": "push"})
        chips = {chip["key"]: chip["count"] for chip in response.context["chip_groups_by_param"]["health"]["chips"]}
        self.assertEqual(chips, {"attention": 1, "rejections": 1})
        self.assertEqual(response.context["chip_groups_by_param"]["health"]["all_count"], 1)

    def test_the_worst_feed_of_either_kind_comes_first(self):
        _pull("Aaa fine", "aaa", last_run_status="success", last_run_at=_ago(minutes=5))
        _push("Bbb rejecting", "bbb", rejected_at=_ago(hours=1))
        _pull("Ccc partial", "ccc", last_run_status="partial", last_run_at=_ago(minutes=5))
        _push("Ddd quiet", "ddd")

        self.assertEqual(self.names(), ["Bbb rejecting", "Ccc partial", "Aaa fine", "Ddd quiet"])

    def test_last_activity_orders_runs_and_deliveries_together(self):
        _pull("Ran an hour ago", "ran", last_run_status="success", last_run_at=_ago(hours=1))
        _push("Delivered a minute ago", "delivered", accepted_at=_ago(minutes=1))
        _pull("Never ran", "never")

        self.assertEqual(self.names(sort="last_activity"), ["Delivered a minute ago", "Ran an hour ago", "Never ran"])

    def test_every_state_has_a_key_and_states_sharing_one_rank_the_same(self):
        self.assertEqual(set(HEALTH_KEYS), set(Health) | set(PushHealth))
        for key in set(HEALTH_KEYS.values()):
            states = [state for state, k in HEALTH_KEYS.items() if k == key]
            self.assertEqual(len({state.rank for state in states}), 1, key)
            # They read the same, or the chip has a label of its own.
            if len({str(state.label) for state in states}) > 1:
                self.assertIn(key, CHIP_LABELS)


class EmptyStatesTests(FeedsListingBase):
    def test_no_feeds_leads_to_adding_the_first(self):
        response = self.client.get(self.url)
        self.assertContains(response, "No feeds yet.")
        self.assertContains(response, "Add your first feed")

    def test_a_filter_matching_nothing_offers_to_clear_it(self):
        _pull("CHIRPS Daily", "chirps", last_run_status="success", last_run_at=_ago(minutes=5))
        response = self.client.get(self.url, {"kind": "push", "q": "chirps"})
        self.assertContains(response, "Clear the filters")
        self.assertEqual(response.context["clear_filters_url"], "?")


class ScopingTests(FeedsListingBase):
    def test_another_organisations_feeds_of_either_kind_are_neither_listed_nor_counted(self):
        neighbour = make_organisation("neighbour-org")
        _pull("Their pull", "their-pull", organisation=neighbour)
        _push("Their push", "their-push", organisation=neighbour)
        _push("Our push", "our-push")

        response = self.client.get(self.url)
        self.assertEqual([row.name for row in response.context["object_list"]], ["Our push"])
        self.assertEqual(response.context["chip_groups_by_param"]["kind"]["all_count"], 1)


class OldAddressesTests(FeedsListingBase):
    def test_the_pull_feeds_address_opens_feeds_on_pull(self):
        response = self.client.get("/admin/data-feeds/", {"health": Health.FAILED.rank, "sort": "last_run", "q": "x"})
        self.assertRedirects(
            response,
            f"{self.url}?kind=pull&q=x&sort=last_activity&health=failed",
            fetch_redirect_response=False,
        )

    def test_the_push_feeds_address_opens_feeds_on_push(self):
        response = self.client.get("/admin/push-feeds/", {"health": PushHealth.NEW.rank})
        self.assertRedirects(response, f"{self.url}?kind=push&health=new", fetch_redirect_response=False)

    def test_an_unknown_old_health_value_is_dropped(self):
        response = self.client.get("/admin/data-feeds/", {"health": "999"})
        self.assertRedirects(response, f"{self.url}?kind=pull", fetch_redirect_response=False)

    def test_a_feeds_own_pages_lead_back_to_feeds(self):
        feed = _push("WRF surface", "wrf")
        response = self.client.get(reverse("push_feed_page", args=[feed.pk]))
        self.assertContains(response, f'href="{self.url}"')


class RowLayoutTests(FeedsListingBase):
    """A card names the feed and its kind first, then how it is doing."""

    def test_the_health_chip_comes_after_the_name(self):
        _pull("CHIRPS Daily", "chirps", last_run_status="failed", last_run_at=_ago(minutes=5))
        content = self.client.get(self.url).content.decode()
        self.assertLess(content.index(">CHIRPS Daily<"), content.index("gr-status--critical"))

    def test_every_state_is_filled_with_its_colour(self):
        _pull("CHIRPS Daily", "chirps", last_run_status="success", last_run_at=_ago(minutes=5))
        _push("WRF surface", "wrf")
        response = self.client.get(self.url)
        self.assertContains(response, "gr-status--positive")
        self.assertContains(response, "gr-status--grey")

    def test_a_healthy_row_shows_no_reason(self):
        _pull("CHIRPS Daily", "chirps", last_run_status="success", last_run_at=_ago(minutes=5))
        self.assertNotContains(self.client.get(self.url), "gr-cards-card__reason")

    def test_the_kind_tag_is_not_coloured_like_a_state(self):
        _push("WRF surface", "wrf")
        self.assertNotContains(self.client.get(self.url), "w-status--primary")


class CardLookTests(FeedsListingBase):
    """A card reads as one row, like a Catalog in the tree: a kind icon, health, and a
    muted data line; a body only when something is wrong."""

    def card(self, name, **params):
        soup = BeautifulSoup(self.client.get(self.url, params).content, "html.parser")
        link = soup.find("a", class_="gr-cards-card__link", string=name)
        return link.find_parent("li", class_="gr-cards-card")

    def data(self, card):
        return " ".join(card.find(class_="gr-cards-card__facts").get_text(" ", strip=True).split())

    def test_each_kind_has_its_own_icon(self):
        _pull("CHIRPS Daily", "chirps")
        _harvest("Upstream rain", "upstream")
        _push("WRF surface", "wrf")
        for name, kind, icon in (
            ("CHIRPS Daily", "pull", "download"),
            ("Upstream rain", "harvest", "globe"),
            ("WRF surface", "push", "upload"),
        ):
            with self.subTest(kind):
                card = self.card(name)
                self.assertIn(f"gfeed-row--{kind}", card["class"])
                self.assertIn(f"#icon-{icon}", str(card.find(class_="gr-cards-card__icon")))

    def test_the_kind_chips_carry_the_same_icons(self):
        _pull("CHIRPS Daily", "chirps")
        soup = BeautifulSoup(self.client.get(self.url).content, "html.parser")
        chip = soup.find("a", class_="gfeed-filter--pull")
        self.assertIn("#icon-download", str(chip))

    def test_the_menu_leads_to_the_catalog_in_the_catalogs_tree(self):
        feed = _pull("CHIRPS Daily", "chirps")
        link = next(a for a in self.card("CHIRPS Daily").find_all("a") if "Open in Catalogs" in a.get_text())
        self.assertEqual(link["href"], index_url(feed.catalog))

    def test_the_catalog_slug_is_not_on_the_card(self):
        _pull("CHIRPS Daily", "chirps-daily-catalog")
        self.assertNotIn("chirps-daily-catalog", self.card("CHIRPS Daily").get_text())

    def test_a_push_feed_says_its_cadence_and_deliveries(self):
        feed = _push("WRF surface", "wrf", accepted_at=_ago(hours=1))
        feed.expected_interval = timedelta(hours=6)
        feed.save()
        self.assertEqual(self.data(self.card("WRF surface")), "expected every 6 hours · 1 file · 0 collections")

    def test_a_push_feed_with_no_schedule_says_no_cadence(self):
        _push("WRF surface", "wrf", accepted_at=_ago(hours=1))
        self.assertEqual(self.data(self.card("WRF surface")), "1 file · 0 collections")

    def test_an_inactive_feed_is_set_aside_not_a_state(self):
        _pull("CHIRPS Daily", "chirps", is_active=False)
        card = self.card("CHIRPS Daily")
        self.assertIn("gr-cards-card--inactive", card["class"])
        self.assertIsNone(card.find(class_="gr-status"))
        self.assertEqual(card.find(class_="gr-badge--dashed").get_text(strip=True), "Inactive")

    def test_an_inactive_feed_keeps_its_health_filter_and_sorts_last(self):
        _pull("Archive", "archive", is_active=False)
        _pull("CHIRPS Daily", "chirps", last_run_status="success", last_run_at=_ago(minutes=5))
        self.assertEqual(self.names(), ["CHIRPS Daily", "Archive"])
        self.assertEqual(self.names(health="inactive"), ["Archive"])

    def test_the_data_line_counts_what_was_brought_in(self):
        _pull(
            "CHIRPS Daily",
            "chirps",
            interval_minutes=360,
            total_runs=1204,
            total_files_fetched=18330,
            total_bytes_transferred=2048,
        )
        self.assertEqual(self.data(self.card("CHIRPS Daily")), "every 6 hours · 0 collections · 1,204 runs · 2.0 KB")

    def test_a_feed_with_nothing_yet_says_so_under_its_row(self):
        _pull("CHIRPS Daily", "chirps")
        _push("WRF surface", "wrf")
        for name, words in (("CHIRPS Daily", "No runs yet"), ("WRF surface", "No deliveries yet")):
            with self.subTest(name):
                card = self.card(name)
                self.assertEqual(card.find(class_="gfeed-row__history").get_text(" ", strip=True), words)
                self.assertNotIn("never run", card.find(class_="gr-cards-card__facts").get_text())

    def test_a_failure_reason_is_shown_whole(self):
        reason = "HTTPError 503 fetching gfs.t06z.pgrb2.0p25.f012 — upstream unavailable after 3 attempts, giving up"
        _pull("GFS", "gfs", last_run_status="failed", last_run_at=_ago(minutes=5), last_run_message=reason)
        self.assertEqual(self.card("GFS").find(class_="gr-cards-card__reason").get_text(strip=True), reason)

    def test_a_feed_waiting_on_upstream_says_so_as_a_note(self):
        waiting = "4 files not published yet, due by 2027-01-25"
        _pull("CHIRPS", "chirps", last_run_status="empty", last_run_at=_ago(minutes=5), last_run_message=waiting)
        note = self.card("CHIRPS").find(class_="gr-cards-card__reason")
        self.assertIn("gr-cards-card__reason--waiting", note["class"])
        self.assertEqual(note.get_text(strip=True), waiting)


def _run(feed, status, minutes_ago, files_failed=0):
    run = FetchRun.objects.create(data_feed=feed, status=status, files_failed=files_failed)
    FetchRun.objects.filter(pk=run.pk).update(started_at=_ago(minutes=minutes_ago))
    return run


class HistoryStripTests(FeedsListingBase):
    """Under each row, its last runs or deliveries and when it next runs (#943)."""

    def card(self, name):
        soup = BeautifulSoup(self.client.get(self.url).content, "html.parser")
        return soup.find("a", class_="gr-cards-card__link", string=name).find_parent("li", class_="gr-cards-card")

    def marks(self, name):
        return [
            next(c.removeprefix("gfeed-mark--") for c in mark["class"] if c.startswith("gfeed-mark--"))
            for mark in self.card(name).find_all(class_="gfeed-mark")
        ]

    def test_the_strip_reads_oldest_first_in_each_outcomes_colour(self):
        feed = _pull("CHIRPS Daily", "chirps")
        _run(feed, FetchRun.Status.FAILED, 40)
        _run(feed, FetchRun.Status.INTERRUPTED, 30)
        _run(feed, FetchRun.Status.COMPLETED, 20, files_failed=2)
        _run(feed, FetchRun.Status.COMPLETED, 10)
        _run(feed, FetchRun.Status.RUNNING, 1)
        self.assertEqual(self.marks("CHIRPS Daily"), ["critical", "grey", "warning", "positive", "info"])

    def test_the_strip_holds_the_last_twenty_runs(self):
        feed = _pull("CHIRPS Daily", "chirps")
        _run(feed, FetchRun.Status.FAILED, 300)
        for n in range(HISTORY_LENGTH):
            _run(feed, FetchRun.Status.COMPLETED, 200 - n)
        self.assertEqual(self.marks("CHIRPS Daily"), ["positive"] * HISTORY_LENGTH)
        self.assertIn(f"Last {HISTORY_LENGTH} runs", self.card("CHIRPS Daily").get_text())

    def test_each_mark_says_its_outcome_and_when(self):
        feed = _pull("CHIRPS Daily", "chirps")
        _run(feed, FetchRun.Status.FAILED, 180)
        self.assertEqual(self.card("CHIRPS Daily").find(class_="gfeed-mark")["title"], "Failed 3\xa0hours ago")

    def test_a_push_feed_shows_its_deliveries(self):
        _push("WRF surface", "wrf", accepted_at=_ago(hours=2), rejected_at=_ago(hours=1))
        # Accepted, its file not yet ingested: pending, as the Deliveries tab says.
        self.assertEqual(self.marks("WRF surface"), ["info", "critical"])
        self.assertIn("Last 2 deliveries", self.card("WRF surface").get_text())

    def test_a_delivery_is_coloured_by_its_outcome_not_by_being_accepted(self):
        from georiva.core.storage import BucketType
        from georiva.ingestion.models import FileIngestion

        _push("WRF surface", "wrf", accepted_at=_ago(hours=2))
        FileIngestion.objects.create(bucket=BucketType.INCOMING, file_path="f.nc", status=FileIngestion.Status.FAILED)
        self.assertEqual(self.marks("WRF surface"), ["critical"])
        self.assertTrue(self.card("WRF surface").find(class_="gfeed-mark")["title"].startswith("Ingestion failed"))

    def test_the_next_run_is_read_from_the_feeds_beat_task(self):
        feed = _pull("CHIRPS Daily", "chirps", last_run_status="success", last_run_at=_ago(minutes=5))
        interval = IntervalSchedule.objects.create(every=6, period=IntervalSchedule.HOURS)
        task = PeriodicTask.objects.create(
            name=f"georiva.sources.tasks.run_data_feed_loader:{feed.pk}",
            task="georiva.sources.tasks.run_data_feed_loader",
            interval=interval,
        )
        PeriodicTask.objects.filter(pk=task.pk).update(last_run_at=_ago(hours=4))
        next_run = self.card("CHIRPS Daily").find(class_="gfeed-row__next")
        self.assertEqual(next_run.get_text(strip=True), "next run in ~2 hours")

    def test_the_next_run_is_the_first_wake_up_at_which_a_collection_is_due(self):
        from georiva.core.models import Collection
        from georiva.sources.models import DataFeedCollectionLink

        feed = _pull("CHIRPS", "chirps", last_run_status="empty", last_run_at=_ago(hours=4), interval_minutes=360)
        collection = Collection.objects.create(catalog=feed.catalog, name="Monthly", slug="monthly")
        DataFeedCollectionLink.objects.create(
            data_feed=feed, collection=collection, interval_minutes=1440, last_run_at=_ago(hours=4)
        )
        # Woken every 6 hours, last 4 hours ago: wake-ups in 2, 8, 14 and 20 hours.
        # The collection is due in 20 hours, so that is the one that runs it.
        PeriodicTask.objects.filter(name=f"georiva.sources.tasks.run_data_feed_loader:{feed.pk}").update(
            last_run_at=_ago(hours=4)
        )
        card = self.card("CHIRPS")

        self.assertEqual(card.find(class_="gfeed-row__next").get_text(strip=True), "next run in ~20 hours")
        self.assertIn("every 1 day", card.find(class_="gr-cards-card__facts").get_text(" ", strip=True))

    def test_a_collection_that_began_just_after_its_wake_up_runs_at_the_next(self):
        from georiva.core.models import Collection
        from georiva.sources.models import DataFeedCollectionLink

        feed = _pull("AIFS", "aifs", last_run_status="success", last_run_at=_ago(hours=4), interval_minutes=360)
        collection = Collection.objects.create(catalog=feed.catalog, name="AIFS", slug="aifs")
        # Its run began a moment after the wake-up that started it.
        began = _ago(hours=4) + timedelta(milliseconds=50)
        DataFeedCollectionLink.objects.create(data_feed=feed, collection=collection, last_run_at=began)
        PeriodicTask.objects.filter(name=f"georiva.sources.tasks.run_data_feed_loader:{feed.pk}").update(
            last_run_at=_ago(hours=4)
        )

        self.assertEqual(self._next("AIFS"), "next run in ~2 hours")

    def _running(self, feed, phases=()):
        return FetchRun.objects.create(
            data_feed=feed, status=FetchRun.Status.RUNNING, heartbeat_at=timezone.now(), phases=list(phases)
        )

    def _next(self, name):
        return self.card(name).find(class_="gfeed-row__next").get_text(strip=True)

    def test_a_running_feed_says_so(self):
        self._running(_pull("CHIRPS Daily", "chirps", last_run_status="success", last_run_at=_ago(minutes=1)))
        self.assertEqual(self._next("CHIRPS Daily"), "running now")

    def test_a_running_feed_says_which_stage_it_is_in_and_how_far_through(self):
        feed = _pull("CHIRPS Daily", "chirps", last_run_status="success", last_run_at=_ago(minutes=1))
        self._running(
            feed,
            [
                {"name": "Listing window", "status": "done", "position": 0, "total": None},
                {"name": "Indexing items", "status": "running", "position": 120, "total": 340},
                {"name": "Removing gone", "status": "pending", "position": 0, "total": None},
            ],
        )
        self.assertEqual(self._next("CHIRPS Daily"), "Indexing items · 120 / 340")

    def test_a_running_stage_with_no_total_is_named_alone(self):
        feed = _pull("CHIRPS Daily", "chirps", last_run_status="success", last_run_at=_ago(minutes=1))
        self._running(feed, [{"name": "Listing window", "status": "running", "position": 0, "total": None}])
        self.assertEqual(self._next("CHIRPS Daily"), "Listing window")

    def test_an_inactive_feed_has_no_next_run(self):
        _pull("CHIRPS Daily", "chirps", is_active=False)
        self.assertIsNone(self.card("CHIRPS Daily").find(class_="gfeed-row__next"))

    def test_a_scheduled_push_feed_says_when_the_next_delivery_is_expected(self):
        feed = _push("WRF surface", "wrf", accepted_at=_ago(hours=2))
        feed.expected_interval = timedelta(hours=6)
        feed.save()
        self.assertEqual(
            self.card("WRF surface").find(class_="gfeed-row__next").get_text(strip=True), "next expected in ~4 hours"
        )

    def test_a_page_reads_its_history_in_a_fixed_number_of_queries(self):
        def queries():
            with CaptureQueriesContext(connection) as captured:
                self.client.get(self.url)
            return len(captured)

        feed = _pull("Feed 0", "feed-0")
        _run(feed, FetchRun.Status.COMPLETED, 5)
        self._running(feed, [{"name": "Fetching", "status": "running", "position": 1, "total": 2}])
        _push("Push 0", "push-0", accepted_at=_ago(hours=1))
        few = queries()
        for n in range(1, 6):
            feed = _pull(f"Feed {n}", f"feed-{n}")
            for m in range(3):
                _run(feed, FetchRun.Status.COMPLETED, 5 + m)
            self._running(feed, [{"name": "Fetching", "status": "running", "position": 1, "total": 2}])
            _push(f"Push {n}", f"push-{n}", accepted_at=_ago(hours=1), rejected_at=_ago(hours=2))
        self.assertEqual(queries(), few)


class FeedHealthPanelTests(FeedsListingBase):
    """The home page's Feed health panel (ADR 0064): four groups, each a count and a square per
    feed, then the feeds needing attention, worst first, each with why."""

    def health(self):
        from django.test import RequestFactory

        from georiva.core.views.feed_health import feed_health

        request = RequestFactory().get("/admin/")
        request.user = self.user
        request.active_org = make_organisation()
        return feed_health(request)

    def groups(self):
        return {group.key: group for group in self.health().groups}

    def home(self):
        return BeautifulSoup(self.client.get(reverse("wagtailadmin_home")).content, "html.parser")

    def test_a_failing_harvest_needs_attention(self):
        _harvest("Upstream rain", "upstream", last_run_status="failed", last_run_at=_ago(minutes=5))

        self.assertEqual([row.name for row in self.groups()["attention"].rows], ["Upstream rain"])

    def test_every_feed_is_in_one_group_and_needing_attention_comes_worst_first(self):
        _pull("Pull fine", "pull-fine", last_run_status="success", last_run_at=_ago(minutes=5))
        _pull("Never ran", "never")
        _pull("Off", "off", is_active=False)
        _pull("Pull late", "pull-late", last_run_status="success", last_run_at=_ago(days=5), interval_minutes=360)
        _push("Push rejecting", "push-rejecting", rejected_at=_ago(hours=1))

        health = self.health()
        counts = {group.key: group.count for group in health.groups}
        self.assertEqual(counts, {"attention": 2, "ok": 1, "running": 0, "new": 1, "inactive": 1})
        self.assertEqual(health.total, 5)
        self.assertEqual([row.name for row in health.attention], ["Push rejecting", "Pull late"])

    def test_each_group_opens_the_listing_on_the_same_feeds(self):
        _pull("Pull broken", "pull-broken", last_run_status="failed", last_run_at=_ago(minutes=5))
        _push("Push rejecting", "push-rejecting", rejected_at=_ago(hours=1))
        _pull("Pull fine", "pull-fine", last_run_status="success", last_run_at=_ago(minutes=5))
        _pull("Never ran", "never")

        for group in self.health().groups:
            listed = [row.name for row in self.client.get(group.url).context["object_list"]]
            self.assertEqual(sorted(listed), sorted(row.name for row in group.rows), group.key)

    def test_each_feed_needing_attention_says_why(self):
        from georiva.core.storage import BucketType
        from georiva.ingestion.models import FileIngestion

        _pull(
            "Pull broken",
            "pull-broken",
            last_run_status="failed",
            last_run_at=_ago(minutes=5),
            last_run_message="Source answered 503",
        )
        _push("WRF surface", "wrf", accepted_at=_ago(hours=2))
        FileIngestion.objects.create(bucket=BucketType.INCOMING, file_path="f.nc", status=FileIngestion.Status.FAILED)

        reasons = {row.name: row.reason for row in self.health().attention}
        self.assertEqual(reasons["Pull broken"], "Source answered 503")
        self.assertTrue(reasons["WRF surface"].startswith("Latest delivery failed to ingest"), reasons)
        self.assertTrue(reasons["WRF surface"].endswith("f.nc"), reasons)

    def test_the_listing_it_opens_shows_its_filter_as_a_chip(self):
        _pull("Pull broken", "pull-broken", last_run_status="failed", last_run_at=_ago(minutes=5))
        _push("Push rejecting", "push-rejecting", rejected_at=_ago(hours=1))
        _pull("Pull fine", "pull-fine", last_run_status="success", last_run_at=_ago(minutes=5))

        chips = self.client.get(self.url, {"health": "attention"}).context["chip_groups_by_param"]["health"]["chips"]
        first = chips[0]
        self.assertEqual(
            (first["key"], str(first["label"]), first["count"], first["on"]), ("attention", "Needs attention", 2, True)
        )

    def test_a_pull_feed_never_run_and_a_push_feed_with_no_deliveries_are_one_new_chip(self):
        _pull("Never ran", "never")
        _push("Quiet push", "quiet")

        health = self.client.get(self.url).context["chip_groups_by_param"]["health"]
        chips = {chip["key"]: (str(chip["label"]), chip["count"]) for chip in health["chips"]}
        self.assertEqual(chips, {"new": ("New", 2)})
        self.assertEqual(sorted(self.names(health="new")), ["Never ran", "Quiet push"])

    def test_a_switched_off_feeds_square_is_dashed(self):
        _pull("Off", "off", is_active=False)

        group = self.home().select_one(".gr-feed-health__group--inactive")
        self.assertIn("Inactive", group.get_text())
        self.assertEqual(group.select_one(".gr-feed-health__square")["title"], "Off: Inactive")

    def test_a_squares_title_names_the_feed_and_its_state_and_opens_it(self):
        feed = _pull("Pull broken", "pull-broken", last_run_status="failed", last_run_at=_ago(minutes=5))

        square = self.home().select_one(".gr-feed-health__square")
        self.assertEqual(square["title"], "Pull broken: Failed")
        self.assertEqual(square["href"], reverse("data_feed_detail", kwargs={"pk": feed.pk}))
        self.assertIn("gr-feed-health__square--critical", square["class"])

    def test_squares_past_the_limit_are_counted(self):
        from georiva.core.views import feed_health

        for n in range(3):
            _pull(f"Fine {n}", f"fine-{n}", last_run_status="success", last_run_at=_ago(minutes=5))
        original, feed_health.SQUARE_LIMIT = feed_health.SQUARE_LIMIT, 2
        try:
            healthy = self.groups()["ok"]
        finally:
            feed_health.SQUARE_LIMIT = original
        self.assertEqual((len(healthy.rows), healthy.more, healthy.count), (2, 1, 3))

    def test_nothing_needing_attention_is_said_and_its_group_is_grey(self):
        _pull("Pull fine", "pull-fine", last_run_status="success", last_run_at=_ago(minutes=5))

        self.assertEqual(self.groups()["attention"].colour, "grey")
        self.assertIn("No feed needs attention.", self.home().select_one(".gr-feed-health").get_text())

    def test_a_collection_no_feed_fills_whose_latest_ingestion_failed_is_named(self):
        from georiva.core.models import Collection
        from georiva.ingestion.models import FileIngestion

        catalog = _catalog("uploads")
        collection = Collection.objects.create(catalog=catalog, name="Legacy rain", slug="legacy")
        failed = FileIngestion.objects.create(bucket="sources", file_path="a.tif", status=FileIngestion.Status.FAILED)
        failed.collections.add(collection)

        orphans = self.health().orphans
        self.assertEqual([orphan.name for orphan in orphans], ["Legacy rain"])
        self.assertIn("group=collection%3Auploads%2Flegacy", orphans[0].url)

    def test_a_push_feeds_collections_are_its_own(self):
        from georiva.core.models import Collection
        from georiva.ingestion.models import FileIngestion

        feed = _push("WRF surface", "wrf")
        collection = Collection.objects.create(catalog=feed.catalog, name="WRF", slug="wrf")
        failed = FileIngestion.objects.create(bucket="sources", file_path="a.nc", status=FileIngestion.Status.FAILED)
        failed.collections.add(collection)

        self.assertEqual(self.health().orphans, [])

    def test_another_organisations_feeds_are_not_counted(self):
        neighbour = make_organisation("neighbour-org")
        _pull("Their pull", "their-pull", organisation=neighbour, last_run_status="failed", last_run_at=_ago(hours=1))
        _push("Our push", "our-push", accepted_at=_ago(hours=1))

        health = self.health()
        self.assertEqual(health.total, 1)
        self.assertEqual(health.attention, [])

    def test_it_replaces_recent_failures_on_the_home_page(self):
        _pull("Pull broken", "pull-broken", last_run_status="failed", last_run_at=_ago(minutes=5))

        home = self.home()
        panel = home.select_one(".gr-feed-health")
        self.assertIn("Feed health", panel.select_one(".gr-panel__title").get_text())
        self.assertIsNotNone(panel.find("a", href=reverse("events_failures")))
        self.assertIsNone(home.select_one(".gr-failures"))

    def test_its_queries_do_not_grow_with_the_feeds(self):
        from georiva.core.storage import BucketType
        from georiva.ingestion.models import FileIngestion

        def queries():
            with CaptureQueriesContext(connection) as captured:
                self.health()
            return len(captured)

        # One of each kind and of each reason that reads more, then more of them.
        FileIngestion.objects.create(bucket=BucketType.INCOMING, file_path="f.nc", status=FileIngestion.Status.FAILED)
        _pull("Pull 0", "pull-0", last_run_status="failed", last_run_at=_ago(minutes=5))
        _harvest("Harvest 0", "harvest-0", last_run_status="failed", last_run_at=_ago(minutes=5))
        _push("Push 0", "push-0", accepted_at=_ago(hours=1))
        few = queries()
        for n in range(1, 4):
            _pull(f"Pull {n}", f"pull-{n}", last_run_status="failed", last_run_at=_ago(minutes=5))
            _harvest(f"Harvest {n}", f"harvest-{n}", last_run_status="failed", last_run_at=_ago(minutes=5))
            _push(f"Push {n}", f"push-{n}", accepted_at=_ago(hours=1))
        self.assertEqual(queries(), few)
