"""A feed's page: one shell whatever its kind (ADR 0060).

Each tab's own body is covered where its page used to be tested. Here: what the
shell itself promises — the same header for every kind, the tabs each kind
declares, why the health is what it is, the old addresses leading to their
tabs, and pages under a tab keeping the shell.
"""

from datetime import timedelta
from unittest import mock

from bs4 import BeautifulSoup
from django.contrib.auth import get_user_model
from django.test import TestCase
from django.urls import reverse
from django.utils import timezone

from georiva.core.models import Catalog, Collection
from georiva.harvest.models import HarvestFeed
from georiva.ingestion.models import Delivery, PushFeed
from georiva.organisations.testing import dial_org, make_organisation
from georiva.sources.models import DataFeed, DataFeedCollectionLink, FetchRun

User = get_user_model()


def _catalog(slug):
    return Catalog.objects.create(organisation=make_organisation(), name=slug.title(), slug=slug, file_format="grib")


def _pull(**kwargs):
    return DataFeed.objects.create(name="IFS forecasts", catalog=_catalog("ifs"), **kwargs)


def _harvest(**kwargs):
    return HarvestFeed.objects.create(
        name="Upstream rain",
        catalog=_catalog("upstream"),
        upstream_url="https://stac.upstream.example/catalog.json",
        upstream_collection_id="rain",
        **kwargs,
    )


def _push(**kwargs):
    return PushFeed.objects.create(catalog=_catalog("wrf"), name="WRF surface", valid_time_format="YYYYMMDD", **kwargs)


class FeedPageBase(TestCase):
    def setUp(self):
        from georiva.sources.tests.support import ensure_base_datafeed_viewset

        ensure_base_datafeed_viewset()
        self.user = User.objects.create_superuser("op", "op@test.com", "pw")
        dial_org(self.client)
        self.client.force_login(self.user)

    def soup(self, url, **params):
        response = self.client.get(url, params)
        self.assertEqual(response.status_code, 200)
        return BeautifulSoup(response.content, "html.parser")

    def tabs(self, soup):
        strip = soup.select_one(".gr-settings-tabs")
        return [link.get_text(strip=True) for link in strip.select("a")]

    def current_tab(self, soup):
        return soup.select_one('.gr-settings-tabs a[aria-current="page"]').get_text(strip=True)


class EveryKindHasTheShellTests(FeedPageBase):
    def test_a_pull_feed_opens_on_its_runs(self):
        feed = _pull()
        soup = self.soup(reverse("data_feed_detail", kwargs={"pk": feed.pk}))
        self.assertEqual(soup.select_one(".gr-object-page__name").get_text(strip=True), "IFS forecasts")
        self.assertEqual(soup.select_one(".gr-object-page__kind-label").get_text(strip=True), "Pull feed")
        self.assertEqual(self.tabs(soup), ["Runs", "Ingestions", "Collections", "Derived products", "Settings"])
        self.assertEqual(self.current_tab(soup), "Runs")

    def test_a_harvest_feed_has_no_ingestions(self):
        feed = _harvest()
        soup = self.soup(reverse("data_feed_detail", kwargs={"pk": feed.pk}))
        self.assertEqual(soup.select_one(".gr-object-page__kind-label").get_text(strip=True), "Harvest feed")
        self.assertEqual(self.tabs(soup), ["Runs", "Collections", "Derived products", "Settings"])

    def test_a_push_feed_opens_on_its_deliveries(self):
        feed = _push()
        soup = self.soup(reverse("push_feed_page", args=[feed.pk]))
        self.assertEqual(soup.select_one(".gr-object-page__kind-label").get_text(strip=True), "Push feed")
        self.assertEqual(
            self.tabs(soup), ["Deliveries", "Upload", "Senders", "Collections", "Derived products", "Settings"]
        )
        self.assertEqual(self.current_tab(soup), "Deliveries")

    def test_every_tab_of_every_kind_draws_the_shell(self):
        pull, harvest, push = _pull(), _harvest(), _push()
        urls = [
            reverse("data_feed_ingestions", kwargs={"feed_pk": pull.pk}),
            reverse("feed_derived_products", args=[pull.pk]),
            reverse("feed_derived_products", args=[harvest.pk]),
            reverse("push_feed_derived_products", args=[push.pk]),
            reverse("data_feed_settings_collections", kwargs={"pk": pull.pk}),
            reverse("data_feed_collections", kwargs={"pk": pull.pk}),
            reverse("data_feed_collections", kwargs={"pk": harvest.pk}),
            reverse("push_feed_collections", args=[push.pk]),
            reverse("data_feed_edit", kwargs={"pk": pull.pk}),
            reverse("data_feed_edit", kwargs={"pk": harvest.pk}),
            reverse("harvest_settings_upstream", args=[harvest.pk]),
            reverse("harvest_settings_variables", args=[harvest.pk]),
            reverse("push_feed_upload", args=[push.pk]),
            reverse("push_feed_senders", args=[push.pk]),
            reverse("push_feed_settings_collections", args=[push.pk]),
            reverse("push_feed_edit", args=[push.pk]),
            reverse("push_feed_file_format", args=[push.pk]),
        ]
        for url in urls:
            with self.subTest(url=url):
                soup = self.soup(url)
                self.assertIsNotNone(soup.select_one(".gr-object-page__head"))
                self.assertIsNotNone(soup.select_one('.gr-settings-tabs a[aria-current="page"]'))

    def test_a_push_feed_names_its_file_shape_in_the_header(self):
        soup = self.soup(reverse("push_feed_page", args=[_push().pk]))
        facts = soup.select_one(".gr-object-page__facts").get_text(" ", strip=True)
        self.assertIn("Format", facts)
        self.assertIn("YYYYMMDD", facts)

    def test_only_a_pull_or_harvest_feed_can_be_run_now(self):
        pull_soup = self.soup(reverse("data_feed_detail", kwargs={"pk": _pull().pk}))
        push_soup = self.soup(reverse("push_feed_page", args=[_push().pk]))
        self.assertIsNotNone(pull_soup.select_one('.gr-object-page__head .gr-panel__actions input[value="fetch_now"]'))
        self.assertIsNone(push_soup.select_one('.gr-object-page__head .gr-panel__actions input[value="fetch_now"]'))


class WhyTheHealthIsWhatItIsTests(FeedPageBase):
    def reason(self, url):
        node = self.soup(url).select_one(".gr-object-page__reason")
        return node.get_text(strip=True) if node else ""

    def test_a_failed_pull_feed_says_why(self):
        feed = _pull(last_run_status="failed", last_run_at=timezone.now(), last_run_message="Source answered 503")
        self.assertEqual(self.reason(reverse("data_feed_detail", kwargs={"pk": feed.pk})), "Source answered 503")

    def test_a_stopped_harvest_says_so_at_the_top(self):
        feed = _harvest(upstream_refusal="The store has no arrays any more.")
        self.assertIn("Harvests stopped", self.reason(reverse("data_feed_detail", kwargs={"pk": feed.pk})))

    def test_an_overdue_push_feed_says_since_when(self):
        feed = _push(expected_interval=timedelta(hours=6))
        PushFeed.objects.filter(pk=feed.pk).update(expected_since=timezone.now() - timedelta(days=1))
        self.assertIn("Overdue", self.reason(reverse("push_feed_page", args=[feed.pk])))

    def test_the_reason_is_a_band_right_under_the_panels_head(self):
        feed = _pull(last_run_status="failed", last_run_at=timezone.now(), last_run_message="Source answered 503")
        head = self.soup(reverse("data_feed_detail", kwargs={"pk": feed.pk})).select_one(".gr-object-page__head")
        self.assertEqual(head.select_one(".gr-panel__head .gr-object-page__name").get_text(strip=True), "IFS forecasts")
        alert = head.select_one(".gr-panel__head").find_next_sibling()
        self.assertEqual(alert["class"][0], "gr-panel__alert")
        self.assertEqual(alert.get_text(strip=True), "Source answered 503")

    def test_a_healthy_feed_says_nothing(self):
        feed = _pull(last_run_status="success", last_run_at=timezone.now())
        self.assertEqual(self.reason(reverse("data_feed_detail", kwargs={"pk": feed.pk})), "")


class RhythmPanelTests(FeedPageBase):
    """The panel under the facts: the last runs or deliveries, the last one, and what happens next."""

    def blocks(self, url):
        panel = self.soup(url).select_one(".gfeed-rhythm")
        return [" ".join(block.get_text(" ", strip=True).split()) for block in panel.select(".gfeed-rhythm__block")]

    def schedule(self, feed, *, every_hours, last_run_ago):
        from django_celery_beat.models import IntervalSchedule, PeriodicTask

        interval = IntervalSchedule.objects.create(every=every_hours, period=IntervalSchedule.HOURS)
        PeriodicTask.objects.create(
            name=f"georiva.sources.tasks.run_data_feed_loader:{feed.pk}",
            task="georiva.sources.tasks.run_data_feed_loader",
            interval=interval,
            last_run_at=timezone.now() - last_run_ago,
        )

    def test_each_bar_opens_its_own_run(self):
        feed = _pull()
        run = FetchRun.objects.create(data_feed=feed, status="completed", started_at=timezone.now())
        soup = self.soup(reverse("data_feed_detail", kwargs={"pk": feed.pk}))
        (bar,) = soup.select(".gfeed-rhythm__bar")
        self.assertEqual(
            bar["href"], reverse("data_feed_fetch_run_detail", kwargs={"feed_pk": feed.pk, "run_pk": run.pk})
        )

    def test_the_last_run_says_why_it_stopped(self):
        feed = _pull()
        FetchRun.objects.create(
            data_feed=feed, status="failed", started_at=timezone.now(), error_message="Source answered 503"
        )
        _marks, last, _next = self.blocks(reverse("data_feed_detail", kwargs={"pk": feed.pk}))
        self.assertIn("Failed", last)
        self.assertIn("Source answered 503", last)

    def test_a_scheduled_feed_says_when_it_next_runs(self):
        feed = _pull(interval_minutes=360)
        self.schedule(feed, every_hours=6, last_run_ago=timedelta(hours=4))
        *_rest, next_block = self.blocks(reverse("data_feed_detail", kwargs={"pk": feed.pk}))
        self.assertEqual(next_block, "Next run In ~2 hours Every 6 hours")

    def test_an_inactive_feed_says_it_is_not_scheduled(self):
        feed = _pull(is_active=False)
        *_rest, next_block = self.blocks(reverse("data_feed_detail", kwargs={"pk": feed.pk}))
        self.assertEqual(next_block, "Next run Not scheduled The feed is inactive")

    def test_a_feed_never_run_says_so(self):
        feed = _pull()
        marks, last, _next = self.blocks(reverse("data_feed_detail", kwargs={"pk": feed.pk}))
        self.assertEqual(marks, "Last 0 runs No runs yet")
        self.assertEqual(last, "Last run Never")

    def test_an_overdue_push_feed_says_by_how_much(self):
        feed = _push(expected_interval=timedelta(hours=6))
        PushFeed.objects.filter(pk=feed.pk).update(expected_since=timezone.now() - timedelta(days=1))
        *_rest, next_block = self.blocks(reverse("push_feed_page", args=[feed.pk]))
        self.assertEqual(next_block, "Next delivery Overdue by 18 hours Expected every 6 hours")

    def test_the_last_delivery_names_its_file_and_its_bar_opens_its_timeline(self):
        feed = _push()
        delivery = Delivery.receive(push_feed=feed, filename="wrf_06.grib", file_path="test-org/wrf/wrf_06.grib")
        soup = self.soup(reverse("push_feed_page", args=[feed.pk]))
        self.assertIn("wrf_06.grib", soup.select(".gfeed-rhythm__block")[1].get_text())
        self.assertEqual(soup.select_one(".gfeed-rhythm__bar")["href"], delivery.timeline_url())

    def test_the_schedule_and_the_last_run_leave_the_facts_line(self):
        feed = _pull(last_run_status="success", last_run_at=timezone.now())
        facts = self.soup(reverse("data_feed_detail", kwargs={"pk": feed.pk})).select_one(".gr-object-page__facts")
        self.assertNotIn("Every", facts.get_text())
        self.assertNotIn("Ran", facts.get_text())


class AddressesTests(FeedPageBase):
    def test_fetch_runs_leads_to_the_runs_tab_keeping_its_filter(self):
        feed = _pull()
        response = self.client.get(reverse("data_feed_fetch_runs", kwargs={"feed_pk": feed.pk}), {"status": "failed"})
        target = reverse("data_feed_detail", kwargs={"pk": feed.pk}) + "?outcome=failed"
        self.assertRedirects(response, target, fetch_redirect_response=False)

    def test_run_now_posts_to_the_feeds_own_address(self):
        feed = _pull()
        with mock.patch.object(DataFeed, "run_now") as run_now:
            response = self.client.post(reverse("data_feed_detail", kwargs={"pk": feed.pk}), {"action": "fetch_now"})
        target = reverse("data_feed_detail", kwargs={"pk": feed.pk})
        self.assertRedirects(response, target, fetch_redirect_response=False)
        run_now.assert_called_once()

    def test_another_organisations_feed_is_not_found(self):
        feed = DataFeed.objects.create(name="Theirs", catalog=_catalog("theirs"))
        Catalog.objects.filter(pk=feed.catalog_id).update(organisation=make_organisation(slug="other-org"))
        response = self.client.get(reverse("data_feed_detail", kwargs={"pk": feed.pk}))
        self.assertEqual(response.status_code, 404)


class ActivityTests(FeedPageBase):
    def test_runs_are_counted_by_outcome_and_filtered(self):
        feed = _pull()
        now = timezone.now()
        for status in ("completed", "completed", "failed"):
            FetchRun.objects.create(data_feed=feed, status=status, started_at=now, finished_at=now)
        url = reverse("data_feed_detail", kwargs={"pk": feed.pk})
        found = self.soup(url).select(".gr-object-activity__chips .gr-filter")
        chips = {chip.get_text(" ", strip=True) for chip in found}
        self.assertEqual(chips, {"All 3", "Completed 2", "Failed 1"})
        rows = self.soup(url, outcome="failed").select("tbody tr")
        self.assertEqual(len(rows), 1)

    def test_a_rejected_delivery_can_be_retried_from_its_row(self):
        feed = _push()
        Delivery.objects.create(push_feed=feed, original_filename="f.nc", status="rejected", reason="no run hour")
        soup = self.soup(reverse("push_feed_page", args=[feed.pk]))
        row = soup.select_one("tbody tr")
        self.assertIn("no run hour", row.get_text(" ", strip=True))
        self.assertIsNotNone(row.select_one("form button"))


class PagesUnderATabTests(FeedPageBase):
    def test_a_run_keeps_its_feeds_shell(self):
        feed = _pull()
        run = FetchRun.objects.create(data_feed=feed, status="completed", started_at=timezone.now())
        soup = self.soup(reverse("data_feed_fetch_run_detail", kwargs={"feed_pk": feed.pk, "run_pk": run.pk}))
        self.assertEqual(self.current_tab(soup), "Runs")
        self.assertEqual(soup.select_one(".gr-object-page__name").get_text(strip=True), "IFS forecasts")


class CollectionsTests(FeedPageBase):
    def test_a_harvest_has_no_collections_step_its_one_collection_is_a_step(self):
        # Its Collections are its Collection step (ADR 0061 §2): the old address leads to its Settings.
        feed = _harvest()
        collection = Collection.objects.create(catalog=feed.catalog, name="Rain", slug="rain")
        DataFeedCollectionLink.objects.create(data_feed=feed, collection=collection)
        response = self.client.get(reverse("data_feed_settings_collections", kwargs={"pk": feed.pk}))
        self.assertRedirects(response, reverse("feed_settings", kwargs={"kind": "pull", "feed_pk": feed.pk}), 302, 302)

    def test_a_collection_card_opens_its_settings_under_the_feed(self):
        feed = _pull()
        collection = Collection.objects.create(catalog=feed.catalog, name="Rain", slug="rain")
        DataFeedCollectionLink.objects.create(data_feed=feed, collection=collection)
        soup = self.soup(reverse("data_feed_settings_collections", kwargs={"pk": feed.pk}))
        links = {a.get_text(strip=True): a["href"] for a in soup.select(".gr-object-card__actions a")}
        self.assertNotIn("Edit config", links)
        self.assertEqual(
            links["Settings"],
            reverse(
                "feed_settings_collection", kwargs={"kind": "pull", "feed_pk": feed.pk, "collection_pk": collection.pk}
            ),
        )

    def test_a_push_feed_shows_its_collections_as_cards(self):
        feed = _push()
        Collection.objects.create(catalog=feed.catalog, name="Surface", slug="surface")
        soup = self.soup(reverse("push_feed_settings_collections", args=[feed.pk]))
        self.assertEqual([card.get_text(strip=True) for card in soup.select(".gr-object-card__name")], ["Surface"])
