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
from django.test import TestCase
from django.urls import reverse
from django.utils import timezone

from georiva.core.models import Catalog
from georiva.core.views.catalog_tree import index_url
from georiva.core.views.feeds import HEALTH_KEYS
from georiva.harvest.models import HarvestFeed
from georiva.ingestion.models import Delivery, PushFeed
from georiva.ingestion.push_health import PushHealth
from georiva.organisations.testing import dial_org, make_organisation
from georiva.sources.health import Health
from georiva.sources.models import DataFeed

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
        rows = {row.name: str(row.kind_label) for row in self.client.get(self.url).context["feed_rows"]}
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
        counts = {chip["key"]: chip["count"] for chip in response.context["kind_chips"]}
        self.assertEqual(counts, {"pull": 1, "push": 1, "harvest": 1})
        self.assertEqual(response.context["all_kinds_count"], 3)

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

        chips = {chip["key"]: chip["count"] for chip in self.client.get(self.url).context["health_chips"]}
        self.assertEqual(chips, {"ok": 2, "overdue": 2})
        self.assertEqual(self.names(health="overdue"), ["Pull late", "Push late"])

    def test_health_chips_count_within_the_selected_kind(self):
        _pull("Pull broken", "pull-broken", last_run_status="failed", last_run_at=_ago(minutes=5))
        _push("Push rejecting", "push-rejecting", rejected_at=_ago(hours=1))

        response = self.client.get(self.url, {"kind": "push"})
        chips = {chip["key"]: chip["count"] for chip in response.context["health_chips"]}
        self.assertEqual(chips, {"rejections": 1})
        self.assertEqual(response.context["all_health_count"], 1)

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

    def test_every_state_has_a_key_and_states_sharing_one_read_the_same(self):
        self.assertEqual(set(HEALTH_KEYS), set(Health) | set(PushHealth))
        for key in set(HEALTH_KEYS.values()):
            states = [state for state, k in HEALTH_KEYS.items() if k == key]
            self.assertEqual(len({str(state.label) for state in states}), 1, key)
            self.assertEqual(len({state.rank for state in states}), 1, key)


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
        self.assertEqual(response.context["all_kinds_count"], 1)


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
        self.assertRedirects(response, f"{self.url}?kind=push&health=no-deliveries", fetch_redirect_response=False)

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
        self.assertLess(content.index(">CHIRPS Daily<"), content.index("gfeed-chip--critical"))

    def test_every_state_is_filled_with_its_colour(self):
        _pull("CHIRPS Daily", "chirps", last_run_status="success", last_run_at=_ago(minutes=5))
        _push("WRF surface", "wrf")
        response = self.client.get(self.url)
        self.assertContains(response, "gfeed-chip--positive")
        self.assertContains(response, "gfeed-chip--grey")

    def test_a_healthy_row_shows_no_reason(self):
        _pull("CHIRPS Daily", "chirps", last_run_status="success", last_run_at=_ago(minutes=5))
        self.assertNotContains(self.client.get(self.url), "gfeed-row__reason")

    def test_the_kind_tag_is_not_coloured_like_a_state(self):
        _push("WRF surface", "wrf")
        self.assertNotContains(self.client.get(self.url), "w-status--primary")


class CardLookTests(FeedsListingBase):
    """A card reads as one row, like a Catalog in the tree: a kind icon, health, and a
    muted data line; a body only when something is wrong."""

    def card(self, name, **params):
        soup = BeautifulSoup(self.client.get(self.url, params).content, "html.parser")
        link = soup.find("a", class_="gfeed-row__link", string=name)
        return link.find_parent("li", class_="gfeed-row")

    def data(self, card):
        return " ".join(card.find(class_="gfeed-row__data").get_text(" ", strip=True).split())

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
                self.assertIn(f"#icon-{icon}", str(card.find(class_="gfeed-row__kind")))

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
        self.assertEqual(self.data(self.card("WRF surface")), "expected every 6 hours · 1 file")

    def test_a_push_feed_with_no_schedule_says_no_cadence(self):
        _push("WRF surface", "wrf")
        self.assertEqual(self.data(self.card("WRF surface")), "Nothing delivered yet")

    def test_an_inactive_feed_is_set_aside_not_a_state(self):
        _pull("CHIRPS Daily", "chirps", is_active=False)
        card = self.card("CHIRPS Daily")
        self.assertIn("gfeed-row--inactive", card["class"])
        self.assertIsNone(card.find(class_="gfeed-chip"))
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

    def test_a_feed_with_nothing_yet_says_so(self):
        _pull("CHIRPS Daily", "chirps")
        _push("WRF surface", "wrf")
        self.assertIn("never run", self.data(self.card("CHIRPS Daily")))
        self.assertEqual(self.data(self.card("WRF surface")), "Nothing delivered yet")

    def test_a_healthy_feed_has_no_body(self):
        _pull("CHIRPS Daily", "chirps", last_run_status="success", last_run_at=_ago(minutes=5))
        self.assertIsNone(self.card("CHIRPS Daily").find(class_="gfeed-row__body"))

    def test_a_failure_reason_is_shown_whole(self):
        reason = "HTTPError 503 fetching gfs.t06z.pgrb2.0p25.f012 — upstream unavailable after 3 attempts, giving up"
        _pull("GFS", "gfs", last_run_status="failed", last_run_at=_ago(minutes=5), last_run_message=reason)
        self.assertEqual(self.card("GFS").find(class_="gfeed-row__reason").get_text(strip=True), reason)
