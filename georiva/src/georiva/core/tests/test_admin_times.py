"""The admin says the times of data, runs and activity in UTC, and says so (#1079).

Read by someone whose account is in Nairobi, three hours ahead: a run is known by its UTC
hour, and a feed's calendar counts UTC days, so the lists beside them must not shift.
"""

import re
from datetime import UTC, datetime, timedelta
from unittest import mock

from bs4 import BeautifulSoup
from django.contrib.auth import get_user_model
from django.test import TestCase
from django.urls import reverse
from wagtail.users.models import UserProfile

from georiva.core.models import Collection, Item
from georiva.events.recording import record
from georiva.events.testing import event_context
from georiva.ingestion.models import Delivery, RunIngestion, RunIngestionClosed
from georiva.organisations.testing import dial_org, make_org_tree, make_organisation
from georiva.processing.models import DerivationRun, DerivedProduct
from georiva.sources.models import FetchedFile, FetchRun
from georiva.timeseries_store.models import TimeseriesStore

from .test_feed_page import _pull, _push

RUN = datetime(2026, 3, 1, 0, 0, tzinfo=UTC)
#: The first of March in UTC, and the second in Nairobi.
LATE = datetime(2026, 3, 1, 22, 30, tzinfo=UTC)


class NairobiTestCase(TestCase):
    def setUp(self):
        from georiva.sources.tests.support import ensure_base_datafeed_viewset

        ensure_base_datafeed_viewset()
        self.user = get_user_model().objects.create_superuser("op", "op@example.org", "pw")
        UserProfile.objects.create(user=self.user, current_time_zone="Africa/Nairobi")
        self.client.force_login(self.user)
        dial_org(self.client)

    def soup(self, url, **params):
        response = self.client.get(url, params)
        self.assertEqual(response.status_code, 200)
        return BeautifulSoup(response.content, "html.parser")

    def text(self, url, **params):
        return " ".join(self.soup(url, **params).get_text(" ").split())


class ItemTimeTests(NairobiTestCase):
    def setUp(self):
        super().setUp()
        tree = make_org_tree(make_organisation())
        tree["item"].delete()
        self.collection = tree["collection"]
        Collection.objects.filter(pk=self.collection.pk).update(
            time_start=RUN, time_end=RUN + timedelta(hours=6), is_forecast=True
        )
        self.item = Item.objects.create(collection=self.collection, time=RUN + timedelta(hours=6), reference_time=RUN)
        self.items_url = reverse("collection_items_list", args=[self.collection.pk])

    def test_the_items_table_says_run_and_valid_time_in_utc(self):
        row = self.soup(self.items_url).select_one(".ci-items-table tbody tr")
        text = " ".join(row.get_text(" ").split())
        self.assertIn("2026-03-01 00:00 UTC", text)
        self.assertIn("2026-03-01 06:00 UTC (+6h)", text)
        self.assertIn("Delete the 2026-03-01 00:00 UTC run", text)
        self.assertEqual(row.select_one(".ci-select-item")["aria-label"], "Select the item valid 2026-03-01 06:00 UTC")

    def test_the_time_extent_says_utc(self):
        self.assertIn("2026-03-01 00:00 UTC → 2026-03-01 06:00 UTC", self.text(self.items_url))

    def test_the_delete_page_and_its_message_name_the_same_run(self):
        url = reverse("collection_items_delete", args=[self.collection.pk])
        page = self.text(url, run=RUN.isoformat())
        self.assertIn("Delete the 2026-03-01 00:00 UTC run", page)
        self.assertIn("Valid times 2026-03-01 06:00 UTC", page)

        with mock.patch("georiva.core.tasks.delete_run_items.delay"):
            # The run may be written with any offset; it is named by its UTC hour.
            response = self.client.post(url, {"run": "2026-03-01T03:00:00+03:00"}, follow=True)
        self.assertContains(response, "Deleting the 2026-03-01 00:00 UTC run")

    def test_the_runs_a_delete_reopens_or_drops_say_utc(self):
        RunIngestion.objects.create(collection=self.collection, reference_time=RUN)
        page = self.soup(reverse("collection_items_delete", args=[self.collection.pk]), id=self.item.pk)
        listed = [li.get_text(strip=True) for li in page.select(".gr-delete-runs li")]
        self.assertEqual(listed, ["2026-03-01 00:00 UTC"])

    def test_an_items_page_is_titled_in_utc(self):
        soup = self.soup(reverse("item_preview", args=[self.item.pk]))
        self.assertIn("2026-03-01 06:00 UTC", soup.title.get_text())
        self.assertNotIn("UTC UTC", soup.get_text(" "))

    def test_the_timeseries_stores_times_say_utc(self):
        Collection.objects.filter(pk=self.collection.pk).update(timeseries_route=Collection.TimeseriesRoute.FULL_ZARR)
        store = TimeseriesStore.of(Collection.objects.get(pk=self.collection.pk))
        TimeseriesStore.objects.filter(pk=store.pk).update(
            committed_runs={RUN.isoformat(): 1}, last_commit_at=LATE, status=TimeseriesStore.Status.READY
        )
        text = self.text(self.items_url)
        self.assertIn("2026-03-01 00:00 UTC", text[text.index("Committed until") :][:60])
        self.assertIn("2026-03-01 22:30 UTC", text)


class ActivityTimeTests(NairobiTestCase):
    def when(self, soup):
        return [cell.get_text(strip=True) for cell in soup.select(".gr-object-activity td.gr-object-activity__when")]

    def fetch_run(self, **fields):
        feed = _pull()
        run = FetchRun.objects.create(data_feed=feed, **{"status": "completed", **fields})
        FetchRun.objects.filter(pk=run.pk).update(started_at=LATE)
        return feed, run

    def test_a_feeds_runs_are_listed_on_the_utc_day_the_calendar_opened(self):
        feed, _run = self.fetch_run()
        soup = self.soup(reverse("data_feed_detail", kwargs={"pk": feed.pk}), day="2026-03-01")
        self.assertIn("Day: Sun 1 Mar 2026", " ".join(soup.select_one(".gr-filter--day").get_text().split()))
        self.assertEqual(self.when(soup), ["2026-03-01 22:30 UTC"])

    def test_a_failed_runs_retry_is_due_in_utc(self):
        feed, _run = self.fetch_run(status="failed", retry_due_at=LATE + timedelta(minutes=5))
        self.assertIn("due at 22:35 UTC", self.text(reverse("data_feed_detail", kwargs={"pk": feed.pk})))

    def test_a_runs_own_pages_say_the_same_times(self):
        feed, run = self.fetch_run(status="running")
        file = FetchedFile.objects.create(fetch_run=run, file_path="a/b.tif", status=FetchedFile.Status.STORED)
        FetchedFile.objects.filter(pk=file.pk).update(started_at=LATE, completed_at=LATE + timedelta(minutes=1))
        keys = {"feed_pk": feed.pk, "run_pk": run.pk}
        page = self.text(reverse("data_feed_fetch_run_detail", kwargs=keys))
        self.assertEqual(page.count("2026-03-01 22:30:00 UTC"), 2)
        self.assertIn("2026-03-01 22:31:00 UTC", page)
        self.assertIn("2026-03-01 22:30:00 UTC", self.text(reverse("data_feed_fetch_run_recover", kwargs=keys)))

    def test_a_push_feeds_deliveries_say_utc(self):
        feed = _push()
        delivery = Delivery.objects.create(push_feed=feed, original_filename="a.nc", status=Delivery.Status.REJECTED)
        Delivery.objects.filter(pk=delivery.pk).update(received_at=LATE)
        soup = self.soup(reverse("push_feed_page", args=[feed.pk]))
        self.assertEqual(self.when(soup), ["2026-03-01 22:30 UTC"])

    def test_a_products_runs_say_utc(self):
        product = DerivedProduct.objects.create(
            organisation=make_organisation(), name="Rain anomaly", slug="anomaly", graph={}
        )
        DerivationRun.objects.create(
            engine_type=product.engine_type,
            digest="1",
            unit_key={},
            unit_hash="k" * 64,
            status=DerivationRun.Status.FAILED,
            completed_at=LATE,
        )
        self.assertEqual(self.when(self.soup(reverse("products_runs", args=[product.pk]))), ["2026-03-01 22:30 UTC"])

    def test_a_product_says_when_it_was_published_in_utc(self):
        product = DerivedProduct.objects.create(
            organisation=make_organisation(), name="Rain anomaly", slug="anomaly", graph={}, published_at=LATE
        )
        self.assertIn("2026-03-01 22:30 UTC", self.text(reverse("products_page", args=[product.pk])))

    def test_an_events_row_and_its_timeline_say_utc(self):
        collection = make_org_tree(make_organisation())["collection"]
        run = RunIngestion.objects.create(collection=collection, reference_time=RUN)
        with event_context(organisation_id=collection.catalog.organisation_id):
            record(
                RunIngestionClosed,
                run=run,
                collection_slug=collection.slug,
                catalog_slug=collection.catalog.slug,
                reference_time=RUN,
                revision=1,
                closer=RunIngestion.Closer.MANUAL,
                occurred_at=LATE,
            )
        soup = self.soup(reverse("run_ingestion_detail", args=[run.pk]))
        self.assertEqual(soup.select_one(".gr-history__when").get_text(strip=True), "2026-03-01 22:30:00 UTC")
        facts = soup.select_one(".gr-history__facts").get_text(" ", strip=True)
        self.assertIn("Reference time 2026-03-01 00:00:00 UTC", facts)

        timeline = self.soup(soup.select_one('.gr-history__timeline[href*="timeline"]')["href"])
        times = [str(time) for time in timeline.select("time") if re.search(r"\d\d:\d\d:\d\d", str(time))]
        self.assertTrue(times)
        for time in times:
            self.assertIn("22:30:00 UTC", time)
