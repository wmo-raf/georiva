"""The push feed's page, in the shell every feed's page shares (ADR 0060): Deliveries, Upload,
Senders, Collections and Settings."""

from django.contrib.auth import get_user_model
from django.test import TestCase
from lxml import html

from georiva.core.models import Catalog
from georiva.core.storage import BucketType
from georiva.ingestion.models import Delivery, FileIngestion, PushFeed
from georiva.organisations.testing import dial_org, make_organisation

User = get_user_model()


def _feed():
    catalog = Catalog.objects.create(organisation=make_organisation(), name="cat", slug="cat", file_format="grib2")
    return PushFeed.objects.create(catalog=catalog, name="Surface", valid_time_format="CONTENT")


def _deliver(feed, name, *, status=Delivery.Status.ACCEPTED, ingestion=None):
    delivery = Delivery.receive(push_feed=feed, filename=name, file_path=f"test-org/cat/{name}")
    if status == Delivery.Status.ACCEPTED:
        delivery.mark_accepted(file_path=delivery.file_path, check_session=False)
    elif status == Delivery.Status.REJECTED:
        delivery.mark_rejected("not written by a sender of this feed")
    if ingestion is not None:
        FileIngestion.objects.update_or_create(
            bucket=BucketType.INCOMING, file_path=delivery.file_path, defaults={"status": ingestion}
        )
    return delivery


class TabBase(TestCase):
    def setUp(self):
        self.user = User.objects.create_superuser("tabs", "t@x.com", "pw")
        dial_org(self.client)
        self.client.force_login(self.user)
        self.feed = _feed()
        self.base = f"/admin/push-feeds/{self.feed.pk}/"


class TabStripTests(TabBase):
    def _tabs(self, url):
        page = html.fromstring(self.client.get(url).content)
        return {
            a.text_content().strip(): (a.get("aria-current") == "page", a.get("href"))
            for a in page.xpath('//nav[contains(@class, "gr-settings-tabs")]//a')
        }

    def test_every_tab_shows_the_strip_with_itself_active(self):
        settings = f"/admin/feeds/push/{self.feed.pk}/settings/"
        for path, active, href in (
            ("", "Deliveries", self.base),
            ("upload/", "Upload", self.base + "upload/"),
            ("senders/", "Senders", self.base + "senders/"),
            ("collections/", "Collections", self.base + "collections/"),
            # Changing its Collections, and its own settings, are steps of its Settings (ADR 0061 §2).
            ("settings/collections/", "Settings", settings),
            ("edit/", "Settings", settings),
        ):
            tabs = self._tabs(self.base + path)
            self.assertEqual(
                set(tabs), {"Deliveries", "Upload", "Senders", "Collections", "Derived products", "Settings"}, path
            )
            self.assertEqual([name for name, (on, _) in tabs.items() if on], [active], path)
            self.assertEqual(tabs[active][1], href)

    def test_every_tab_shows_the_feed_header(self):
        for path in ("", "upload/", "senders/", "collections/", "edit/"):
            response = self.client.get(self.base + path)
            self.assertContains(response, 'class="gr-object-page__facts"', msg_prefix=path)
            self.assertContains(response, "Observation", msg_prefix=path)

    def test_each_part_lives_on_its_own_tab(self):
        deliveries = self.client.get(self.base)
        upload = self.client.get(self.base + "upload/")
        senders = self.client.get(self.base + "senders/")
        self.assertNotContains(deliveries, 'id="upload-form"')
        self.assertNotContains(deliveries, "georiva_push.py")
        self.assertContains(upload, 'id="upload-form"')
        self.assertNotContains(upload, "georiva_push.py")
        self.assertNotContains(upload, "Nothing has been delivered")
        self.assertContains(senders, "georiva_push.py")
        self.assertNotContains(senders, 'id="upload-form"')


class SettingsTabTests(TabBase):
    def test_saving_stays_on_settings(self):
        response = self.client.post(
            self.base + "edit/",
            {"name": "Renamed", "valid_time_format": "CONTENT", "files_per_run": 1, "variables_json": "[]"},
        )
        self.assertRedirects(response, self.base + "edit/", fetch_redirect_response=False)

    def test_cancel_discards_what_was_typed(self):
        page = html.fromstring(self.client.get(self.base + "edit/").content)
        (cancel,) = page.xpath('//a[normalize-space()="Cancel"]')
        self.assertEqual(cancel.get("href"), self.base + "edit/")


class DeliveriesTabTests(TabBase):
    def _outcomes(self, url=None):
        page = html.fromstring(self.client.get(url or self.base).content)
        return {
            row.xpath('string(td[3]/span[@class="gr-object-activity__what"])').strip(): row.xpath(
                "string(td[@data-outcome]/@data-outcome)"
            )
            for row in page.xpath('//table[contains(@class, "gr-object-activity")]/tbody/tr')
        }

    def test_each_delivery_has_one_outcome(self):
        _deliver(self.feed, "r.grib", status=Delivery.Status.REJECTED)
        _deliver(self.feed, "f.grib", ingestion=FileIngestion.Status.FAILED)
        _deliver(self.feed, "i.grib", ingestion=FileIngestion.Status.COMPLETED)
        _deliver(self.feed, "p.grib", ingestion=FileIngestion.Status.PROCESSING)
        _deliver(self.feed, "a.grib")
        _deliver(self.feed, "n.grib", status=Delivery.Status.RECEIVED)
        self.assertEqual(
            self._outcomes(),
            {
                "r.grib": "rejected",
                "f.grib": "ingestion_failed",
                "i.grib": "ingested",
                "p.grib": "pending",
                "a.grib": "pending",
                "n.grib": "pending",
            },
        )

    def test_only_an_accepted_delivery_links_its_keys_ingestion(self):
        # A browser upload never confirmed stays received; the key's ingestion is a later write's.
        _deliver(self.feed, "same.grib", status=Delivery.Status.RECEIVED)
        accepted = _deliver(self.feed, "same.grib", ingestion=FileIngestion.Status.FAILED)
        ingestion = FileIngestion.objects.get(file_path=accepted.file_path)
        page = html.fromstring(self.client.get(self.base).content)
        links = [
            bool(row.xpath(f'.//a[contains(@href, "/{ingestion.pk}/")]'))
            for row in page.xpath('//table[contains(@class, "gr-object-activity")]/tbody/tr')
        ]
        self.assertEqual(links, [True, False])

    def test_a_chip_filters_and_every_chip_still_counts_the_whole_feed(self):
        _deliver(self.feed, "r.grib", status=Delivery.Status.REJECTED)
        _deliver(self.feed, "f.grib", ingestion=FileIngestion.Status.FAILED)
        _deliver(self.feed, "g.grib", ingestion=FileIngestion.Status.FAILED)

        response = self.client.get(self.base + "?outcome=ingestion_failed")

        self.assertEqual(set(self._outcomes(self.base + "?outcome=ingestion_failed")), {"f.grib", "g.grib"})
        page = html.fromstring(response.content)
        chips = {
            " ".join(a.text_content().split()): "gr-filter--on" in a.get("class")
            for a in page.xpath('//a[contains(@class, "gr-filter")]')
        }
        self.assertEqual(chips, {"All 3": False, "Rejected 1": False, "Ingestion failed 2": True})

    def test_an_empty_active_chip_still_shows(self):
        _deliver(self.feed, "f.grib", ingestion=FileIngestion.Status.FAILED)
        response = self.client.get(self.base + "?outcome=ingested")
        self.assertContains(response, "Ingested")
        self.assertContains(response, "Nothing with this outcome.")

    def test_an_unknown_outcome_is_ignored(self):
        _deliver(self.feed, "f.grib", ingestion=FileIngestion.Status.FAILED)
        self.assertEqual(set(self._outcomes(self.base + "?outcome=bogus")), {"f.grib"})

    def test_deliveries_are_paginated_newest_first(self):
        for n in range(30):
            _deliver(self.feed, f"{n:02}.grib")
        first = list(self._outcomes())
        second = list(self._outcomes(self.base + "?p=2"))
        self.assertEqual(len(first), 25)
        self.assertEqual(first[0], "29.grib")
        self.assertEqual(second, [f"{n:02}.grib" for n in range(4, -1, -1)])

    def test_another_feeds_deliveries_are_not_listed(self):
        catalog = Catalog.objects.create(
            organisation=self.feed.catalog.organisation, name="other", slug="other", file_format="grib2"
        )
        other = PushFeed.objects.create(catalog=catalog, name="Other", valid_time_format="CONTENT")
        _deliver(other, "x.grib")
        self.assertEqual(self._outcomes(), {})

    def test_retry_keeps_the_chip_and_the_page(self):
        from unittest.mock import patch

        delivery = _deliver(self.feed, "r.grib", status=Delivery.Status.REJECTED)
        page = html.fromstring(self.client.get(self.base + "?outcome=rejected&p=1").content)
        (form,) = page.xpath('//form[contains(@action, "/retry/")]')
        self.assertEqual(form.xpath('string(.//input[@name="next"]/@value)'), "?outcome=rejected&p=1")

        with patch("georiva.ingestion.quarantine.storage"):
            response = self.client.post(
                f"{self.base}deliveries/{delivery.pk}/retry/", {"next": "?outcome=rejected&p=1"}
            )
        self.assertRedirects(response, self.base + "?outcome=rejected&p=1", fetch_redirect_response=False)

    def test_retry_ignores_a_next_that_is_not_a_query(self):
        from unittest.mock import patch

        delivery = _deliver(self.feed, "r.grib", status=Delivery.Status.REJECTED)
        with patch("georiva.ingestion.quarantine.storage"):
            response = self.client.post(
                f"{self.base}deliveries/{delivery.pk}/retry/", {"next": "https://evil.example/"}
            )
        self.assertRedirects(response, self.base, fetch_redirect_response=False)
