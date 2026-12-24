"""``TIME_ZONE`` and ``LANGUAGE_CODE`` in ``.env`` are what the admin starts in, and change no data (#1085)."""

import os
from datetime import UTC, date, datetime
from unittest import mock

from django.contrib.auth import get_user_model
from django.test import TestCase, override_settings
from django.urls import reverse
from django.utils import timezone, translation
from wagtail.users.models import UserProfile

from georiva.accounts.models import ApiKey
from georiva.config.env import Env
from georiva.core.models import Item
from georiva.downloads.models import DownloadGrant
from georiva.organisations.testing import dial_org, make_org_tree, make_organisation
from georiva.processing.views.forms import RangeForm
from georiva.stac.ids import stac_item_path

RUN = datetime(2026, 3, 1, 0, 0, tzinfo=UTC)


@override_settings(GEORIVA_ADMIN_TIME_ZONE="Africa/Nairobi", GEORIVA_ADMIN_LANGUAGE="fr")
class AdminLocaleTests(TestCase):
    def setUp(self):
        self.tree = make_org_tree(make_organisation())
        self.user = get_user_model().objects.create_superuser("admin", "admin@example.org", "pw")
        self.client.force_login(self.user)
        dial_org(self.client)

    def account(self):
        response = self.client.get(reverse("wagtailadmin_account"))
        self.assertEqual(response.status_code, 200)
        return response

    def key_time(self):
        """The admin's listing of keys, with one last used at 22:30 UTC."""
        ApiKey.objects.mint(user=self.user, name="qgis")
        ApiKey.objects.update(last_used_at=datetime(2026, 3, 1, 22, 30, tzinfo=UTC))
        return self.client.get(reverse("api_keys"))

    def test_the_admin_is_in_the_operators_language_and_time_zone(self):
        self.assertContains(self.account(), 'lang="fr"')
        self.assertContains(self.key_time(), "01:30")

    def test_a_signed_in_user_gets_the_language_the_operator_wrote(self):
        """Wagtail shows English for any language its admin does not list, whether Django has it or not."""
        for written, expected in {
            "pt": "pt-pt",
            "pt_PT.UTF-8": "pt-pt",
            "pt_MZ": "pt-pt",
            "pt_BR": "pt-br",
            "id": "id-id",
            "zh_CN": "zh-hans",
            "de_DE@euro": "de",
            "fr_SN": "fr",
            "en-GB": "en",
            "sw": "en",
        }.items():
            with self.subTest(written), mock.patch.dict(os.environ, LANGUAGE_CODE=written):
                with override_settings(GEORIVA_ADMIN_LANGUAGE=Env().language("LANGUAGE_CODE", default="en")):
                    self.assertContains(self.account(), f'<html lang="{expected}"')

    def test_so_is_the_sign_in_page(self):
        self.client.logout()
        self.assertContains(self.client.get(reverse("wagtailadmin_login")), 'lang="fr"')

    def test_a_users_own_choice_wins(self):
        UserProfile.objects.update_or_create(
            user=self.user, defaults={"preferred_language": "en", "current_time_zone": "UTC"}
        )
        self.assertContains(self.account(), 'lang="en"')
        self.assertContains(self.key_time(), "22:30")

    def test_the_account_page_names_them_as_the_servers(self):
        UserProfile.objects.update_or_create(user=self.user, defaults={"preferred_language": "en"})
        self.assertContains(self.account(), "Use server language: français")
        self.assertContains(self.account(), 'data-w-locale-server-time-zone-param="Africa/Nairobi"')

    def test_nothing_outlives_the_request(self):
        before = translation.get_language(), timezone.get_current_timezone_name()
        self.account()
        self.assertEqual((translation.get_language(), timezone.get_current_timezone_name()), before)

    def test_data_times_stay_in_utc(self):
        """A run is known by its UTC hour."""
        collection = self.tree["collection"]
        item = Item.objects.create(collection=collection, time=RUN, reference_time=RUN)
        with override_settings(GEORIVA_ADMIN_LANGUAGE="en"):
            page = self.client.get(reverse("collection_items_list", args=[collection.pk]))
        self.assertContains(page, "2026-03-01 00:00")
        self.assertNotContains(page, "2026-03-01 03:00")

        answer = self.client.get(stac_item_path(item, self.tree["variable"])).json()
        self.assertEqual(answer["properties"]["datetime"], "2026-03-01T00:00:00+00:00")

    def test_a_grants_window_of_data_stays_in_utc(self):
        """Its last day ends at 23:59 UTC, which is the next day in Nairobi."""
        partner = get_user_model().objects.create_user("partner", "partner@example.org", "pw")
        DownloadGrant.objects.create(
            user=partner,
            collection=self.tree["collection"],
            valid_from=RUN,
            valid_until=datetime(2026, 3, 31, 23, 59, 59, tzinfo=UTC),
        )
        self.assertContains(self.client.get(reverse("data_access_user", args=[partner.pk])), "2026-03-01 – 2026-03-31")

    def test_a_date_input_has_the_date_a_browser_reads(self):
        """It takes 2026-01-02 only, and shows nothing for 02/01/2026."""
        with translation.override("fr"):
            self.assertIn('value="2026-01-02"', str(RangeForm(initial={"start": date(2026, 1, 2)})["start"]))

    def test_the_item_previews_script_has_numbers_it_can_read(self):
        """French writes a half as 0,5, which JavaScript reads as two values."""
        item = self.tree["item"]
        item.bounds = [33.5, -4.5, 41.5, 5.5]
        item.save()
        page = self.client.get(reverse("item_preview", args=[item.pk])).content.decode()
        self.assertNotIn("33,5", page)
