"""The Download access page's Download log tab, over HTTP (ADR 0057 §5, §9).

What an organisation's members observe of who took which files: only their own
organisation's rows, narrowed by collection, user and date range, still readable
once the asset they name is gone.
"""

from datetime import timedelta

from django.urls import reverse
from django.utils import timezone

from georiva.accounts.models import ApiKey
from georiva.downloads.models import DownloadLog
from georiva.organisations.tests.factories import make_user

from .test_data_access_page import DataAccessTestCase
from .test_gate import build_asset


def log_download(asset, user=None, *, days_ago=0, api_key=None):
    """One logged download of ``asset``, as the gate writes it, ``days_ago`` days back."""
    variable = asset.variable
    collection = variable.collection
    row = DownloadLog.objects.create(
        organisation=collection.catalog.organisation,
        user=user,
        api_key=api_key,
        asset=asset,
        catalog_slug=collection.catalog.slug,
        collection_slug=collection.slug,
        variable_slug=variable.slug,
        key=asset.href,
    )
    if days_ago:
        DownloadLog.objects.filter(pk=row.pk).update(downloaded_at=timezone.now() - timedelta(days=days_ago))
    return row


class DownloadLogTestCase(DataAccessTestCase):
    """Kenya's partner took files from both collections; Uganda logged one of its own."""

    @classmethod
    def setUpTestData(cls):
        super().setUpTestData()
        cls.partner = make_user("partner")
        cls.rainfall_asset = cls.rainfall.assets.get()
        cls.temperature_asset = cls.temperature.assets.get()
        cls.uganda_asset = build_asset(cls.uganda_collection, "uganda-rainfall")
        cls.key, _ = ApiKey.objects.mint(user=cls.partner, name="Partner pipeline")

        cls.recent = log_download(cls.rainfall_asset, cls.partner, days_ago=2, api_key=cls.key)
        cls.older = log_download(cls.rainfall_asset, cls.member, days_ago=40)
        cls.other_collection = log_download(cls.temperature_asset, cls.partner, days_ago=5)
        cls.uganda_row = log_download(cls.uganda_asset, cls.uganda_admin)

    def log(self, **params):
        return self.client.get(reverse("data_access_log"), params)


def row_ids(response):
    return [row.pk for row in response.context["rows"]]


class DownloadLogTabTests(DownloadLogTestCase):
    def test_a_member_reads_this_organisations_downloads_newest_first(self):
        self.login(self.member)

        response = self.log()

        self.assertEqual(response.status_code, 200)
        self.assertEqual(row_ids(response), [self.recent.pk, self.other_collection.pk, self.older.pk])

    def test_each_row_says_who_with_which_key_what_and_when(self):
        self.login(self.member)

        response = self.log()

        self.assertContains(response, "partner")
        self.assertContains(response, "Partner pipeline")
        self.assertContains(response, "licensed")
        self.assertContains(response, "rainfall")
        self.assertContains(response, self.rainfall_asset.href)

    def test_a_row_says_how_many_requests_it_stands_for_and_when_the_last_came(self):
        last = timezone.now()
        DownloadLog.objects.filter(pk=self.recent.pk).update(request_count=14, last_requested_at=last)
        self.login(self.member)

        response = self.log()

        self.assertContains(response, f"14, last at {timezone.localtime(last):%H:%M}")
        self.assertContains(response, "last at", count=1)

    def test_another_organisations_admin_cannot_open_it(self):
        self.login(self.uganda_admin)

        response = self.log()

        self.assertEqual(response.status_code, 403)

    def test_another_organisation_sees_only_its_own_rows(self):
        self.client.defaults["HTTP_HOST"] = "uganda.georiva.test"
        self.login(self.uganda_admin)

        response = self.log()

        self.assertEqual(row_ids(response), [self.uganda_row.pk])
        self.assertNotContains(response, self.rainfall_asset.href)

    def test_it_is_a_tab_of_the_data_access_page(self):
        self.login(self.member)

        response = self.log()

        active = [tab for tab in response.context["tabs"] if tab["active"]]
        self.assertEqual([str(tab["label"]) for tab in active], ["Download log"])


class DownloadLogFilterTests(DownloadLogTestCase):
    def setUp(self):
        super().setUp()
        self.login(self.member)

    def test_by_collection(self):
        response = self.log(collection="models/open-data")

        self.assertEqual(row_ids(response), [self.other_collection.pk])

    def test_the_collection_choices_are_those_in_this_organisations_log(self):
        response = self.log()

        values = [value for value, _label in response.context["collection_choices"]]
        self.assertEqual(sorted(values), ["models/licensed", "models/open-data"])

    def test_by_user(self):
        response = self.log(user=self.member.pk)

        self.assertEqual(row_ids(response), [self.older.pk])

    def test_by_date_range(self):
        today = timezone.localdate()

        response = self.log(**{"from": (today - timedelta(days=10)).isoformat(), "to": today.isoformat()})

        self.assertEqual(row_ids(response), [self.recent.pk, self.other_collection.pk])

    def test_filters_combine(self):
        today = timezone.localdate()

        response = self.log(collection="models/licensed", **{"from": (today - timedelta(days=10)).isoformat()})

        self.assertEqual(row_ids(response), [self.recent.pk])

    def test_a_user_from_another_organisations_log_matches_nothing_here(self):
        response = self.log(user=self.uganda_admin.pk)

        self.assertEqual(row_ids(response), [])

    def test_a_malformed_filter_is_ignored(self):
        response = self.log(user="nobody", **{"from": "yesterday"})

        self.assertEqual(response.status_code, 200)
        self.assertEqual(len(row_ids(response)), 3)


class DeletedCallerTests(DownloadLogTestCase):
    """A download by an account or key since deleted is not passed off as an anonymous one (#1083)."""

    def setUp(self):
        super().setUp()
        DownloadLog.objects.all().delete()
        self.login(self.member)

    def record(self, **who):
        return DownloadLog.objects.record(self.rainfall_asset, organisation=self.kenya, **who)

    def test_a_deleted_accounts_download_with_a_key(self):
        self.record(user=self.partner, api_key=self.key)
        self.partner.delete()

        response = self.log()

        self.assertContains(response, "Deleted account")
        self.assertContains(response, "Deleted key")
        self.assertNotContains(response, "Anonymous")
        self.assertNotContains(response, "Browser")

    def test_a_deleted_accounts_download_in_a_browser(self):
        self.record(user=self.partner)
        self.partner.delete()

        response = self.log()

        self.assertContains(response, "Deleted account")
        self.assertContains(response, "Browser")
        self.assertNotContains(response, "Anonymous")

    def test_a_deleted_key_of_an_account_still_here(self):
        self.record(user=self.partner, api_key=self.key)
        self.key.delete()

        response = self.log()

        self.assertContains(response, "<td>partner</td>", html=True)
        self.assertContains(response, "Deleted key")

    def test_an_anonymous_download_is_still_called_one(self):
        self.record()

        response = self.log()

        self.assertContains(response, "Anonymous")
        self.assertContains(response, "Browser")
        self.assertNotContains(response, "Deleted")

    def test_a_row_from_before_callers_were_kept_says_it_could_be_either(self):
        log_download(self.rainfall_asset, self.partner, api_key=self.key)
        self.partner.delete()

        response = self.log()

        self.assertContains(response, "Anonymous or deleted account")
        self.assertContains(response, "Browser or deleted key")


class DeletedAssetTests(DownloadLogTestCase):
    def test_a_row_stays_readable_after_its_asset_is_deleted(self):
        self.login(self.member)
        href = self.rainfall_asset.href
        self.rainfall_asset.delete()

        response = self.log(collection="models/licensed")

        self.assertEqual(row_ids(response), [self.recent.pk, self.older.pk])
        self.assertContains(response, href)
        self.assertContains(response, "rainfall")


class DetailPaneRecentDownloadsTests(DownloadLogTestCase):
    """The detail pane counts the last 30 days' downloads beneath the selected node."""

    def setUp(self):
        super().setUp()
        self.login(self.member)

    def recent_count(self, url_name, pk):
        response = self.client.get(reverse(url_name, args=[pk]))
        self.assertEqual(response.status_code, 200)
        return response.context["recent_downloads"]

    def test_a_collection_counts_its_own_downloads_from_the_last_30_days(self):
        count = self.recent_count("data_access_collection", self.licensed.pk)

        self.assertEqual(count, 1)
        since = (timezone.localdate() - timedelta(days=30)).isoformat()
        self.assertEqual(count, len(row_ids(self.log(collection="models/licensed", **{"from": since}))))

    def test_a_row_is_one_download_however_many_requests_it_stands_for(self):
        DownloadLog.objects.filter(pk=self.recent.pk).update(request_count=14)

        self.assertEqual(self.recent_count("data_access_collection", self.licensed.pk), 1)

    def test_a_catalog_counts_every_collection_beneath_it(self):
        self.assertEqual(self.recent_count("data_access_catalog", self.models.pk), 2)

    def test_a_variable_counts_only_its_own_files(self):
        self.assertEqual(self.recent_count("data_access_variable", self.temperature.pk), 1)
        self.assertEqual(self.recent_count("data_access_variable", self.rainfall.pk), 1)

    def test_the_pane_shows_the_count(self):
        response = self.client.get(reverse("data_access_collection", args=[self.licensed.pk]))

        self.assertContains(response, 'data-recent-downloads="1"')
