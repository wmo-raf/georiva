"""The Download access lists that grow without bound are paged (ADR 0057 §9).

The Download log, the Data users tab and the All grants tab show one page at a
time, keep their filters from page to page, and the Data users tab counts each
person's live grants without a query per person. The page size is shrunk here so
a page boundary takes a few rows rather than fifty.
"""

from unittest import mock

from django.db import connection
from django.test.utils import CaptureQueriesContext
from django.urls import reverse

from georiva.downloads import admin_views
from georiva.downloads.models import AccessGroup, DownloadGrant
from georiva.organisations.tests.factories import make_user

from .test_data_access_page import DataAccessTestCase
from .test_download_log import log_download

SMALL_PAGE = 2


@mock.patch.object(admin_views, "PAGE_SIZE", SMALL_PAGE)
class PagingTests(DataAccessTestCase):
    def setUp(self):
        super().setUp()
        self.login(self.member)

    def people(self, *names):
        people = [make_user(name) for name in names]
        for person in people:
            DownloadGrant.objects.create(user=person, collection=self.licensed)
        return people

    def test_the_download_log_pages_and_keeps_its_filter(self):
        asset = self.rainfall.assets.get()
        partner = make_user("partner")
        for _ in range(SMALL_PAGE + 1):
            log_download(asset, partner)
        log_download(asset, self.member)

        first = self.client.get(reverse("data_access_log"), {"user": partner.pk})
        second = self.client.get(reverse("data_access_log"), {"user": partner.pk, "page": 2})

        self.assertEqual(len(first.context["rows"]), SMALL_PAGE)
        self.assertContains(first, f"user={partner.pk}&amp;page=2")
        self.assertEqual(len(second.context["rows"]), 1)

    def test_the_data_users_tab_pages(self):
        self.people("ann", "ben", "cat")

        first = self.client.get(reverse("data_access_users"))
        second = self.client.get(reverse("data_access_users"), {"page": 2})

        self.assertEqual([e["user"].username for e in first.context["people"]], ["ann", "ben"])
        self.assertContains(first, "page=2")
        self.assertEqual([e["user"].username for e in second.context["people"]], ["cat"])

    def test_the_data_users_tab_searches_by_email_or_name_and_keeps_the_search_across_pages(self):
        self.people("ann-one", "ann-two", "ann-three", "ben")

        found = self.client.get(reverse("data_access_users"), {"q": "ann"})

        self.assertEqual(found.context["page_obj"].paginator.count, 3)
        self.assertContains(found, "q=ann&amp;page=2")

    def test_each_persons_count_includes_grants_through_their_groups(self):
        (ann,) = self.people("ann")
        group = AccessGroup.objects.create(organisation=self.kenya, name="Researchers")
        group.members.add(ann)
        DownloadGrant.objects.create(group=group, variable=self.temperature)

        response = self.client.get(reverse("data_access_users"))

        self.assertEqual(response.context["people"][0]["grants"], 2)

    def test_the_data_users_tab_costs_the_same_queries_for_more_people(self):
        self.people("ann", "ben")
        with CaptureQueriesContext(connection) as few:
            self.client.get(reverse("data_access_users"))
        self.people("cat", "dan", "eve")

        with mock.patch.object(admin_views, "PAGE_SIZE", 50), CaptureQueriesContext(connection) as many:
            self.client.get(reverse("data_access_users"))

        self.assertEqual(len(many), len(few))

    def test_the_all_grants_tab_pages(self):
        self.people("ann", "ben", "cat")

        first = self.client.get(reverse("data_access_grants"))
        second = self.client.get(reverse("data_access_grants"), {"page": 2})

        self.assertEqual(len(first.context["grants"]), SMALL_PAGE)
        self.assertContains(first, "page=2")
        self.assertEqual(len(second.context["grants"]), 1)
