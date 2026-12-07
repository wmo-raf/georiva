"""A data user's API keys on the Download access page, over HTTP (ADR 0057 §4).

An org admin who looks after a data user sees their keys and may revoke any of
them; a revoked key stops working everywhere, for every organisation's data, and
the person sees on their own account that an administrator revoked it. Members
see the keys read-only. Keys of anyone who belongs to an organisation are their
own organisation's business and are not shown here.
"""

from django.urls import reverse

from georiva.accounts.models import ApiKey
from georiva.downloads.access import download_gate_path
from georiva.downloads.models import DownloadGrant
from georiva.organisations.tests.factories import add_member, make_user

from .test_granting import GrantingTestCase


class DataUserKeysTestCase(GrantingTestCase):
    def setUp(self):
        super().setUp()
        DownloadGrant.objects.create(user=self.partner, collection=self.licensed)
        self.key, self.secret = ApiKey.objects.mint(user=self.partner, name="QGIS on my laptop")

    def page(self, person=None):
        return self.client.get(reverse("data_access_user", args=[(person or self.partner).pk]))

    def revoke_url(self, key=None, person=None):
        key = key or self.key
        return reverse("data_access_user_key_revoke", args=[(person or key.user).pk, key.pk])

    def gate_with_key(self):
        self.client.logout()
        response = self.client.get(download_gate_path(self.rainfall_asset), HTTP_AUTHORIZATION=f"Bearer {self.secret}")
        return response.status_code


class AnAdminSeesAndRevokesKeysTests(DataUserKeysTestCase):
    def setUp(self):
        super().setUp()
        self.login(self.admin)

    def test_the_page_lists_the_persons_keys(self):
        page = self.page()

        self.assertContains(page, "QGIS on my laptop")
        self.assertContains(page, self.key.prefix)
        self.assertContains(page, self.revoke_url())

    def test_revoking_asks_first_and_says_it_stops_everywhere(self):
        response = self.client.get(self.revoke_url())

        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "stops working everywhere")
        self.assertIsNone(ApiKey.objects.get(pk=self.key.pk).revoked_at)

    def test_a_revoked_key_no_longer_downloads(self):
        self.assertEqual(self.gate_with_key(), 200)
        self.login(self.admin)

        response = self.client.post(self.revoke_url())

        self.assertRedirects(response, reverse("data_access_user", args=[self.partner.pk]))
        self.assertEqual(self.gate_with_key(), 401)

    def test_the_key_records_who_revoked_it(self):
        self.client.post(self.revoke_url())

        self.assertEqual(ApiKey.objects.get(pk=self.key.pk).revoked_by, self.admin)

    def test_the_person_sees_that_an_administrator_revoked_it(self):
        self.client.post(self.revoke_url())
        self.client.logout()
        self.login(self.partner)

        self.assertContains(self.client.get("/account/"), "Revoked by an administrator")

    def test_another_persons_key_is_not_found_under_this_person(self):
        other = make_user("other-partner")
        DownloadGrant.objects.create(user=other, collection=self.licensed)
        other_key, _ = ApiKey.objects.mint(user=other, name="theirs")

        response = self.client.post(self.revoke_url(other_key, person=self.partner))

        self.assertEqual(response.status_code, 404)
        self.assertIsNone(ApiKey.objects.get(pk=other_key.pk).revoked_at)


class WhoMayRevokeKeysTests(DataUserKeysTestCase):
    def test_a_member_sees_the_keys_without_revoke(self):
        self.login(self.member)

        page = self.page()

        self.assertContains(page, "QGIS on my laptop")
        self.assertNotContains(page, self.revoke_url())

    def test_a_member_may_not_revoke(self):
        self.login(self.member)

        self.assertEqual(self.client.post(self.revoke_url()).status_code, 403)
        self.assertIsNone(ApiKey.objects.get(pk=self.key.pk).revoked_at)

    def test_another_organisations_admin_cannot_reach_the_key(self):
        self.login(self.uganda_admin)

        response = self.client.post(self.revoke_url(), HTTP_HOST="uganda.georiva.test")

        self.assertEqual(response.status_code, 404)
        self.assertIsNone(ApiKey.objects.get(pk=self.key.pk).revoked_at)

    def test_a_member_of_another_organisation_keeps_their_keys_to_themselves(self):
        add_member(self.partner, self.uganda)
        self.login(self.admin)

        page = self.page()

        self.assertNotContains(page, "QGIS on my laptop")
        self.assertEqual(self.client.post(self.revoke_url()).status_code, 403)
        self.assertIsNone(ApiKey.objects.get(pk=self.key.pk).revoked_at)


class RevokingYourOwnKeyTests(DataUserKeysTestCase):
    def test_a_key_you_revoke_yourself_is_not_said_to_be_an_administrators(self):
        self.login(self.partner)

        self.client.post(reverse("account:key_revoke", args=[self.key.pk]))

        self.assertEqual(ApiKey.objects.get(pk=self.key.pk).revoked_by, self.partner)
        self.assertNotContains(self.client.get("/account/"), "Revoked by an administrator")
