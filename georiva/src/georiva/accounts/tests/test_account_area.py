"""The ``/account/`` area, over HTTP (ADR 0057 §4, §7).

Where a Data user (an account with no membership anywhere) signs in, sees the
Download grants they hold across every organisation, and keeps their own API
keys. Members may use it too. Each test is a request and what the person sees or
gets back; grants are made as rows, the way the admin makes them.
"""

from datetime import UTC, datetime, timedelta
from urllib.parse import parse_qs, urlparse

from django.test import Client
from django.utils import timezone

from georiva.accounts.models import ApiKey
from georiva.downloads.access import download_gate_path
from georiva.downloads.models import DownloadGrant
from georiva.downloads.tests.test_gate import RESTRICTED, GateTestCase, build_catalog, build_collection
from georiva.organisations.tests.factories import PASSWORD, make_user

ACCOUNT = "/account/"
SIGN_IN = "/account/login/"


def grant(user, node, **extra):
    field = type(node).__name__.lower()
    return DownloadGrant.objects.create(user=user, **{field: node}, **extra)


class AccountTestCase(GateTestCase):
    """Kenya's Restricted collection from the gate's tests, plus a Restricted
    collection of Uganda's, and a Data user who belongs to neither."""

    @classmethod
    def setUpTestData(cls):
        super().setUpTestData()
        cls.partner = make_user("university-partner")
        cls.uganda_catalog = build_catalog(cls.uganda, "seasonal", access=RESTRICTED)
        cls.uganda_restricted = build_collection(cls.uganda_catalog, "outlooks", access=RESTRICTED)

    def sign_in(self, user, next_url=None):
        url = SIGN_IN if next_url is None else f"{SIGN_IN}?next={next_url}"
        return self.client.post(url, {"username": user.username, "password": PASSWORD})


class SignInTests(AccountTestCase):
    def test_a_data_user_signs_in_and_lands_on_their_account(self):
        response = self.sign_in(self.partner)
        self.assertRedirects(response, ACCOUNT, fetch_redirect_response=False)
        page = self.client.get(ACCOUNT)
        self.assertEqual(page.status_code, 200)
        self.assertContains(page, "university-partner")

    def test_a_wrong_password_is_refused(self):
        response = self.client.post(SIGN_IN, {"username": self.partner.username, "password": "nope"})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(self.client.get(ACCOUNT).status_code, 302)

    def test_an_anonymous_visitor_is_sent_to_sign_in(self):
        response = self.client.get(ACCOUNT)
        target = urlparse(response["Location"])
        self.assertEqual(target.path, SIGN_IN)
        self.assertEqual(parse_qs(target.query)["next"], [ACCOUNT])

    def test_the_area_answers_on_every_organisations_host(self):
        self.client.defaults["HTTP_HOST"] = "uganda.georiva.test"
        self.sign_in(self.partner)
        self.assertEqual(self.client.get(ACCOUNT).status_code, 200)

    def test_a_member_can_use_it_too(self):
        self.sign_in(self.member)
        self.assertContains(self.client.get(ACCOUNT), "kenya-member")

    def test_signing_out_ends_the_session(self):
        self.sign_in(self.partner)
        self.client.post("/account/logout/")
        self.assertEqual(self.client.get(ACCOUNT).status_code, 302)

    def test_a_data_user_is_still_refused_the_admin(self):
        self.sign_in(self.partner)
        self.assertEqual(self.client.get("/admin/").status_code, 403)


class GrantsListTests(AccountTestCase):
    def test_a_data_user_sees_their_grants_from_two_organisations(self):
        grant(self.partner, self.restricted)
        grant(self.partner, self.uganda_catalog)
        self.sign_in(self.partner)

        page = self.client.get(ACCOUNT)
        self.assertContains(page, "Kenya Met")
        self.assertContains(page, "licensed")
        self.assertContains(page, "Uganda Met")
        self.assertContains(page, "Uganda Met seasonal")

    def test_a_grant_shows_its_end_date_and_window(self):
        grant(
            self.partner,
            self.restricted_asset.variable,
            ends_at=datetime(2027, 7, 1, tzinfo=UTC),
            valid_from=datetime(2025, 1, 1, tzinfo=UTC),
            valid_until=datetime(2025, 12, 31, tzinfo=UTC),
        )
        self.sign_in(self.partner)

        page = self.client.get(ACCOUNT)
        self.assertContains(page, "rainfall")
        self.assertContains(page, "2027-06-30")
        self.assertNotContains(page, "2027-07-01")
        self.assertContains(page, "2025-01-01")
        self.assertContains(page, "2025-12-31")

    def test_a_grant_ending_within_a_utc_day_says_when_and_in_which_zone(self):
        # "Ends after 30 June", granted by an admin in Nairobi.
        grant(self.partner, self.restricted, ends_at=datetime(2099, 6, 30, 21, tzinfo=UTC))
        self.sign_in(self.partner)

        self.assertContains(self.client.get(ACCOUNT), "2099-06-30 21:00 UTC")

    def test_a_grant_held_through_an_access_group_is_listed_with_the_group(self):
        from georiva.downloads.models import AccessGroup

        researchers = AccessGroup.objects.create(organisation=self.kenya, name="University researchers")
        researchers.members.add(self.partner)
        DownloadGrant.objects.create(group=researchers, collection=self.restricted)
        self.sign_in(self.partner)

        page = self.client.get(ACCOUNT)
        self.assertContains(page, "licensed")
        self.assertContains(page, "University researchers")

    def test_an_ended_grant_is_listed_as_ended(self):
        grant(self.partner, self.restricted, ends_at=timezone.now() - timedelta(days=1))
        self.sign_in(self.partner)
        self.assertContains(self.client.get(ACCOUNT), "Ended")

    def test_a_user_without_grants_sees_an_empty_list_and_nobody_elses(self):
        grant(make_user("someone-else"), self.uganda_restricted)
        grant(make_user("another"), self.restricted)
        self.sign_in(self.partner)

        page = self.client.get(ACCOUNT)
        self.assertContains(page, "You have not been given access to any restricted data yet.")
        self.assertNotContains(page, "Uganda Met")
        self.assertNotContains(page, "outlooks")
        self.assertNotContains(page, "licensed")

    def test_a_member_is_told_they_download_their_organisations_data(self):
        self.sign_in(self.member)

        page = self.client.get(ACCOUNT)
        self.assertContains(page, "As a member of <strong>Kenya Met</strong>")
        self.assertNotContains(page, "You have not been given access to any restricted data yet.")

    def test_the_instance_admin_is_told_they_download_everything(self):
        self.sign_in(make_user("instance-admin", superuser=True))

        page = self.client.get(ACCOUNT)
        self.assertContains(page, "As the instance administrator")
        self.assertNotContains(page, "You have not been given access to any restricted data yet.")

    def test_a_data_user_is_not_told_of_any_membership(self):
        self.sign_in(self.partner)
        self.assertNotContains(self.client.get(ACCOUNT), "As a member of")


class ApiKeyTests(AccountTestCase):
    def create_key(self, name="laptop"):
        response = self.client.post(ACCOUNT, {"name": name})
        self.assertEqual(response.status_code, 200)
        return response.context["new_secret"]

    def test_a_data_user_creates_a_key_that_downloads_through_the_gate(self):
        grant(self.partner, self.restricted)
        self.sign_in(self.partner)
        secret = self.create_key("QGIS on my laptop")
        self.assertContains(self.client.get(ACCOUNT), "QGIS on my laptop")

        self.client.logout()
        self.assertServesFile(self.download(self.restricted_asset, key=secret), b"licensed rainfall")

    def test_the_new_key_belongs_to_its_creator(self):
        self.sign_in(self.partner)
        secret = self.create_key()
        self.assertEqual(ApiKey.objects.resolve(secret).user, self.partner)

    def test_a_revoked_key_is_refused(self):
        grant(self.partner, self.restricted)
        self.sign_in(self.partner)
        secret = self.create_key()
        key = ApiKey.objects.get(user=self.partner)

        response = self.client.post(f"/account/keys/{key.pk}/revoke/")
        self.assertRedirects(response, ACCOUNT, fetch_redirect_response=False)
        self.assertContains(self.client.get(ACCOUNT), "Revoked")

        self.client.logout()
        self.assertEqual(self.download(self.restricted_asset, key=secret).status_code, 401)

    def test_revoking_is_post_only(self):
        self.sign_in(self.partner)
        self.create_key()
        key = ApiKey.objects.get(user=self.partner)
        self.assertEqual(self.client.get(f"/account/keys/{key.pk}/revoke/").status_code, 405)
        key.refresh_from_db()
        self.assertIsNone(key.revoked_at)

    def test_somebody_elses_key_cannot_be_revoked_or_seen(self):
        theirs, _ = ApiKey.objects.mint(user=self.member, name="members key")
        self.sign_in(self.partner)

        self.assertEqual(self.client.post(f"/account/keys/{theirs.pk}/revoke/").status_code, 404)
        theirs.refresh_from_db()
        self.assertIsNone(theirs.revoked_at)
        self.assertNotContains(self.client.get(ACCOUNT), "members key")


class GateSignInTests(AccountTestCase):
    def test_an_anonymous_browser_is_sent_to_account_sign_in_and_back_to_the_download(self):
        grant(self.partner, self.restricted)
        path = download_gate_path(self.restricted_asset)

        response = self.download(self.restricted_asset, browser=True)
        target = urlparse(response["Location"])
        self.assertEqual(target.path, SIGN_IN)
        self.assertEqual(parse_qs(target.query)["next"], [path])

        signed_in = self.sign_in(self.partner, next_url=path)
        self.assertRedirects(signed_in, path, fetch_redirect_response=False)
        self.assertServesFile(self.client.get(path), b"licensed rainfall")

    def test_an_offsite_return_address_is_not_followed(self):
        response = self.sign_in(self.partner, next_url="https://evil.example/steal")
        self.assertRedirects(response, ACCOUNT, fetch_redirect_response=False)

    def test_a_scheme_relative_return_address_is_not_followed(self):
        response = self.sign_in(self.partner, next_url="//evil.example/steal")
        self.assertRedirects(response, ACCOUNT, fetch_redirect_response=False)

    def test_another_organisations_host_is_not_followed(self):
        response = self.sign_in(self.partner, next_url="https://uganda.georiva.test/api/")
        self.assertRedirects(response, ACCOUNT, fetch_redirect_response=False)


class PasswordChangeTests(AccountTestCase):
    NEW = "a-brand-new-passphrase-2026"

    def change(self, client, old=PASSWORD):
        return client.post(
            "/account/password/", {"old_password": old, "new_password1": self.NEW, "new_password2": self.NEW}
        )

    def test_changing_the_password_keeps_this_session_and_signs_out_the_others(self):
        other = Client(HTTP_HOST="kenya.georiva.test")
        other.post(SIGN_IN, {"username": self.partner.username, "password": PASSWORD})
        self.assertEqual(other.get(ACCOUNT).status_code, 200)

        self.sign_in(self.partner)
        response = self.change(self.client)
        self.assertRedirects(response, ACCOUNT, fetch_redirect_response=False)

        self.assertEqual(self.client.get(ACCOUNT).status_code, 200)
        self.assertEqual(other.get(ACCOUNT).status_code, 302)

    def test_the_new_password_signs_in_and_the_old_one_does_not(self):
        self.sign_in(self.partner)
        self.change(self.client)
        self.client.logout()

        self.assertEqual(self.sign_in(self.partner).status_code, 200)
        response = self.client.post(SIGN_IN, {"username": self.partner.username, "password": self.NEW})
        self.assertRedirects(response, ACCOUNT, fetch_redirect_response=False)

    def test_a_wrong_old_password_changes_nothing(self):
        self.sign_in(self.partner)
        self.assertEqual(self.change(self.client, old="not-it").status_code, 200)
        self.partner.refresh_from_db()
        self.assertTrue(self.partner.check_password(PASSWORD))

    def test_an_anonymous_visitor_is_sent_to_sign_in(self):
        response = self.client.get("/account/password/")
        self.assertEqual(urlparse(response["Location"]).path, SIGN_IN)
