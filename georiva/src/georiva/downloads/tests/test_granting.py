"""Granting from the Download access page, over HTTP (ADR 0057 §2, §4, §9).

What an org admin, a member and another organisation's admin observe when
granting access, revoking it and looking after Data users. Whether a grant
works is proven the only way that matters: the grantee downloads through the
gate, or is refused.
"""

from datetime import UTC, date, datetime, time, timedelta

from django.contrib.auth import get_user_model
from django.test import override_settings
from django.urls import reverse
from django.utils import timezone
from wagtail.users.models import UserProfile

from georiva.accounts.models import ApiKey
from georiva.downloads.access import download_gate_path
from georiva.downloads.models import AccessGroup, DataUserLink, DownloadGrant
from georiva.organisations.models import OrganisationMembership
from georiva.organisations.tests.factories import PASSWORD, add_member, make_user

from .test_data_access_page import ADMIN, RESTRICTED, DataAccessTestCase
from .test_gate import build_asset, build_catalog


@override_settings(GEORIVA_BASE_DOMAIN="georiva.test", ALLOWED_HOSTS=["*"])
class GrantingTestCase(DataAccessTestCase):
    @classmethod
    def setUpTestData(cls):
        super().setUpTestData()
        #: A Data user: an account with no membership anywhere.
        cls.partner = make_user("partner")
        cls.partner.email = "Researcher@University.example"
        cls.partner.save()
        cls.rainfall_asset = cls.rainfall.assets.first()

    def grant(self, *nodes, **fields):
        data = {"nodes": [f"{type(n).__name__.lower()}:{n.pk}" for n in nodes], **fields}
        data.setdefault("email", self.partner.email)
        return self.client.post(reverse("data_access_grant"), data)

    def downloads(self, user, asset):
        """Whether ``user``'s API key takes ``asset`` through the gate."""
        self.client.logout()
        _, secret = ApiKey.objects.mint(user=user, name="script")
        response = self.client.get(download_gate_path(asset), HTTP_AUTHORIZATION=f"Bearer {secret}")
        return response.status_code == 200


class GrantingToAPersonTests(GrantingTestCase):
    def setUp(self):
        super().setUp()
        self.login(self.admin)

    def test_a_collection_grant_lets_the_person_download_through_the_gate(self):
        self.assertFalse(self.downloads(self.partner, self.rainfall_asset))
        self.login(self.admin)

        response = self.grant(self.licensed)

        self.assertEqual(response.status_code, 200, response.content)
        self.assertTrue(self.downloads(self.partner, self.rainfall_asset))

    def test_a_catalog_grant_reaches_the_file(self):
        self.grant(self.models)
        self.assertTrue(self.downloads(self.partner, self.rainfall_asset))

    def test_a_variable_grant_reaches_the_file(self):
        self.grant(self.rainfall)
        self.assertTrue(self.downloads(self.partner, self.rainfall_asset))

    def test_several_nodes_are_granted_at_once(self):
        radar = build_asset(self.open_data, "radar", access=RESTRICTED)

        response = self.grant(self.rainfall, radar.variable)

        self.assertEqual(len(response.json()["granted"]), 2)
        self.assertTrue(self.downloads(self.partner, self.rainfall_asset))
        self.assertTrue(self.downloads(self.partner, radar))

    def test_the_email_is_matched_exactly_whatever_its_case(self):
        self.grant(self.licensed, email="researcher@university.example")
        self.assertTrue(self.downloads(self.partner, self.rainfall_asset))

    def test_another_organisations_node_is_not_found_and_nothing_is_granted(self):
        response = self.grant(self.licensed, self.uganda_collection)

        self.assertEqual(response.status_code, 404)
        self.assertFalse(DownloadGrant.objects.exists())

    def test_nothing_selected_is_refused(self):
        response = self.grant()

        self.assertEqual(response.status_code, 400)

    def test_an_email_with_no_account_is_refused_and_says_so(self):
        response = self.grant(self.licensed, email="nobody@example.test")

        self.assertEqual(response.status_code, 400)
        self.assertTrue(response.json()["no_account"])
        self.assertFalse(DownloadGrant.objects.exists())

    def test_a_person_hired_as_a_member_elsewhere_can_still_be_granted_access(self):
        # Kenya's admin tries to make the partner a second account for the same address (#1083).
        self.client.post(
            reverse("organisation_member_add"),
            {
                "create": "1",
                "username": "partner2",
                "email": self.partner.email.lower(),
                "password1": "a-long-enough-passphrase",
                "password2": "a-long-enough-passphrase",
                "role": OrganisationMembership.Role.MEMBER,
            },
        )

        response = self.grant(self.licensed)

        self.assertEqual(response.status_code, 200, response.content)

    def test_an_email_that_is_only_part_of_an_address_finds_nobody(self):
        response = self.grant(self.licensed, email="researcher@university")

        self.assertEqual(response.status_code, 400)
        self.assertFalse(DownloadGrant.objects.exists())

    def test_a_member_of_this_organisation_needs_no_grant(self):
        response = self.grant(self.licensed, email=self.member.email)

        self.assertEqual(response.status_code, 400)
        self.assertFalse(DownloadGrant.objects.exists())

    def test_someone_who_belongs_to_another_organisation_keeps_their_one_account(self):
        self.grant(self.licensed, email=self.uganda_admin.email)

        self.assertTrue(self.downloads(self.uganda_admin, self.rainfall_asset))
        self.assertEqual(DownloadGrant.objects.get().user, self.uganda_admin)


class GrantEndsAndWindowsTests(GrantingTestCase):
    def setUp(self):
        super().setUp()
        self.login(self.admin)

    def test_a_grant_lasts_through_its_end_date(self):
        tomorrow = timezone.localdate() + timedelta(days=1)

        self.grant(self.licensed, ends_on=tomorrow.isoformat())

        ends_at = DownloadGrant.objects.get().ends_at
        self.assertEqual(timezone.localtime(ends_at).date(), tomorrow + timedelta(days=1))
        self.assertEqual(timezone.localtime(ends_at).time(), time.min)
        self.assertTrue(self.downloads(self.partner, self.rainfall_asset))

    def test_an_end_date_already_past_is_refused(self):
        yesterday = timezone.localdate() - timedelta(days=1)

        response = self.grant(self.licensed, ends_on=yesterday.isoformat())

        self.assertEqual(response.status_code, 400)
        self.assertFalse(DownloadGrant.objects.exists())

    def test_a_window_covering_the_item_lets_it_through(self):
        self.grant(self.licensed, valid_from="2026-03-01", valid_until="2026-03-01")

        grant = DownloadGrant.objects.get()
        self.assertEqual(grant.valid_from, datetime(2026, 3, 1, tzinfo=UTC))
        self.assertEqual(grant.valid_until, datetime(2026, 3, 1, 23, 59, 59, 999999, tzinfo=UTC))
        self.assertTrue(self.downloads(self.partner, self.rainfall_asset))

    def test_a_window_missing_the_item_holds_it_back(self):
        self.grant(self.licensed, valid_from="2025-01-01", valid_until="2025-12-31")

        self.assertFalse(self.downloads(self.partner, self.rainfall_asset))

    def test_a_window_backwards_is_refused(self):
        response = self.grant(self.licensed, valid_from="2026-03-02", valid_until="2026-03-01")

        self.assertEqual(response.status_code, 400)
        self.assertFalse(DownloadGrant.objects.exists())


class ShownEndTests(GrantingTestCase):
    """The end of a grant is shown as the day the admin typed, not the day after it (#1083)."""

    END = date(2099, 6, 30)

    def setUp(self):
        super().setUp()
        self.login(self.admin)

    def read_in(self, zone):
        """Have the admin read, and grant, in ``zone``."""
        UserProfile.objects.update_or_create(user=self.admin, defaults={"current_time_zone": zone})

    def test_every_list_of_grants_shows_the_day_it_was_granted_until(self):
        self.read_in("Africa/Nairobi")
        self.grant(self.licensed, ends_on=self.END.isoformat())

        for url in (
            reverse("data_access_grants"),
            reverse("data_access_user", args=[self.partner.pk]),
            reverse("data_access_collection", args=[self.licensed.pk]),
        ):
            with self.subTest(url=url):
                response = self.client.get(url)
                self.assertContains(response, "06/30/2099")
                self.assertNotContains(response, "07/01/2099")

    def test_a_group_page_shows_it_too(self):
        group = AccessGroup.objects.create(organisation=self.kenya, name="Researchers")
        self.grant(self.licensed, email="", group=group.pk, ends_on=self.END.isoformat())

        self.assertContains(self.client.get(reverse("data_access_group", args=[group.pk])), "06/30/2099")

    def test_a_day_that_ends_at_a_clock_change_is_still_that_day(self):
        # Cairo's clocks go from 00:00 to 01:00 on Friday 24 April 2026: that day has no midnight.
        self.read_in("Africa/Cairo")
        grant_row(self.partner, self.licensed, ends_at=datetime(2026, 4, 23, 22, tzinfo=UTC))

        self.assertContains(self.client.get(reverse("data_access_grants")), "04/23/2026")

    def test_a_reader_whose_day_ends_at_another_moment_is_told_the_moment(self):
        self.read_in("Africa/Nairobi")
        self.grant(self.licensed, ends_on=self.END.isoformat())
        self.read_in("UTC")

        self.assertContains(self.client.get(reverse("data_access_grants")), "06/30/2099 9 p.m. UTC")


class DuplicateGrantsTests(GrantingTestCase):
    """An exact repeat (same grantee, node, end and window) is refused; a grant
    that differs in its end or its window is a second grant."""

    def setUp(self):
        super().setUp()
        self.login(self.admin)

    def test_the_same_grant_twice_is_refused_and_says_so(self):
        self.grant(self.licensed)

        response = self.grant(self.licensed)

        self.assertEqual(response.status_code, 400)
        self.assertIn("already", response.json()["error"])
        self.assertIn(self.licensed.name, response.json()["error"])
        self.assertEqual(DownloadGrant.objects.count(), 1)

    def test_the_same_limits_again_are_refused(self):
        limits = {"ends_on": (timezone.localdate() + timedelta(days=5)).isoformat(), "valid_from": "2025-01-01"}
        self.grant(self.licensed, **limits)

        self.assertEqual(self.grant(self.licensed, **limits).status_code, 400)
        self.assertEqual(DownloadGrant.objects.count(), 1)

    def test_a_different_window_on_the_same_node_is_a_second_grant(self):
        self.grant(self.licensed, valid_from="2015-01-01", valid_until="2018-12-31")

        response = self.grant(self.licensed, valid_from="2022-01-01", valid_until="2024-12-31")

        self.assertEqual(response.status_code, 200, response.content)
        self.assertEqual(DownloadGrant.objects.count(), 2)

    def test_a_different_end_is_a_second_grant(self):
        self.grant(self.licensed)

        response = self.grant(self.licensed, ends_on=(timezone.localdate() + timedelta(days=5)).isoformat())

        self.assertEqual(response.status_code, 200, response.content)
        self.assertEqual(DownloadGrant.objects.count(), 2)

    def test_several_nodes_with_one_already_granted_grant_nothing(self):
        self.grant(self.rainfall)

        response = self.grant(self.licensed, self.rainfall)

        self.assertEqual(response.status_code, 400)
        self.assertIn(self.rainfall.name, response.json()["error"])
        self.assertEqual(DownloadGrant.objects.count(), 1)

    def test_the_same_group_grant_twice_is_refused(self):
        group = AccessGroup.objects.create(organisation=self.kenya, name="Researchers")
        self.grant(self.licensed, email="", group=group.pk)

        response = self.grant(self.licensed, email="", group=group.pk)

        self.assertEqual(response.status_code, 400)
        self.assertIn("Researchers", response.json()["error"])
        self.assertEqual(DownloadGrant.objects.count(), 1)

    def test_a_revoked_grant_can_be_made_again(self):
        self.grant(self.licensed)
        DownloadGrant.objects.get().delete()

        self.assertEqual(self.grant(self.licensed).status_code, 200)

    def test_the_database_refuses_an_exact_repeat_too(self):
        from django.db import IntegrityError, transaction

        DownloadGrant.objects.create(user=self.partner, collection=self.licensed)
        with self.assertRaises(IntegrityError), transaction.atomic():
            DownloadGrant.objects.create(user=self.partner, collection=self.licensed)


class WhoMayGrantTests(GrantingTestCase):
    def test_a_member_may_not_grant(self):
        self.login(self.member)

        response = self.grant(self.licensed)

        self.assertEqual(response.status_code, 403)
        self.assertFalse(DownloadGrant.objects.exists())

    def test_the_instance_admin_may_grant(self):
        self.login(make_user("root", superuser=True))

        response = self.grant(self.licensed)

        self.assertEqual(response.status_code, 200)

    def test_another_organisations_admin_may_not_grant_here(self):
        self.login(self.uganda_admin)

        response = self.grant(self.licensed)

        self.assertEqual(response.status_code, 403)
        self.assertFalse(DownloadGrant.objects.exists())


class FindingAPersonTests(GrantingTestCase):
    def setUp(self):
        super().setUp()
        self.login(self.admin)

    def find(self, email):
        return self.client.get(reverse("data_access_find_user"), {"email": email})

    def test_an_exact_email_finds_the_account(self):
        response = self.find("researcher@university.example")

        self.assertEqual(response.json(), {"found": True, "email": self.partner.email})

    def test_anything_short_of_an_exact_email_reveals_nothing(self):
        for email in ("researcher", "researcher@university", "university.example", "", "partner"):
            with self.subTest(email=email):
                self.assertEqual(self.find(email).json(), {"found": False})

    def test_a_member_may_not_look_people_up(self):
        self.login(self.member)

        self.assertEqual(self.find(self.partner.email).status_code, 403)


class AnAddressNoAccountCanUseTests(GrantingTestCase):
    """A deactivated account's email, or one several accounts share: neither granted to nor given an account (#1083)."""

    CANNOT = "That email cannot be used here. Ask the instance admin."
    EMAILS = ("left@example.test", "twin@example.test")

    def setUp(self):
        super().setUp()
        make_user("left", is_active=False)
        make_user("twin")
        get_user_model().objects.filter(pk=make_user("other-twin").pk).update(email="TWIN@example.test")
        self.login(self.admin)

    def test_finding_it_does_not_offer_to_create_a_data_user(self):
        for email in self.EMAILS:
            with self.subTest(email=email):
                response = self.client.get(reverse("data_access_find_user"), {"email": email})
                self.assertEqual(response.json(), {"found": False, "error": self.CANNOT})

    def test_granting_to_it_says_so(self):
        for email in self.EMAILS:
            for create in ({}, NEW_PERSON):
                with self.subTest(email=email, create=bool(create)):
                    response = self.grant(self.licensed, **{**create, "email": email})
                    self.assertEqual(response.status_code, 400)
                    self.assertEqual(response.json(), {"error": self.CANNOT})

    def test_adding_it_as_a_data_user_says_so(self):
        for email in self.EMAILS:
            with self.subTest(email=email):
                response = self.client.post(reverse("data_access_user_add"), {"email": email})
                self.assertContains(response, self.CANNOT)
                self.assertNotContains(response, 'name="password1"')


NEW_PERSON = {
    "create": "1",
    "email": "Analyst@Agency.example",
    "first_name": "Ana",
    "last_name": "Lyst",
    "password1": "a-long-enough-pass-phrase",
    "password2": "a-long-enough-pass-phrase",
}


class CreatingADataUserTests(GrantingTestCase):
    def setUp(self):
        super().setUp()
        self.login(self.admin)

    def created(self):
        return get_user_model().objects.get(email__iexact=NEW_PERSON["email"])

    def test_granting_to_a_new_person_creates_a_data_user_who_can_download(self):
        response = self.grant(self.licensed, **NEW_PERSON)

        self.assertEqual(response.status_code, 200, response.content)
        person = self.created()
        self.assertFalse(OrganisationMembership.objects.filter(user=person).exists())
        self.assertFalse(person.is_staff or person.is_superuser)
        self.assertTrue(self.downloads(person, self.rainfall_asset))

    def test_the_new_data_user_signs_in_with_their_email_and_password(self):
        self.grant(self.licensed, **NEW_PERSON)

        self.assertTrue(self.client.login(username="analyst@agency.example", password=NEW_PERSON["password1"]))

    def test_mismatched_passwords_create_nobody_and_grant_nothing(self):
        response = self.grant(self.licensed, **{**NEW_PERSON, "password2": "something-else-entirely"})

        self.assertEqual(response.status_code, 400)
        self.assertFalse(get_user_model().objects.filter(email__iexact=NEW_PERSON["email"]).exists())
        self.assertFalse(DownloadGrant.objects.exists())

    def test_asking_to_create_someone_who_has_an_account_grants_to_that_account(self):
        response = self.grant(self.licensed, **{**NEW_PERSON, "email": self.uganda_admin.email})

        self.assertEqual(response.status_code, 200)
        self.assertEqual(get_user_model().objects.filter(email=self.uganda_admin.email).count(), 1)
        self.assertEqual(DownloadGrant.objects.get().user, self.uganda_admin)
        self.uganda_admin.refresh_from_db()
        self.assertTrue(self.uganda_admin.check_password(PASSWORD))

    def test_the_data_users_tab_creates_one_without_a_grant_or_membership(self):
        response = self.client.post(reverse("data_access_user_add"), NEW_PERSON)

        person = self.created()
        self.assertRedirects(response, reverse("data_access_user", args=[person.pk]), fetch_redirect_response=False)
        self.assertFalse(OrganisationMembership.objects.filter(user=person).exists())
        self.assertFalse(DownloadGrant.objects.exists())

    def test_adding_an_email_that_has_an_account_adds_that_account(self):
        response = self.client.post(reverse("data_access_user_add"), {"email": self.partner.email.upper()})

        self.assertRedirects(
            response, reverse("data_access_user", args=[self.partner.pk]), fetch_redirect_response=False
        )
        self.assertEqual(get_user_model().objects.filter(email__iexact=self.partner.email).count(), 1)
        listed = self.client.get(reverse("data_access_users")).context["people"]
        self.assertIn(self.partner, {entry["user"] for entry in listed})

    def test_an_email_with_no_account_asks_for_the_new_persons_details(self):
        response = self.client.post(reverse("data_access_user_add"), {"email": "nobody@example.test"})

        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "No account has that email")
        self.assertContains(response, 'name="password1"')
        self.assertFalse(get_user_model().objects.filter(email__iexact="nobody@example.test").exists())

    def test_a_member_of_this_organisation_is_not_added_as_a_data_user(self):
        response = self.client.post(reverse("data_access_user_add"), {"email": self.member.email})

        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "is a member of this organisation")

    def test_a_member_may_not_create_a_data_user(self):
        self.login(self.member)

        response = self.client.post(reverse("data_access_user_add"), NEW_PERSON)

        self.assertEqual(response.status_code, 403)
        self.assertFalse(get_user_model().objects.filter(email__iexact=NEW_PERSON["email"]).exists())


def grant_row(user, node, **extra):
    field = type(node).__name__.lower()
    return DownloadGrant.objects.create(user=user, **{field: node}, **extra)


class RevokingTests(GrantingTestCase):
    def revoke(self, grant, **headers):
        return self.client.post(reverse("data_access_revoke", args=[grant.pk]), **headers)

    def test_a_revoked_grant_stops_the_next_download(self):
        grant = grant_row(self.partner, self.licensed)
        self.assertTrue(self.downloads(self.partner, self.rainfall_asset))
        self.login(self.admin)

        response = self.revoke(grant, HTTP_ACCEPT="application/json")

        self.assertEqual(response.json(), {"revoked": grant.pk})
        self.assertFalse(self.downloads(self.partner, self.rainfall_asset))

    def test_revoking_from_the_all_grants_tab_returns_there(self):
        grant = grant_row(self.partner, self.licensed)
        self.login(self.admin)

        response = self.revoke(grant)

        self.assertRedirects(response, reverse("data_access_grants"), fetch_redirect_response=False)
        self.assertFalse(DownloadGrant.objects.exists())

    def test_a_member_may_not_revoke(self):
        grant = grant_row(self.partner, self.licensed)
        self.login(self.member)

        self.assertEqual(self.revoke(grant).status_code, 403)
        self.assertTrue(DownloadGrant.objects.exists())

    def test_another_organisations_admin_cannot_revoke_this_ones_grant(self):
        grant = grant_row(self.partner, self.licensed)
        uganda_admin_of_both = make_user("both-admin")
        add_member(uganda_admin_of_both, self.uganda, role=ADMIN)
        self.client.defaults["HTTP_HOST"] = "uganda.georiva.test"
        self.login(uganda_admin_of_both)

        self.assertEqual(self.revoke(grant).status_code, 404)
        self.assertTrue(DownloadGrant.objects.exists())


class DetailPaneGrantsTests(GrantingTestCase):
    def setUp(self):
        super().setUp()
        self.login(self.member)

    def test_the_detail_pane_lists_grants_set_on_the_node_and_above_it(self):
        on_catalog = grant_row(self.partner, self.models)
        on_variable = grant_row(self.uganda_admin, self.rainfall)

        response = self.client.get(reverse("data_access_variable", args=[self.rainfall.pk]))

        rows = {row.grant: row for row in response.context["grants"]}
        self.assertEqual(set(rows), {on_catalog, on_variable})
        self.assertTrue(rows[on_catalog].inherited)
        self.assertFalse(rows[on_variable].inherited)
        self.assertContains(response, f"?node=catalog:{self.models.pk}")
        self.assertContains(response, self.partner.email)

    def test_a_grant_on_a_sibling_does_not_reach(self):
        grant_row(self.partner, self.open_data)

        response = self.client.get(reverse("data_access_collection", args=[self.licensed.pk]))

        self.assertEqual(response.context["grants"], [])

    def test_a_member_sees_grants_without_revoke(self):
        grant_row(self.partner, self.licensed)

        response = self.client.get(reverse("data_access_collection", args=[self.licensed.pk]))

        self.assertNotContains(response, "Revoke")
        self.assertNotContains(response, "Grant access")

    def test_an_admin_can_revoke_and_grant_from_the_pane(self):
        grant = grant_row(self.partner, self.licensed)
        self.login(self.admin)

        response = self.client.get(reverse("data_access_collection", args=[self.licensed.pk]))

        self.assertContains(response, reverse("data_access_revoke", args=[grant.pk]))
        self.assertContains(response, "Grant access")

    def test_restricting_lists_the_grants_already_in_place(self):
        grant_row(self.partner, self.models)
        self.login(self.admin)

        response = self.client.post(
            reverse("data_access_set"), {"nodes": [f"collection:{self.open_data.pk}"], "setting": "restricted"}
        )

        self.assertEqual(response.status_code, 409)
        self.assertIn(self.partner.email, response.json()["confirm"])
        self.assertNotIn("no grants in place", response.json()["confirm"])


class DatasetsTabGrantingTests(GrantingTestCase):
    def test_an_admin_gets_the_grant_dialog_and_a_member_does_not(self):
        self.login(self.admin)
        self.assertContains(self.client.get(reverse("data_access")), 'id="gr-access-grant"')

        self.login(self.member)
        self.assertNotContains(self.client.get(reverse("data_access")), 'id="gr-access-grant"')

    def test_the_tabs_include_data_users_and_all_grants(self):
        self.login(self.member)

        response = self.client.get(reverse("data_access"))

        self.assertContains(response, reverse("data_access_users"))
        self.assertContains(response, reverse("data_access_grants"))


class DataUsersTabTests(GrantingTestCase):
    @classmethod
    def setUpTestData(cls):
        super().setUpTestData()
        cls.uganda_partner = make_user("uganda-only-partner")
        grant_row(cls.uganda_partner, build_catalog(cls.uganda, "uganda-other"))

    def listed(self):
        response = self.client.get(reverse("data_access_users"))
        self.assertEqual(response.status_code, 200)
        return {entry["user"] for entry in response.context["people"]}

    def test_lists_grantees_who_are_not_members(self):
        grant_row(self.partner, self.licensed)
        grant_row(self.uganda_admin, self.rainfall)
        self.login(self.member)

        self.assertEqual(self.listed(), {self.partner, self.uganda_admin})
        self.assertNotContains(self.client.get(reverse("data_access_users")), reverse("data_access_user_add"))

    def test_lists_a_data_user_created_here_before_any_grant(self):
        self.login(self.admin)
        self.client.post(reverse("data_access_user_add"), NEW_PERSON)

        self.assertEqual({u.email.lower() for u in self.listed()}, {NEW_PERSON["email"].lower()})

    def test_another_organisations_admin_sees_none_of_this_ones_data_users(self):
        grant_row(self.partner, self.licensed)
        self.client.defaults["HTTP_HOST"] = "uganda.georiva.test"
        self.login(self.uganda_admin)

        self.assertEqual(self.listed(), {self.uganda_partner})
        response = self.client.get(reverse("data_access_user", args=[self.partner.pk]))
        self.assertEqual(response.status_code, 404)

    def test_one_persons_page_shows_everything_granted_to_them_here(self):
        on_collection = grant_row(self.partner, self.licensed)
        on_variable = grant_row(self.partner, self.temperature)
        grant_row(self.uganda_admin, self.licensed)
        self.login(self.member)

        response = self.client.get(reverse("data_access_user", args=[self.partner.pk]))

        self.assertEqual({row.grant for row in response.context["grants"]}, {on_collection, on_variable})

    def test_someone_this_organisation_never_granted_is_not_found(self):
        self.login(self.admin)

        response = self.client.get(reverse("data_access_user", args=[self.uganda_partner.pk]))

        self.assertEqual(response.status_code, 404)


class LastTieGoneTests(GrantingTestCase):
    """Taking away the last thing a person has here does not lead to a page that is not found (#1083)."""

    def test_revoking_their_last_grant_from_their_page_goes_to_the_data_users(self):
        grant = grant_row(self.partner, self.licensed)
        self.login(self.admin)
        page = reverse("data_access_user", args=[self.partner.pk])

        response = self.client.post(reverse("data_access_revoke", args=[grant.pk]), {"next": page})

        self.assertRedirects(response, reverse("data_access_users"))

    def test_revoking_one_of_two_stays_on_their_page(self):
        grant = grant_row(self.partner, self.licensed)
        grant_row(self.partner, self.rainfall)
        self.login(self.admin)
        page = reverse("data_access_user", args=[self.partner.pk])

        response = self.client.post(reverse("data_access_revoke", args=[grant.pk]), {"next": page})

        self.assertRedirects(response, page)


class PasswordResetTests(GrantingTestCase):
    NEW_PASSWORD = {"new_password1": "another-long-pass-phrase", "new_password2": "another-long-pass-phrase"}

    def reset(self, user):
        return self.client.post(reverse("data_access_user_password", args=[user.pk]), self.NEW_PASSWORD)

    def assertPasswordUnchanged(self, user):
        user.refresh_from_db()
        self.assertTrue(user.check_password(PASSWORD))

    def test_an_admin_sets_the_password_of_a_data_user_created_here(self):
        DataUserLink.objects.create(organisation=self.kenya, user=self.partner, created_account=True)
        grant_row(self.partner, self.licensed)
        self.login(self.admin)

        response = self.reset(self.partner)

        self.assertRedirects(
            response, reverse("data_access_user", args=[self.partner.pk]), fetch_redirect_response=False
        )
        self.assertTrue(self.client.login(username="partner", password="another-long-pass-phrase"))

    def test_granting_to_someone_does_not_let_you_set_their_password(self):
        """The takeover: Uganda created this person; Kenya grants them something and
        must not then be able to set a password it knows and sign in as them."""
        DataUserLink.objects.create(organisation=self.uganda, user=self.partner, created_account=True)
        grant_row(self.partner, self.licensed)
        self.login(self.admin)

        self.assertEqual(self.reset(self.partner).status_code, 403)
        self.assertPasswordUnchanged(self.partner)
        page = self.client.get(reverse("data_access_user", args=[self.partner.pk]))
        self.assertNotContains(page, reverse("data_access_user_password", args=[self.partner.pk]))

    def test_adding_an_existing_account_does_not_let_you_set_its_password(self):
        DataUserLink.objects.create(organisation=self.uganda, user=self.partner, created_account=True)
        self.login(self.admin)
        self.client.post(reverse("data_access_user_add"), {"email": self.partner.email})

        self.assertEqual(self.reset(self.partner).status_code, 403)
        self.assertPasswordUnchanged(self.partner)

    def test_the_organisation_that_created_them_still_may(self):
        DataUserLink.objects.create(organisation=self.uganda, user=self.partner, created_account=True)
        grant_row(self.partner, self.licensed)
        self.client.defaults["HTTP_HOST"] = "uganda.georiva.test"
        self.login(self.uganda_admin)

        self.assertEqual(self.reset(self.partner).status_code, 302)

    def test_an_admin_sets_the_password_of_a_data_user_created_here_before_any_grant(self):
        self.login(self.admin)
        self.client.post(reverse("data_access_user_add"), NEW_PERSON)
        person = get_user_model().objects.get(email__iexact=NEW_PERSON["email"])

        response = self.reset(person)

        self.assertEqual(response.status_code, 302)
        person.refresh_from_db()
        self.assertTrue(person.check_password("another-long-pass-phrase"))

    def test_not_a_member_of_another_organisation_even_one_holding_a_grant_here(self):
        grant_row(self.uganda_admin, self.licensed)
        self.login(self.admin)

        self.assertEqual(self.reset(self.uganda_admin).status_code, 403)
        self.assertPasswordUnchanged(self.uganda_admin)

    def test_not_someone_who_holds_none_of_this_organisations_grants(self):
        grant_row(self.partner, build_catalog(self.uganda, "uganda-other"))
        self.login(self.admin)

        self.assertEqual(self.reset(self.partner).status_code, 404)
        self.assertPasswordUnchanged(self.partner)

    def test_not_by_a_member(self):
        grant_row(self.partner, self.licensed)
        self.login(self.member)

        self.assertEqual(self.reset(self.partner).status_code, 403)
        self.assertPasswordUnchanged(self.partner)

    def test_the_person_page_offers_it_only_when_allowed(self):
        DataUserLink.objects.create(organisation=self.kenya, user=self.partner, created_account=True)
        grant_row(self.partner, self.licensed)
        grant_row(self.uganda_admin, self.licensed)
        self.login(self.admin)

        allowed = self.client.get(reverse("data_access_user", args=[self.partner.pk]))
        refused = self.client.get(reverse("data_access_user", args=[self.uganda_admin.pk]))

        self.assertContains(allowed, reverse("data_access_user_password", args=[self.partner.pk]))
        self.assertNotContains(refused, reverse("data_access_user_password", args=[self.uganda_admin.pk]))


class AllGrantsTabTests(GrantingTestCase):
    def test_lists_every_grant_of_this_organisation_with_ended_ones_marked(self):
        live = grant_row(self.partner, self.licensed)
        ended = grant_row(self.partner, self.models, ends_at=timezone.now() - timedelta(days=1))
        self.login(self.member)

        response = self.client.get(reverse("data_access_grants"))

        rows = {row.grant: row for row in response.context["grants"]}
        self.assertEqual(set(rows), {live, ended})
        self.assertTrue(rows[ended].has_ended)
        self.assertFalse(rows[live].has_ended)
        self.assertContains(response, 'class="gr-grant gr-grant--ended"', count=1)
        self.assertNotContains(response, "Revoke")

    def test_an_admin_can_revoke_from_it(self):
        grant = grant_row(self.partner, self.licensed)
        self.login(self.admin)

        response = self.client.get(reverse("data_access_grants"))

        self.assertContains(response, reverse("data_access_revoke", args=[grant.pk]))

    def test_another_organisations_admin_sees_none_of_this_ones_grants(self):
        grant_row(self.partner, self.licensed)
        self.client.defaults["HTTP_HOST"] = "uganda.georiva.test"
        self.login(self.uganda_admin)

        response = self.client.get(reverse("data_access_grants"))

        self.assertEqual(response.context["grants"], [])
        self.assertNotContains(response, self.partner.email)
