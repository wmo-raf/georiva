"""The two launch roles, and what joining an organisation grants.

Member and Org Admin differ in exactly one place: org-management surfaces. Data
work is identical for both, which is the point of a two-role launch — the split
is about who runs the institution's account, not who may touch its data.
"""

from django.contrib.auth import get_user_model
from django.contrib.auth.models import Group
from django.test import TestCase, override_settings
from django.urls import reverse

from georiva.core.groups import DATA_MANAGERS_GROUP
from georiva.organisations.models import OrganisationMembership
from georiva.organisations.provisioning import provision_organisation

from .factories import PASSWORD, add_member, make_user

HOST = {"host": "kenya.georiva.test"}


@override_settings(GEORIVA_BASE_DOMAIN="georiva.test", ALLOWED_HOSTS=["*"])
class MembershipGrantsCapabilitiesTests(TestCase):
    def setUp(self):
        self.kenya = provision_organisation(name="Kenya Met", slug="kenya")

    def test_joining_an_organisation_grants_the_data_manager_group(self):
        user = make_user("amina")
        self.assertFalse(user.groups.filter(name=DATA_MANAGERS_GROUP).exists())

        add_member(user, self.kenya)

        self.assertTrue(user.groups.filter(name=DATA_MANAGERS_GROUP).exists())

    def test_a_new_member_can_reach_the_data_surfaces_immediately(self):
        user = make_user("amina")
        add_member(user, self.kenya)
        self.client.login(username="amina", password=PASSWORD)

        response = self.client.get(reverse("catalog:index"), headers=HOST)

        self.assertEqual(response.status_code, 200)

    def test_leaving_does_not_strip_capabilities_earned_elsewhere(self):
        # Groups are instance-wide and a user may belong to several
        # organisations; the host-level membership check is what closes the door.
        user = make_user("amina")
        membership = add_member(user, self.kenya)
        membership.delete()

        self.assertTrue(user.groups.filter(name=DATA_MANAGERS_GROUP).exists())

    def test_a_second_membership_does_not_duplicate_the_group(self):
        uganda = provision_organisation(name="Uganda Met", slug="uganda")
        user = make_user("amina")
        add_member(user, self.kenya)
        add_member(user, uganda)

        self.assertEqual(user.groups.filter(name=DATA_MANAGERS_GROUP).count(), 1)

    def test_correcting_the_user_on_a_membership_lets_the_right_person_in(self):
        # The instance admin added the wrong person and corrects the "User" field (#1083).
        make_user("root", superuser=True)
        membership = add_member(make_user("wrong"), self.kenya)
        right = make_user("amina")
        self.client.login(username="root", password=PASSWORD)

        self.client.post(
            reverse("organisation_membership:edit", args=[membership.pk]),
            {"user": right.pk, "organisation": self.kenya.pk, "role": OrganisationMembership.Role.MEMBER},
            headers=HOST,
        )

        self.client.login(username="amina", password=PASSWORD)
        self.assertEqual(self.client.get(reverse("wagtailadmin_home"), headers=HOST).status_code, 200)


@override_settings(GEORIVA_BASE_DOMAIN="georiva.test", ALLOWED_HOSTS=["*"])
class OrganisationSettingsRoleTests(TestCase):
    """The one surface the roles differ on."""

    def setUp(self):
        self.kenya = provision_organisation(name="Kenya Met", slug="kenya")
        self.url = reverse("organisation_settings")

    def _login(self, username, role=None, superuser=False):
        user = make_user(username, superuser=superuser)
        if role is not None:
            add_member(user, self.kenya, role=role)
        if superuser:
            # Superusers hold no membership; they need admin access like anyone.
            group = Group.objects.create(name=f"{username} access")
            group.permissions.add(*Group.objects.get(name=DATA_MANAGERS_GROUP).permissions.all())
            user.groups.add(group)
        self.client.login(username=username, password=PASSWORD)
        return user

    def test_an_org_admin_can_edit_their_own_organisation(self):
        self._login("amina", role=OrganisationMembership.Role.ADMIN)

        response = self.client.post(self.url, {"name": "Kenya Meteorological Department"}, headers=HOST)

        self.assertEqual(response.status_code, 302)
        self.kenya.refresh_from_db()
        self.assertEqual(self.kenya.name, "Kenya Meteorological Department")

    def test_a_member_is_refused(self):
        self._login("juma", role=OrganisationMembership.Role.MEMBER)

        response = self.client.get(self.url, headers=HOST)

        # Wagtail's admin turns a PermissionDenied into a redirect to the admin
        # home carrying a message, rather than a bare 403 page.
        self.assertRedirects(response, reverse("wagtailadmin_home"), fetch_redirect_response=False)

    def test_a_member_cannot_post_past_the_gate_either(self):
        self._login("juma", role=OrganisationMembership.Role.MEMBER)

        self.client.post(self.url, {"name": "Hijacked"}, headers=HOST)

        self.kenya.refresh_from_db()
        self.assertEqual(self.kenya.name, "Kenya Met")

    def test_the_menu_entry_is_hidden_from_members(self):
        self._login("juma", role=OrganisationMembership.Role.MEMBER)

        response = self.client.get(reverse("wagtailadmin_home"), headers=HOST)

        self.assertNotContains(response, self.url)

    def test_the_menu_entry_is_shown_to_org_admins(self):
        self._login("amina", role=OrganisationMembership.Role.ADMIN)

        response = self.client.get(reverse("wagtailadmin_home"), headers=HOST)

        self.assertContains(response, self.url)

    def test_a_superuser_administers_any_organisation_they_visit(self):
        self._login("root", superuser=True)

        response = self.client.get(self.url, headers=HOST)

        self.assertEqual(response.status_code, 200)

    def test_the_slug_is_not_editable_here(self):
        self._login("amina", role=OrganisationMembership.Role.ADMIN)

        self.client.post(self.url, {"name": "Kenya Met", "slug": "hijacked"}, headers=HOST)

        self.kenya.refresh_from_db()
        self.assertEqual(self.kenya.slug, "kenya")


@override_settings(GEORIVA_BASE_DOMAIN="georiva.test", ALLOWED_HOSTS=["*"])
class MemberManagementTests(TestCase):
    """An org admin runs their own institution's roster, and only theirs."""

    def setUp(self):
        self.kenya = provision_organisation(name="Kenya Met", slug="kenya")
        self.uganda = provision_organisation(name="Uganda Met", slug="uganda")
        self.admin = make_user("amina")
        add_member(self.admin, self.kenya, role=OrganisationMembership.Role.ADMIN)
        self.client.login(username="amina", password=PASSWORD)

        self.colleague = make_user("juma")
        self.kenyan_membership = add_member(self.colleague, self.kenya)
        self.outsider = make_user("okot")
        self.ugandan_membership = add_member(self.outsider, self.uganda)

    def test_the_roster_lists_only_this_organisations_people(self):
        response = self.client.get(reverse("organisation_members"), headers=HOST)

        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "juma")
        self.assertNotContains(response, "okot")

    def test_remove_is_the_styleguides_destructive_button(self):
        response = self.client.get(reverse("organisation_members"), headers=HOST)

        self.assertContains(response, 'class="button button-small no"')

    def test_another_organisations_membership_cannot_be_edited(self):
        url = reverse("organisation_member_edit", args=[self.ugandan_membership.pk])

        response = self.client.get(url, headers=HOST)

        self.assertEqual(response.status_code, 404)

    def test_another_organisations_membership_cannot_be_removed(self):
        url = reverse("organisation_member_remove", args=[self.ugandan_membership.pk])

        response = self.client.post(url, headers=HOST)

        self.assertEqual(response.status_code, 404)
        self.assertTrue(OrganisationMembership.objects.filter(pk=self.ugandan_membership.pk).exists())

    def test_adding_a_member_creates_an_account_that_can_work_immediately(self):
        response = self.client.post(
            reverse("organisation_member_add"),
            {
                "create": "1",
                "username": "wanjiru",
                "email": "wanjiru@kenyamet.test",
                "first_name": "Wanjiru",
                "last_name": "N",
                "password1": "a-long-enough-passphrase",
                "password2": "a-long-enough-passphrase",
                "role": OrganisationMembership.Role.MEMBER,
            },
            headers=HOST,
        )

        self.assertEqual(response.status_code, 302)
        membership = OrganisationMembership.objects.get(user__username="wanjiru")
        self.assertEqual(membership.organisation, self.kenya)
        self.assertTrue(membership.user.groups.filter(name=DATA_MANAGERS_GROUP).exists())

    def test_a_role_can_be_promoted(self):
        self.client.post(
            reverse("organisation_member_edit", args=[self.kenyan_membership.pk]),
            {"role": OrganisationMembership.Role.ADMIN},
            headers=HOST,
        )

        self.kenyan_membership.refresh_from_db()
        self.assertEqual(self.kenyan_membership.role, OrganisationMembership.Role.ADMIN)

    def test_removing_a_member_keeps_their_account(self):
        self.client.post(
            reverse("organisation_member_remove", args=[self.kenyan_membership.pk]),
            headers=HOST,
        )

        self.assertFalse(OrganisationMembership.objects.filter(pk=self.kenyan_membership.pk).exists())
        self.colleague.refresh_from_db()
        self.assertTrue(self.colleague.is_active)

    def test_a_plain_member_cannot_reach_the_roster(self):
        self.client.login(username="juma", password=PASSWORD)

        response = self.client.get(reverse("organisation_members"), headers=HOST)

        self.assertRedirects(response, reverse("wagtailadmin_home"), fetch_redirect_response=False)

    def test_a_plain_member_cannot_add_one(self):
        self.client.login(username="juma", password=PASSWORD)

        self.client.post(
            reverse("organisation_member_add"),
            {
                "create": "1",
                "username": "smuggled",
                "email": "s@x.test",
                "password1": "a-long-enough-passphrase",
                "password2": "a-long-enough-passphrase",
                "role": OrganisationMembership.Role.ADMIN,
            },
            headers=HOST,
        )

        self.assertFalse(OrganisationMembership.objects.filter(user__username="smuggled").exists())


@override_settings(GEORIVA_BASE_DOMAIN="georiva.test", ALLOWED_HOSTS=["*"])
class AddMemberTests(TestCase):
    """Adding a member starts from an exact email: one account per person (ADR 0057 §4, #1083)."""

    def setUp(self):
        self.kenya = provision_organisation(name="Kenya Met", slug="kenya")
        self.uganda = provision_organisation(name="Uganda Met", slug="uganda")
        add_member(make_user("amina"), self.kenya, role=OrganisationMembership.Role.ADMIN)
        self.jane = make_user("jane", first_name="Jane", last_name="Doe")
        self.client.login(username="amina", password=PASSWORD)

    def add(self, email, role=OrganisationMembership.Role.MEMBER, **fields):
        return self.client.post(
            reverse("organisation_member_add"), {"email": email, "role": role, **fields}, headers=HOST
        )

    def create(self, email, username="jane2"):
        passphrase = "a-long-enough-passphrase"
        return self.add(email, create="1", username=username, password1=passphrase, password2=passphrase)

    def roles(self, user):
        return list(user.organisation_memberships.values_list("organisation__slug", "role"))

    def test_a_second_account_with_an_email_in_use_is_refused(self):
        response = self.create("Jane@Example.test")

        self.assertContains(response, "That email already has an account")
        self.assertFalse(get_user_model().objects.filter(username="jane2").exists())

    def test_an_existing_account_joins_with_the_chosen_role(self):
        add_member(self.jane, self.uganda)

        response = self.add("JANE@example.test", role=OrganisationMembership.Role.ADMIN)

        self.assertRedirects(response, reverse("organisation_members"), fetch_redirect_response=False)
        self.assertCountEqual(self.roles(self.jane), [("kenya", "admin"), ("uganda", "member")])
        self.client.login(username="jane", password=PASSWORD)
        self.assertEqual(self.client.get(reverse("wagtailadmin_home"), headers=HOST).status_code, 200)

    def test_someone_who_is_already_a_member_is_left_as_they_are(self):
        add_member(self.jane, self.kenya)

        response = self.add("jane@example.test", role=OrganisationMembership.Role.ADMIN)

        self.assertContains(response, "already a member")
        self.assertEqual(self.roles(self.jane), [("kenya", "member")])

    def test_an_email_with_no_account_asks_for_the_new_persons_details(self):
        response = self.add("new@example.test", role=OrganisationMembership.Role.ADMIN)

        self.assertContains(response, "No account has that email")
        self.assertContains(response, 'name="username"')
        self.assertContains(response, 'value="new@example.test"')
        self.assertContains(response, '<option value="admin" selected>')

    def test_part_of_an_email_finds_nobody(self):
        response = self.add("jane@example.tes")

        self.assertContains(response, "No account has that email")
        self.assertNotContains(response, "Doe")

    def test_an_account_that_is_not_active_is_neither_added_nor_described(self):
        self.jane.is_active = False
        self.jane.save()

        response = self.add("jane@example.test")

        self.assertContains(response, "Ask the instance admin")
        self.assertNotContains(response, "Doe")
        self.assertEqual(self.roles(self.jane), [])

    def test_a_plain_member_cannot_ask_whether_an_email_has_an_account(self):
        add_member(make_user("juma"), self.kenya)
        self.client.login(username="juma", password=PASSWORD)

        response = self.add("jane@example.test")

        self.assertRedirects(response, reverse("wagtailadmin_home"), fetch_redirect_response=False)
        self.assertEqual(self.roles(self.jane), [])
