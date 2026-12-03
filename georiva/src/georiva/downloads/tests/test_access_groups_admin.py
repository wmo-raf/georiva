"""Access groups on the Data access page, over HTTP (ADR 0057 §2, §9).

What an org admin, a member and another organisation's admin observe on the
Access groups tab, in the grant dialog and wherever grants are listed. Whether a
group works is proven the way that matters: its members download through the
gate, or are refused.
"""

from django.contrib.auth import get_user_model
from django.urls import reverse

from georiva.downloads.models import AccessGroup, DownloadGrant
from georiva.organisations.models import OrganisationMembership
from georiva.organisations.tests.factories import PASSWORD, add_member, grant_everything, make_user

from .test_access_groups import grant_to_group, group_of
from .test_data_access_page import ADMIN
from .test_granting import NEW_PERSON, GrantingTestCase


def ref(node):
    return f"{type(node).__name__.lower()}:{node.pk}"


class AccessGroupsTestCase(GrantingTestCase):
    @classmethod
    def setUpTestData(cls):
        super().setUpTestData()
        cls.researchers = group_of(cls.kenya, "University researchers", cls.partner)
        cls.uganda_group = group_of(cls.uganda, "Uganda partners")

    def group_url(self, name, group=None, *args):
        group = group or self.researchers
        return reverse(f"data_access_{name}", args=[group.pk, *args])

    def add_person(self, group=None, **data):
        return self.client.post(self.group_url("group_member_add", group), data)

    def as_uganda_admin(self):
        admin_of_both = make_user("uganda-and-kenya")
        add_member(admin_of_both, self.uganda, role=ADMIN)
        self.client.defaults["HTTP_HOST"] = "uganda.georiva.test"
        self.login(admin_of_both)


class AnAdminManagesGroupsTests(AccessGroupsTestCase):
    def setUp(self):
        super().setUp()
        self.login(self.admin)

    def test_the_tab_sits_between_data_users_and_all_grants(self):
        response = self.client.get(reverse("data_access_groups"))

        self.assertEqual(response.status_code, 200)
        labels = [str(tab["label"]) for tab in response.context["tabs"]]
        self.assertEqual(labels[1:4], ["Data users", "Access groups", "All grants"])
        self.assertContains(response, "University researchers")
        self.assertNotContains(response, "Uganda partners")

    def test_an_admin_creates_a_group(self):
        response = self.client.post(reverse("data_access_group_add"), {"name": "Partner agencies"})

        group = AccessGroup.objects.get(name="Partner agencies")
        self.assertEqual(group.organisation, self.kenya)
        self.assertRedirects(response, self.group_url("group", group), fetch_redirect_response=False)

    def test_a_name_already_used_here_is_refused(self):
        response = self.client.post(reverse("data_access_group_add"), {"name": "University researchers"})

        self.assertEqual(response.status_code, 200)
        self.assertEqual(AccessGroup.objects.filter(organisation=self.kenya).count(), 1)

    def test_a_name_another_organisation_uses_is_free_here(self):
        self.client.post(reverse("data_access_group_add"), {"name": "Uganda partners"})

        self.assertTrue(AccessGroup.objects.filter(organisation=self.kenya, name="Uganda partners").exists())

    def test_an_admin_renames_a_group(self):
        response = self.client.post(self.group_url("group_edit"), {"name": "Researchers"})

        self.assertRedirects(response, self.group_url("group"), fetch_redirect_response=False)
        self.researchers.refresh_from_db()
        self.assertEqual(self.researchers.name, "Researchers")

    def test_the_group_page_lists_its_people_and_its_grants(self):
        grant_to_group(self.researchers, self.licensed)

        response = self.client.get(self.group_url("group"))

        self.assertContains(response, self.partner.email)
        self.assertContains(response, f"?node={ref(self.licensed)}")

    def test_adding_a_person_by_exact_email_lets_them_download_what_the_group_holds(self):
        grant_to_group(self.researchers, self.licensed)
        colleague = make_user("colleague")
        self.assertFalse(self.downloads(colleague, self.rainfall_asset))
        self.login(self.admin)

        response = self.add_person(email=colleague.email.upper())

        self.assertRedirects(response, self.group_url("group"), fetch_redirect_response=False)
        self.assertTrue(self.downloads(colleague, self.rainfall_asset))

    def test_an_email_with_no_account_adds_nobody_and_says_so(self):
        response = self.add_person(email="nobody@example.test")

        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "No account has that email")
        self.assertEqual(self.researchers.members.count(), 1)

    def test_a_new_data_user_is_created_and_added_in_one_step(self):
        grant_to_group(self.researchers, self.licensed)

        self.add_person(**NEW_PERSON)

        person = get_user_model().objects.get(email__iexact=NEW_PERSON["email"])
        self.assertIn(person, self.researchers.members.all())
        self.assertFalse(OrganisationMembership.objects.filter(user=person).exists())
        self.assertTrue(self.downloads(person, self.rainfall_asset))

    def test_a_member_of_this_organisation_is_not_added(self):
        response = self.add_person(email=self.member.email)

        self.assertEqual(response.status_code, 200)
        self.assertNotIn(self.member, self.researchers.members.all())

    def test_removing_a_person_stops_their_next_download(self):
        grant_to_group(self.researchers, self.licensed)
        self.assertTrue(self.downloads(self.partner, self.rainfall_asset))
        self.login(self.admin)

        response = self.client.post(self.group_url("group_member_remove", None, self.partner.pk))

        self.assertRedirects(response, self.group_url("group"), fetch_redirect_response=False)
        self.assertFalse(self.downloads(self.partner, self.rainfall_asset))

    def test_deleting_a_group_ends_its_grants(self):
        grant_to_group(self.researchers, self.licensed)

        confirm = self.client.get(self.group_url("group_delete"))
        response = self.client.post(self.group_url("group_delete"))

        self.assertContains(confirm, "1 grant")
        self.assertRedirects(response, reverse("data_access_groups"), fetch_redirect_response=False)
        self.assertFalse(AccessGroup.objects.filter(pk=self.researchers.pk).exists())
        self.assertFalse(DownloadGrant.objects.exists())
        self.assertFalse(self.downloads(self.partner, self.rainfall_asset))

    def test_a_group_member_who_belongs_nowhere_is_a_data_user_here(self):
        response = self.client.get(reverse("data_access_users"))

        self.assertIn(self.partner, {entry["user"] for entry in response.context["people"]})


class AMemberSeesGroupsReadOnlyTests(AccessGroupsTestCase):
    def setUp(self):
        super().setUp()
        self.login(self.member)

    def test_a_member_sees_the_groups_and_their_people_without_controls(self):
        listing = self.client.get(reverse("data_access_groups"))
        page = self.client.get(self.group_url("group"))

        self.assertContains(listing, "University researchers")
        self.assertNotContains(listing, reverse("data_access_group_add"))
        self.assertContains(page, self.partner.email)
        self.assertNotContains(page, self.group_url("group_member_add"))
        self.assertNotContains(page, self.group_url("group_delete"))

    def test_a_member_may_not_change_anything(self):
        attempts = [
            (reverse("data_access_group_add"), {"name": "Mine"}),
            (self.group_url("group_edit"), {"name": "Renamed"}),
            (self.group_url("group_member_add"), {"email": self.uganda_admin.email}),
            (self.group_url("group_member_remove", None, self.partner.pk), {}),
            (self.group_url("group_delete"), {}),
        ]
        for url, data in attempts:
            with self.subTest(url=url):
                self.assertEqual(self.client.post(url, data).status_code, 403)
        self.researchers.refresh_from_db()
        self.assertEqual(self.researchers.name, "University researchers")
        self.assertEqual(list(self.researchers.members.all()), [self.partner])
        self.assertEqual(AccessGroup.objects.filter(organisation=self.kenya).count(), 1)


class AnotherOrganisationSeesNothingTests(AccessGroupsTestCase):
    def setUp(self):
        super().setUp()
        self.as_uganda_admin()

    def test_the_listing_holds_only_its_own_groups(self):
        response = self.client.get(reverse("data_access_groups"))

        self.assertContains(response, "Uganda partners")
        self.assertNotContains(response, "University researchers")

    def test_this_organisations_group_is_not_found(self):
        for name in ("group", "group_edit", "group_delete", "group_member_add"):
            with self.subTest(view=name):
                self.assertEqual(self.client.get(self.group_url(name)).status_code, 404)
        self.assertEqual(self.client.post(self.group_url("group_delete")).status_code, 404)
        self.assertEqual(
            self.client.post(self.group_url("group_member_remove", None, self.partner.pk)).status_code, 404
        )
        self.assertTrue(AccessGroup.objects.filter(pk=self.researchers.pk).exists())


class GrantingToAGroupTests(AccessGroupsTestCase):
    def setUp(self):
        super().setUp()
        self.login(self.admin)

    def grant_group(self, group, *nodes, **fields):
        data = {"nodes": [ref(n) for n in nodes], "group": group.pk, **fields}
        return self.client.post(reverse("data_access_grant"), data)

    def test_the_dialog_offers_this_organisations_groups(self):
        response = self.client.get(reverse("data_access"))

        self.assertContains(response, 'name="grantee"')
        self.assertContains(response, "University researchers")
        self.assertNotContains(response, "Uganda partners")

    def test_granting_to_a_group_lets_its_members_download(self):
        response = self.grant_group(self.researchers, self.licensed)

        self.assertEqual(response.status_code, 200, response.content)
        self.assertEqual(response.json()["group"], "University researchers")
        self.assertEqual(DownloadGrant.objects.get().group, self.researchers)
        self.assertTrue(self.downloads(self.partner, self.rainfall_asset))

    def test_another_organisations_group_is_refused_and_nothing_is_granted(self):
        response = self.grant_group(self.uganda_group, self.licensed)

        self.assertEqual(response.status_code, 400)
        self.assertFalse(DownloadGrant.objects.exists())

    def test_naming_both_a_person_and_a_group_is_refused(self):
        response = self.grant_group(self.researchers, self.licensed, email=self.partner.email)

        self.assertEqual(response.status_code, 400)
        self.assertFalse(DownloadGrant.objects.exists())

    def test_a_member_may_not_grant_to_a_group(self):
        self.login(self.member)

        self.assertEqual(self.grant_group(self.researchers, self.licensed).status_code, 403)
        self.assertFalse(DownloadGrant.objects.exists())


class GroupGrantsAreListedNamingTheGroupTests(AccessGroupsTestCase):
    @classmethod
    def setUpTestData(cls):
        super().setUpTestData()
        cls.grant = grant_to_group(cls.researchers, cls.licensed)

    def test_the_detail_pane_names_the_group(self):
        self.login(self.member)

        response = self.client.get(reverse("data_access_variable", args=[self.rainfall.pk]))

        self.assertIn(self.grant, [row.grant for row in response.context["grants"]])
        self.assertContains(response, "University researchers")
        self.assertContains(response, self.group_url("group"))

    def test_the_all_grants_tab_names_the_group(self):
        self.login(self.member)

        response = self.client.get(reverse("data_access_grants"))

        self.assertContains(response, "University researchers")

    def test_a_data_users_page_shows_what_they_hold_through_a_group(self):
        self.login(self.member)

        response = self.client.get(reverse("data_access_user", args=[self.partner.pk]))

        self.assertIn(self.grant, [row.grant for row in response.context["grants"]])
        self.assertContains(response, "University researchers")

    def test_the_access_tab_names_the_group(self):
        grant_everything(self.admin)
        self.login(self.admin)

        response = self.client.get(reverse("collection:edit", args=[self.licensed.pk]))

        self.assertContains(response, "University researchers")

    def test_my_grants_on_the_account_page_name_the_group(self):
        self.client.login(username=self.partner.username, password=PASSWORD)

        response = self.client.get(reverse("account:home"))

        self.assertContains(response, "University researchers")
        self.assertContains(response, "licensed")
