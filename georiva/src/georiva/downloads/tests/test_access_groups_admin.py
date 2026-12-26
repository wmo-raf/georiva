"""Access groups on the Download access page, over HTTP (ADR 0057 §2, §9).

What an org admin, a member and another organisation's admin observe on the
Access groups tab, in the grant dialog and wherever grants are listed. Whether a
group works is proven the way that matters: its members download through the
gate, or are refused.
"""

from datetime import timedelta

from django.urls import reverse
from django.utils import timezone

from georiva.downloads.models import AccessGroup, DownloadGrant
from georiva.organisations.tests.factories import PASSWORD, add_member, make_user

from .test_access_groups import grant_to_group, group_of
from .test_data_access_page import ADMIN
from .test_granting import GrantingTestCase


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

    def set_groups(self, person, *groups):
        return self.client.post(
            reverse("data_access_user_groups", args=[person.pk]), {"groups": [g.pk for g in groups]}
        )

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

    def test_the_group_page_only_lists_its_people_linking_to_their_pages(self):
        response = self.client.get(self.group_url("group"))

        self.assertContains(response, reverse("data_access_user", args=[self.partner.pk]))
        self.assertNotContains(response, 'type="email"')
        self.assertNotContains(response, "Remove")

    def test_a_persons_page_offers_every_group_ticked_where_they_are_in_it(self):
        other = AccessGroup.objects.create(organisation=self.kenya, name="Partner agencies")

        response = self.client.get(reverse("data_access_user", args=[self.partner.pk]))

        self.assertContains(response, f'value="{self.researchers.pk}" checked')
        self.assertContains(response, f'value="{other.pk}"')
        self.assertNotContains(response, f'value="{other.pk}" checked')
        self.assertNotContains(response, "Uganda partners")

    def test_ticking_a_group_on_their_page_lets_them_download_what_it_holds(self):
        agencies = AccessGroup.objects.create(organisation=self.kenya, name="Partner agencies")
        grant_to_group(agencies, self.licensed)
        self.assertFalse(self.downloads(self.partner, self.rainfall_asset))
        self.login(self.admin)

        response = self.set_groups(self.partner, self.researchers, agencies)

        self.assertRedirects(
            response, reverse("data_access_user", args=[self.partner.pk]), fetch_redirect_response=False
        )
        self.assertTrue(self.downloads(self.partner, self.rainfall_asset))

    def test_unticking_a_group_stops_their_next_download(self):
        grant_to_group(self.researchers, self.licensed)
        self.assertTrue(self.downloads(self.partner, self.rainfall_asset))
        self.login(self.admin)

        self.set_groups(self.partner)

        self.assertFalse(self.downloads(self.partner, self.rainfall_asset))

    def test_another_organisations_group_cannot_be_ticked(self):
        response = self.set_groups(self.partner, self.researchers, self.uganda_group)

        self.assertEqual(response.status_code, 400)
        self.assertEqual(list(self.uganda_group.members.all()), [])
        self.assertEqual(list(self.researchers.members.all()), [self.partner])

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


class ADataUserWhoBecameAMemberTests(AccessGroupsTestCase):
    """Their groups and grants wait behind the membership, so an admin can still see and end them (#1083)."""

    def setUp(self):
        super().setUp()
        self.membership = add_member(self.partner, self.kenya)
        self.login(self.admin)
        self.page = reverse("data_access_user", args=[self.partner.pk])

    def test_the_link_on_the_group_page_opens_their_page(self):
        self.assertContains(self.client.get(self.group_url("group")), self.page)

        response = self.client.get(self.page)

        self.assertContains(response, f'value="{self.researchers.pk}" checked')
        self.assertContains(response, "is a member of this organisation")

    def test_taken_out_of_the_group_they_hold_nothing_once_the_membership_ends(self):
        grant_to_group(self.researchers, self.licensed)

        response = self.set_groups(self.partner)

        self.assertRedirects(response, reverse("data_access_users"))
        self.membership.delete()
        self.assertFalse(self.downloads(self.partner, self.rainfall_asset))

    def test_their_own_grant_can_be_seen_and_revoked(self):
        AccessGroup.objects.all().delete()
        grant = DownloadGrant.objects.create(user=self.partner, collection=self.licensed)

        self.assertContains(self.client.get(self.page), reverse("data_access_revoke", args=[grant.pk]))

    def test_one_in_no_group_is_not_told_to_create_groups_that_exist(self):
        self.researchers.memberships.all().delete()
        DownloadGrant.objects.create(user=self.partner, collection=self.licensed)

        response = self.client.get(self.page)

        self.assertNotContains(response, "This organisation has no access groups yet.")
        self.assertContains(response, "In none of this organisation's access groups.", html=True)

    def removal(self):
        """The page an org admin confirms the removal on."""
        return self.client.get(reverse("organisation_member_remove", args=[self.membership.pk]))

    def test_removing_them_says_what_applies_again(self):
        grant_to_group(self.researchers, self.licensed)
        DownloadGrant.objects.create(user=self.partner, variable=self.rainfall)

        response = self.removal()

        self.assertContains(response, "apply again")
        through = f"<li>{self.licensed.name} (collection), through {self.researchers.name}</li>"
        self.assertContains(response, through, html=True)
        self.assertContains(response, f"<li>{self.rainfall.name} (variable)</li>", html=True)
        self.assertContains(response, self.page)

    def test_a_group_with_no_grant_is_named_when_they_are_removed(self):
        # What it is granted later would be theirs.
        self.assertContains(self.removal(), f"In access groups: {self.researchers.name}")

    def test_removing_someone_with_nothing_waiting_says_nothing_of_it(self):
        self.researchers.memberships.all().delete()
        DownloadGrant.objects.create(
            user=self.partner, collection=self.licensed, ends_at=timezone.now() - timedelta(days=1)
        )

        self.assertNotContains(self.removal(), "apply again")

    def test_the_instance_admins_delete_page_says_it_too(self):
        DownloadGrant.objects.create(user=self.partner, collection=self.licensed)
        self.login(make_user("root", superuser=True))

        response = self.client.get(reverse("organisation_membership:delete", args=[self.membership.pk]))

        self.assertContains(response, "apply again")
        self.assertContains(response, f"{self.licensed.name} (collection)")

    def test_the_instance_admin_is_not_listed_as_a_data_user(self):
        root = make_user("root", superuser=True)
        root.email = "root@georiva.example"
        root.save()
        DownloadGrant.objects.create(user=root, collection=self.licensed)

        response = self.client.get(reverse("data_access_users"))

        self.assertNotContains(response, reverse("data_access_user", args=[root.pk]))

    def test_the_instance_admin_is_not_put_in_a_group_either(self):
        # They download everything too, though they hold no membership.
        root = make_user("root", superuser=True)
        DownloadGrant.objects.create(user=root, collection=self.licensed)

        self.assertEqual(self.set_groups(root, self.researchers).status_code, 400)

    def test_a_member_is_not_put_in_another_group(self):
        agencies = AccessGroup.objects.create(organisation=self.kenya, name="Partner agencies")

        self.assertNotContains(self.client.get(self.page), "Partner agencies")
        self.assertEqual(self.set_groups(self.partner, self.researchers, agencies).status_code, 400)
        self.assertFalse(agencies.members.exists())

    def test_they_are_not_listed_as_a_data_user(self):
        response = self.client.get(reverse("data_access_users"))

        self.assertNotIn(self.partner, {entry["user"] for entry in response.context["people"]})

    def test_their_keys_and_password_stay_their_own(self):
        response = self.client.get(self.page)

        self.assertIsNone(response.context["keys"])
        self.assertFalse(response.context["may_reset_password"])
        password = self.client.post(reverse("data_access_user_password", args=[self.partner.pk]))
        self.assertEqual(password.status_code, 403)

    def test_a_member_who_holds_nothing_here_has_no_such_page(self):
        self.assertEqual(self.client.get(reverse("data_access_user", args=[self.member.pk])).status_code, 404)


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
        self.assertNotContains(page, self.group_url("group_delete"))
        person = self.client.get(reverse("data_access_user", args=[self.partner.pk]))
        self.assertContains(person, "University researchers")
        self.assertNotContains(person, reverse("data_access_user_groups", args=[self.partner.pk]))

    def test_a_member_may_not_change_anything(self):
        attempts = [
            (reverse("data_access_group_add"), {"name": "Mine"}),
            (self.group_url("group_edit"), {"name": "Renamed"}),
            (reverse("data_access_user_groups", args=[self.partner.pk]), {"groups": []}),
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
        for name in ("group", "group_edit", "group_delete"):
            with self.subTest(view=name):
                self.assertEqual(self.client.get(self.group_url(name)).status_code, 404)
        self.assertEqual(self.client.post(self.group_url("group_delete")).status_code, 404)
        self.assertEqual(self.set_groups(self.partner, self.uganda_group).status_code, 404)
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

    def test_my_grants_on_the_account_page_name_the_group(self):
        self.client.login(username=self.partner.username, password=PASSWORD)

        response = self.client.get(reverse("account:home"))

        self.assertContains(response, "University researchers")
        self.assertContains(response, "licensed")
