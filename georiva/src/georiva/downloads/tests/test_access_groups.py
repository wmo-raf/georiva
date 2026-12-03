"""Access groups at the gate and in visibility (ADR 0057 §2).

An organisation grants to an Access group as one: whoever is in the group holds
the grant, and adding or removing someone changes their access everywhere the
group is granted, on their next request. Each test is a request and what the
caller gets back.
"""

from django.urls import reverse

from georiva.downloads.models import AccessGroup, DownloadGrant
from georiva.organisations.tests.factories import make_user
from georiva.organisations.tests.test_private_visibility import PRIVATE_SLUG

from .test_gate import RESTRICTED, build_catalog
from .test_grant_visibility import GrantVisibilityTestCase
from .test_grants import GrantTestCase


def group_of(organisation, name, *people):
    group = AccessGroup.objects.create(organisation=organisation, name=name)
    group.members.add(*people)
    return group


def grant_to_group(group, node, **extra):
    field = type(node).__name__.lower()
    return DownloadGrant.objects.create(group=group, **{field: node}, **extra)


class GroupGrantAtTheGateTests(GrantTestCase):
    @classmethod
    def setUpTestData(cls):
        super().setUpTestData()
        cls.researchers = group_of(cls.kenya, "University researchers", cls.partner)

    def status(self, user, asset=None):
        return self.download(asset or self.restricted_asset, key=self.key_for(user)).status_code

    def test_a_group_member_passes_through_a_group_grant(self):
        grant_to_group(self.researchers, self.restricted)
        self.assertServesFile(
            self.download(self.restricted_asset, key=self.key_for(self.partner)), b"licensed rainfall"
        )

    def test_someone_outside_the_group_is_refused(self):
        grant_to_group(self.researchers, self.restricted)
        self.assertEqual(self.status(make_user("not-in-the-group")), 403)

    def test_someone_added_later_passes_on_their_next_request(self):
        grant_to_group(self.researchers, self.catalog)
        newcomer = make_user("newcomer")
        secret = self.key_for(newcomer)
        self.assertEqual(self.download(self.restricted_asset, key=secret).status_code, 403)

        self.researchers.members.add(newcomer)

        self.assertEqual(self.download(self.restricted_asset, key=secret).status_code, 200)

    def test_someone_removed_from_the_group_is_refused_on_the_next_request(self):
        grant_to_group(self.researchers, self.restricted)
        secret = self.key_for(self.partner)
        self.assertEqual(self.download(self.restricted_asset, key=secret).status_code, 200)

        self.researchers.members.remove(self.partner)

        self.assertEqual(self.download(self.restricted_asset, key=secret).status_code, 403)

    def test_deleting_the_group_ends_its_grants(self):
        grant_to_group(self.researchers, self.restricted)
        secret = self.key_for(self.partner)
        self.assertEqual(self.download(self.restricted_asset, key=secret).status_code, 200)

        self.researchers.delete()

        self.assertEqual(self.download(self.restricted_asset, key=secret).status_code, 403)
        self.assertFalse(DownloadGrant.objects.exists())

    def test_a_group_grant_and_a_personal_grant_together_still_pass(self):
        grant_to_group(self.researchers, self.restricted)
        DownloadGrant.objects.create(user=self.partner, collection=self.restricted)
        self.assertEqual(self.status(self.partner), 200)

    def test_a_group_of_another_organisation_gives_nothing_here(self):
        uganda_group = group_of(self.uganda, "Uganda partners", self.partner)
        grant_to_group(uganda_group, build_catalog(self.uganda, "uganda-forecast", access=RESTRICTED))
        self.assertEqual(self.status(self.partner), 403)

    def test_another_organisations_group_cannot_be_granted_this_organisations_data(self):
        uganda_group = group_of(self.uganda, "Uganda partners", self.partner)
        with self.assertRaises(ValueError):
            grant_to_group(uganda_group, self.restricted)
        self.assertEqual(self.status(self.partner), 403)


class GroupGrantVisibilityTests(GrantVisibilityTestCase):
    def setUp(self):
        super().setUp()
        self.group = group_of(self.kenya, "Researchers", self.partner)
        grant_to_group(self.group, self.private["collection"])
        self.login(self.partner)

    def test_a_group_member_sees_the_private_collection_the_group_is_granted(self):
        self.assertEqual(self.stac_detail_status(PRIVATE_SLUG), 200)
        self.assertEqual(self.tile_status(PRIVATE_SLUG), 204)

    def test_someone_removed_from_the_group_no_longer_sees_it(self):
        self.group.members.remove(self.partner)
        self.assertEqual(self.stac_detail_status(PRIVATE_SLUG), 404)
        self.assertEqual(self.tile_status(PRIVATE_SLUG), 403)

    def test_deleting_the_group_hides_it(self):
        self.group.delete()
        self.assertEqual(self.stac_detail_status(PRIVATE_SLUG), 404)

    def test_the_group_grant_does_not_show_the_other_private_collection(self):
        response = self.client.get(reverse("stac:collection-list", args=["forecast"]))
        ids = {c["id"].split("/")[0] for c in response.json()["collections"]}
        self.assertNotIn("other-private", ids)
