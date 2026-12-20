"""Download grants at the gate, over HTTP (ADR 0057 §2).

Someone outside the owning organisation takes a restricted file only through a
grant: on the catalog, collection or variable above it, live, and with the item's
valid time inside its window when it has one. Each test is a request and what the
caller gets back; the grants are made the way a shell or the later admin makes
them, as rows.
"""

from datetime import timedelta

from django.utils import timezone

from georiva.core.models import Collection, Variable
from georiva.downloads.models import DownloadGrant, DownloadLog
from georiva.organisations.tests.factories import make_user

from .test_gate import ITEM_TIME, RESTRICTED, GateTestCase, build_asset, build_catalog, build_collection


def grant(user, node, **extra):
    """A grant to ``user`` on a catalog, collection or variable."""
    field = type(node).__name__.lower()
    return DownloadGrant.objects.create(user=user, **{field: node}, **extra)


class GrantTestCase(GateTestCase):
    @classmethod
    def setUpTestData(cls):
        super().setUpTestData()
        #: A Data user: an account with no membership anywhere.
        cls.partner = make_user("university-partner")


class GranteesDownloadTests(GrantTestCase):
    def test_a_grantee_of_a_private_open_collection_gets_the_file(self):
        # Its prefix is denied because it is private (#1038), so the gate is the only way to it.
        private = build_collection(self.catalog, "shared-draft", visibility=Collection.Visibility.PRIVATE)
        asset = build_asset(private, "draft", payload=b"draft rainfall")
        grant(self.partner, private)
        self.login(self.partner)
        self.assertServesFile(self.download(asset), b"draft rainfall")

    def test_a_collection_grantees_session_gets_the_file(self):
        grant(self.partner, self.restricted)
        self.login(self.partner)
        self.assertServesFile(self.download(self.restricted_asset), b"licensed rainfall")

    def test_a_collection_grantees_api_key_gets_the_file(self):
        grant(self.partner, self.restricted)
        self.assertServesFile(
            self.download(self.restricted_asset, key=self.key_for(self.partner)), b"licensed rainfall"
        )

    def test_a_catalog_grant_reaches_the_file(self):
        grant(self.partner, self.catalog)
        self.assertServesFile(
            self.download(self.restricted_asset, key=self.key_for(self.partner)), b"licensed rainfall"
        )

    def test_a_variable_grant_reaches_the_file(self):
        grant(self.partner, self.restricted_asset.variable)
        self.assertServesFile(
            self.download(self.restricted_asset, key=self.key_for(self.partner)), b"licensed rainfall"
        )

    def test_a_grantees_download_is_logged_under_their_name(self):
        grant(self.partner, self.restricted)
        self.login(self.partner)
        self.download(self.restricted_asset)
        (row,) = DownloadLog.objects.all()
        self.assertEqual(row.user, self.partner)

    def test_a_catalog_grant_covers_a_collection_and_variable_added_after_it(self):
        grant(self.partner, self.catalog)
        later = build_collection(self.catalog, "added-later", access=RESTRICTED)
        asset = build_asset(later, "radar", payload=b"later radar")
        self.assertServesFile(self.download(asset, key=self.key_for(self.partner)), b"later radar")

    def test_a_collection_grant_covers_a_variable_added_after_it(self):
        grant(self.partner, self.restricted)
        asset = build_asset(self.restricted, "humidity", payload=b"later humidity")
        self.assertServesFile(self.download(asset, key=self.key_for(self.partner)), b"later humidity")


class WhatAGrantDoesNotReachTests(GrantTestCase):
    def assertRefused(self, asset, status=403):
        response = self.download(asset, key=self.key_for(self.partner))
        self.assertEqual(response.status_code, status)
        self.assertFalse(DownloadLog.objects.exists())

    def test_someone_with_no_grant_is_refused(self):
        self.assertRefused(self.restricted_asset)

    def test_a_grant_to_someone_else_reaches_nothing(self):
        grant(make_user("someone-else"), self.restricted)
        self.assertRefused(self.restricted_asset)

    def test_a_variable_grant_does_not_reach_its_sibling(self):
        sibling = build_asset(self.restricted, "humidity")
        grant(self.partner, self.restricted_asset.variable)
        self.assertRefused(sibling)

    def test_a_collection_grant_does_not_reach_another_collection(self):
        other = build_asset(build_collection(self.catalog, "other-licensed", access=RESTRICTED), "radar")
        grant(self.partner, self.restricted)
        self.assertRefused(other)

    def test_an_expired_grant_is_refused(self):
        grant(self.partner, self.restricted, ends_at=timezone.now() - timedelta(minutes=1))
        self.assertRefused(self.restricted_asset)

    def test_a_grant_ending_later_still_passes(self):
        grant(self.partner, self.restricted, ends_at=timezone.now() + timedelta(days=1))
        response = self.download(self.restricted_asset, key=self.key_for(self.partner))
        self.assertEqual(response.status_code, 200)

    def test_a_grant_deleted_between_requests_is_refused_on_the_next(self):
        made = grant(self.partner, self.restricted)
        secret = self.key_for(self.partner)
        self.assertEqual(self.download(self.restricted_asset, key=secret).status_code, 200)

        made.delete()
        self.assertEqual(self.download(self.restricted_asset, key=secret).status_code, 403)

    def test_a_grant_from_another_organisation_gives_nothing_here(self):
        uganda_catalog = build_catalog(self.uganda, "uganda-forecast", access=RESTRICTED)
        grant(self.partner, uganda_catalog)
        self.assertRefused(self.restricted_asset)


class ValidTimeWindowTests(GrantTestCase):
    """The asset's item is valid at ``ITEM_TIME``; a window narrows which items pass."""

    def status_with_window(self, valid_from=None, valid_until=None):
        grant(self.partner, self.restricted, valid_from=valid_from, valid_until=valid_until)
        return self.download(self.restricted_asset, key=self.key_for(self.partner)).status_code

    def test_an_item_inside_the_window_is_allowed(self):
        hour = timedelta(hours=1)
        self.assertEqual(self.status_with_window(ITEM_TIME - hour, ITEM_TIME + hour), 200)

    def test_the_windows_ends_are_inside_it(self):
        self.assertEqual(self.status_with_window(ITEM_TIME, ITEM_TIME), 200)

    def test_an_item_before_the_window_is_refused(self):
        self.assertEqual(self.status_with_window(valid_from=ITEM_TIME + timedelta(days=1)), 403)

    def test_an_item_after_the_window_is_refused(self):
        self.assertEqual(self.status_with_window(valid_until=ITEM_TIME - timedelta(days=1)), 403)

    def test_an_open_ended_window_reaches_from_its_start(self):
        self.assertEqual(self.status_with_window(valid_from=ITEM_TIME - timedelta(days=1)), 200)


class VectorNeedsBothPartsTests(GrantTestCase):
    """A wind speed file is computed from u and v, so a holder needs both (ADR 0057 §1)."""

    @classmethod
    def setUpTestData(cls):
        super().setUpTestData()
        cls.wind = build_collection(cls.catalog, "wind", access=RESTRICTED)
        cls.u_asset = build_asset(cls.wind, "u10")
        cls.v_asset = build_asset(cls.wind, "v10")
        cls.speed_asset = build_asset(cls.wind, "wind-speed", payload=b"wind speed")
        for variable, source in ((cls.u_asset.variable, "u10"), (cls.v_asset.variable, "v10")):
            variable.sources = [("primary", {"source_name": source})]
            variable.save()
        speed = cls.speed_asset.variable
        speed.transform_type = Variable.TransformType.VECTOR_MAGNITUDE
        speed.sources = [("u_component", {"source_name": "u10"}), ("v_component", {"source_name": "v10"})]
        speed.save()

    def status(self):
        return self.download(self.speed_asset, key=self.key_for(self.partner)).status_code

    def test_a_grant_on_the_speed_alone_is_refused(self):
        grant(self.partner, self.speed_asset.variable)
        self.assertEqual(self.status(), 403)

    def test_the_speed_and_its_u_alone_are_refused(self):
        grant(self.partner, self.speed_asset.variable)
        grant(self.partner, self.u_asset.variable)
        self.assertEqual(self.status(), 403)

    def test_the_speed_with_its_u_and_v_passes(self):
        for asset in (self.speed_asset, self.u_asset, self.v_asset):
            grant(self.partner, asset.variable)
        self.assertEqual(self.status(), 200)

    def test_a_collection_grant_covers_all_three(self):
        grant(self.partner, self.wind)
        self.assertEqual(self.status(), 200)

    def test_a_member_needs_no_grant(self):
        self.login(self.member)
        self.assertEqual(self.download(self.speed_asset).status_code, 200)


class AnOpenVectorOverARestrictedPartTests(GrantTestCase):
    """An Open wind speed in an Open collection, computed from a Restricted u: it
    would hand out what u restricts, so it fails closed (ADR 0057 §1)."""

    @classmethod
    def setUpTestData(cls):
        super().setUpTestData()
        cls.breeze = build_collection(cls.catalog, "breeze")
        cls.u_asset = build_asset(cls.breeze, "u10", access=RESTRICTED)
        cls.v_asset = build_asset(cls.breeze, "v10")
        cls.speed_asset = build_asset(cls.breeze, "wind-speed", payload=b"wind speed")
        for variable, source in ((cls.u_asset.variable, "u10"), (cls.v_asset.variable, "v10")):
            variable.sources = [("primary", {"source_name": source})]
            variable.save()
        speed = cls.speed_asset.variable
        speed.transform_type = Variable.TransformType.VECTOR_MAGNITUDE
        speed.sources = [("u_component", {"source_name": "u10"}), ("v_component", {"source_name": "v10"})]
        speed.save()

    def test_its_link_is_the_gate(self):
        from georiva.downloads.access import download_gate_path

        self.assertEqual(self.speed_asset.url, download_gate_path(self.speed_asset))

    def test_an_anonymous_caller_is_refused(self):
        self.assertEqual(self.download(self.speed_asset).status_code, 401)

    def test_a_holder_of_u_and_v_gets_it(self):
        grant(self.partner, self.u_asset.variable)
        grant(self.partner, self.v_asset.variable)
        self.assertServesFile(self.download(self.speed_asset, key=self.key_for(self.partner)), b"wind speed")


class GrantIsOrgOwnedTests(GrantTestCase):
    """A grant belongs to the organisation that owns the node it names."""

    def test_its_organisation_is_its_nodes(self):
        for node in (self.catalog, self.restricted, self.restricted_asset.variable):
            with self.subTest(node=type(node).__name__):
                self.assertEqual(grant(self.partner, node).organisation, self.kenya)

    def test_it_names_exactly_one_node(self):
        from django.db import IntegrityError, transaction

        with self.assertRaises(IntegrityError), transaction.atomic():
            DownloadGrant.objects.create(user=self.partner, catalog=self.catalog, collection=self.restricted)
        with self.assertRaises((IntegrityError, ValueError)), transaction.atomic():
            DownloadGrant.objects.create(user=self.partner)
