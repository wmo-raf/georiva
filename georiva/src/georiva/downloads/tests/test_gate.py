"""The Download gate over HTTP (ADR 0057 §1, §5, §7).

Every assertion here is what a caller observes: a status, a redirect, the file's
bytes, a download log row. Which node a setting was read from, and how, is the
resolver's business; it is proven here by what the gate answers for each shape of
inheritance, never by asking the resolver.

Under the suite's local storage backend an allowed download is the file's bytes.
The S3 case, a short-lived presigned redirect, is driven with the bucket mocked.
"""

from datetime import UTC, datetime
from unittest.mock import MagicMock, PropertyMock, patch
from urllib.parse import parse_qs, urlparse

from django.core.files.base import ContentFile
from django.test import TestCase, override_settings

from georiva.accounts.models import ApiKey
from georiva.core.models import Asset, Catalog, Collection, DownloadAccess, Item, Unit, Variable
from georiva.core.storage.manager import Bucket, storage
from georiva.downloads.access import download_gate_path
from georiva.downloads.models import DownloadLog
from georiva.organisations.provisioning import provision_organisation
from georiva.organisations.tests.factories import PASSWORD, add_member, make_user

OPEN = DownloadAccess.OPEN
RESTRICTED = DownloadAccess.RESTRICTED
ITEM_TIME = datetime(2026, 3, 1, 12, tzinfo=UTC)


def build_catalog(organisation, slug="forecast", *, access=None):
    return Catalog.objects.create(
        organisation=organisation,
        name=f"{organisation.name} {slug}",
        slug=slug,
        file_format=Catalog.FileFormat.GEOTIFF,
        download_access=access,
    )


def build_collection(catalog, slug, *, access=None, visibility=Collection.Visibility.PUBLIC, **extra):
    return Collection.objects.create(
        catalog=catalog,
        name=slug,
        slug=slug,
        visibility=visibility,
        download_access=access,
        **extra,
    )


def build_asset(collection, variable_slug, *, access=None, payload=None):
    """A variable of ``collection`` with one item's COG, written to the assets bucket."""
    unit, _ = Unit.objects.get_or_create(name="Celsius", symbol="C")
    variable = Variable.objects.create(
        collection=collection,
        name=variable_slug,
        slug=variable_slug,
        source_unit=unit,
        unit=unit,
        download_access=access,
    )
    item, _ = Item.objects.get_or_create(collection=collection, time=ITEM_TIME)
    catalog = collection.catalog
    key = f"{catalog.organisation.slug}/{catalog.slug}/{collection.slug}/{variable_slug}/2026/03/01/file.tif"
    storage.assets.save(key, ContentFile(payload or f"bytes of {variable_slug}".encode()))
    return Asset.objects.create(item=item, variable=variable, href=key, format=Asset.Format.COG)


@override_settings(GEORIVA_BASE_DOMAIN="georiva.test", ALLOWED_HOSTS=["*"])
class GateTestCase(TestCase):
    """Kenya runs a Restricted collection and an Open one; Uganda is somewhere else."""

    @classmethod
    def setUpTestData(cls):
        cls.kenya = provision_organisation(name="Kenya Met", slug="kenya")
        cls.kenya.contact_email = "data@kenya-met.example"
        cls.kenya.save()
        cls.uganda = provision_organisation(name="Uganda Met", slug="uganda")

        cls.catalog = build_catalog(cls.kenya)
        cls.restricted = build_collection(cls.catalog, "licensed", access=RESTRICTED)
        cls.restricted_asset = build_asset(cls.restricted, "rainfall", payload=b"licensed rainfall")
        cls.open = build_collection(cls.catalog, "open-data")
        cls.open_asset = build_asset(cls.open, "temperature", payload=b"open temperature")

        cls.member = make_user("kenya-member")
        add_member(cls.member, cls.kenya)
        cls.outsider = make_user("uganda-member")
        add_member(cls.outsider, cls.uganda)

    def setUp(self):
        self.client.defaults["HTTP_HOST"] = "kenya.georiva.test"

    def login(self, user):
        self.client.login(username=user.username, password=PASSWORD)

    def key_for(self, user):
        _, secret = ApiKey.objects.mint(user=user, name="script")
        return secret

    def download(self, asset, *, key=None, browser=False):
        headers = {}
        if key:
            headers["HTTP_AUTHORIZATION"] = f"Bearer {key}"
        if browser:
            headers["HTTP_ACCEPT"] = "text/html,application/xhtml+xml,*/*;q=0.8"
        return self.client.get(download_gate_path(asset), **headers)

    def assertServesFile(self, response, payload):
        self.assertEqual(response.status_code, 200)
        self.assertEqual(b"".join(response.streaming_content), payload)


class MembersDownloadRestrictedFilesTests(GateTestCase):
    def test_a_members_session_gets_the_file(self):
        self.login(self.member)
        self.assertServesFile(self.download(self.restricted_asset), b"licensed rainfall")

    def test_a_member_accepting_only_html_gets_the_file(self):
        self.login(self.member)
        response = self.client.get(download_gate_path(self.restricted_asset), HTTP_ACCEPT="text/html")
        self.assertServesFile(response, b"licensed rainfall")

    def test_a_members_api_key_gets_the_file(self):
        self.assertServesFile(self.download(self.restricted_asset, key=self.key_for(self.member)), b"licensed rainfall")

    def test_a_members_key_in_the_x_api_key_header_gets_the_file_and_is_recorded(self):
        # What GDAL and QGIS send: the header storage ignores after the redirect (#1005).
        secret = self.key_for(self.member)
        response = self.client.get(download_gate_path(self.restricted_asset), HTTP_X_API_KEY=secret)

        self.assertServesFile(response, b"licensed rainfall")
        self.assertEqual(DownloadLog.objects.get().api_key, ApiKey.objects.resolve(secret))

    def test_an_allowed_download_writes_one_log_row(self):
        self.login(self.member)
        self.download(self.restricted_asset)

        (row,) = DownloadLog.objects.all()
        self.assertEqual(row.user, self.member)
        self.assertIsNone(row.api_key)
        self.assertEqual(row.asset, self.restricted_asset)
        self.assertEqual(row.organisation, self.kenya)
        self.assertEqual(
            (row.catalog_slug, row.collection_slug, row.variable_slug, row.key),
            ("forecast", "licensed", "rainfall", self.restricted_asset.href),
        )

    def test_a_download_by_key_records_the_key(self):
        secret = self.key_for(self.member)
        self.download(self.restricted_asset, key=secret)

        (row,) = DownloadLog.objects.all()
        self.assertEqual(row.api_key, ApiKey.objects.resolve(secret))

    def test_the_gate_is_never_cached(self):
        self.login(self.member)
        response = self.download(self.restricted_asset)
        self.assertIn("no-store", response["Cache-Control"])


class RefusalsTests(GateTestCase):
    def assertRefusedWithoutLog(self, response, status):
        self.assertEqual(response.status_code, status)
        self.assertFalse(DownloadLog.objects.exists())

    def test_an_api_client_with_no_key_is_told_who_are_you(self):
        response = self.download(self.restricted_asset)
        self.assertRefusedWithoutLog(response, 401)
        self.assertEqual(response["Content-Type"], "application/json")
        self.assertIn("Bearer", response["WWW-Authenticate"])

    def test_a_bad_key_is_401(self):
        response = self.download(self.restricted_asset, key="grv_not-a-key")
        self.assertRefusedWithoutLog(response, 401)
        self.assertEqual(response["Content-Type"], "application/json")

    def test_a_non_members_key_is_403(self):
        response = self.download(self.restricted_asset, key=self.key_for(self.outsider))
        self.assertRefusedWithoutLog(response, 403)
        self.assertEqual(response["Content-Type"], "application/json")

    def test_an_anonymous_browser_is_sent_to_sign_in_and_back(self):
        path = download_gate_path(self.restricted_asset)
        response = self.download(self.restricted_asset, browser=True)

        self.assertRefusedWithoutLog(response, 302)
        target = urlparse(response["Location"])
        self.assertEqual(target.path, "/account/login/")
        self.assertEqual(parse_qs(target.query)["next"], [path])

    def test_a_client_accepting_only_html_is_sent_to_sign_in_not_refused_as_406(self):
        response = self.client.get(download_gate_path(self.restricted_asset), HTTP_ACCEPT="text/html")

        self.assertRefusedWithoutLog(response, 302)
        self.assertEqual(urlparse(response["Location"]).path, "/account/login/")

    def test_a_signed_in_non_member_browser_is_shown_whom_to_ask(self):
        self.login(self.outsider)
        response = self.download(self.restricted_asset, browser=True)

        self.assertRefusedWithoutLog(response, 403)
        self.assertContains(response, "Kenya Met", status_code=403)
        self.assertContains(response, "data@kenya-met.example", status_code=403)

    def test_a_signed_in_non_member_api_client_is_403_json(self):
        self.login(self.outsider)
        response = self.download(self.restricted_asset)
        self.assertRefusedWithoutLog(response, 403)
        self.assertEqual(response["Content-Type"], "application/json")


class OpenFilesThroughTheGateTests(GateTestCase):
    """The gate answers for Open assets too, so a link built before a node was
    restricted, or after it was opened again, keeps working."""

    def test_anyone_who_can_see_an_open_asset_gets_it(self):
        self.assertServesFile(self.download(self.open_asset), b"open temperature")

    def test_an_anonymous_open_download_is_logged_without_a_user(self):
        self.download(self.open_asset)
        (row,) = DownloadLog.objects.all()
        self.assertIsNone(row.user)


class VisibilityComesFirstTests(GateTestCase):
    """A caller who cannot see the collection is told it does not exist."""

    @classmethod
    def setUpTestData(cls):
        super().setUpTestData()
        cls.private = build_collection(cls.catalog, "unpublished", visibility=Collection.Visibility.PRIVATE)
        cls.private_asset = build_asset(cls.private, "radar")

    def test_a_private_collection_is_not_found_anonymously(self):
        self.assertEqual(self.download(self.private_asset).status_code, 404)

    def test_a_private_collection_is_not_found_to_another_organisations_key(self):
        self.assertEqual(self.download(self.private_asset, key=self.key_for(self.outsider)).status_code, 404)

    def test_a_private_collection_is_served_to_a_member(self):
        self.login(self.member)
        self.assertEqual(self.download(self.private_asset).status_code, 200)

    def test_another_organisations_host_does_not_answer(self):
        self.login(self.member)
        self.client.defaults["HTTP_HOST"] = "uganda.georiva.test"
        self.assertEqual(self.download(self.restricted_asset).status_code, 404)

    def test_a_404_writes_no_log_row(self):
        self.download(self.private_asset)
        self.assertFalse(DownloadLog.objects.exists())


class InheritanceTests(GateTestCase):
    """Catalog → collection → variable; the most specific setting wins either way."""

    def assertAnonymousGets(self, asset, status):
        self.assertEqual(self.download(asset).status_code, status)

    def test_a_restricted_catalog_restricts_a_collection_that_says_nothing(self):
        catalog = build_catalog(self.kenya, "reanalysis", access=RESTRICTED)
        asset = build_asset(build_collection(catalog, "era"), "t2m")
        self.assertAnonymousGets(asset, 401)

    def test_a_collection_can_open_what_its_catalog_restricts(self):
        catalog = build_catalog(self.kenya, "reanalysis", access=RESTRICTED)
        asset = build_asset(build_collection(catalog, "era", access=OPEN), "t2m")
        self.assertAnonymousGets(asset, 200)

    def test_an_open_variable_in_a_restricted_collection_is_open(self):
        asset = build_asset(self.restricted, "teaser", access=OPEN)
        self.assertAnonymousGets(asset, 200)

    def test_a_restricted_variable_in_an_open_collection_is_restricted(self):
        asset = build_asset(self.open, "sensitive", access=RESTRICTED)
        self.assertAnonymousGets(asset, 401)

    def test_a_variable_that_says_nothing_follows_a_restricted_collection(self):
        self.assertAnonymousGets(self.restricted_asset, 401)

    def test_a_derived_variable_does_not_inherit_from_its_inputs(self):
        """A product computed from restricted data is governed by where it sits."""
        derived = build_collection(self.catalog, "rainfall-climatology", derived_by_recipe="climatology")
        asset = build_asset(derived, "rainfall-mean")
        self.assertAnonymousGets(asset, 200)


class PresignedRedirectTests(GateTestCase):
    """On S3 the gate hands out a short-lived signed address and never streams."""

    @override_settings(
        GEORIVA_DOWNLOAD_URL_EXPIRY_MINUTES=3,
        MINIO_PUBLIC_ENDPOINT="s3.example.org",
        MINIO_PUBLIC_ENDPOINT_USE_SSL=True,
        AWS_ACCESS_KEY_ID="AKTEST",
        AWS_SECRET_ACCESS_KEY="secret",
    )
    def test_an_allowed_download_redirects_to_a_presigned_url_with_a_short_expiry(self):
        s3_storage = MagicMock()
        s3_storage.bucket_name = "georiva-assets"
        for attribute, value in (("storage", s3_storage), ("is_s3", True), ("is_local", False)):
            patcher = patch.object(Bucket, attribute, new_callable=PropertyMock, return_value=value)
            patcher.start()
            self.addCleanup(patcher.stop)

        self.login(self.member)
        response = self.download(self.restricted_asset)

        self.assertEqual(response.status_code, 302)
        target = urlparse(response["Location"])
        self.assertEqual(target.netloc, "s3.example.org")
        self.assertEqual(target.path, f"/georiva-assets/{self.restricted_asset.href}")
        self.assertEqual(parse_qs(target.query)["X-Amz-Expires"], ["180"])
        self.assertEqual(DownloadLog.objects.count(), 1)
