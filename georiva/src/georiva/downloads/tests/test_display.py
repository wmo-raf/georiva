"""The display address of Shapes (ADR 0067).

A dataset page draws a GeoJSON asset itself, so it fetches the document. It is
fetched for display, as Titiler draws a raster: anyone who can see the
collection is answered, whatever its Download access, and nothing is logged as a
download. Taking the file stays the Download gate's.
"""

import json
from datetime import UTC, datetime

from django.core.files.base import ContentFile
from django.test import TestCase, override_settings

from georiva.core.models import Asset, Catalog, Collection, DownloadAccess, Item, Unit, Variable
from georiva.core.storage.manager import storage
from georiva.downloads.access import display_path
from georiva.downloads.models import DownloadLog
from georiva.organisations.provisioning import provision_organisation
from georiva.organisations.tests.factories import PASSWORD, add_member, make_user

RUN = datetime(2026, 12, 20, tzinfo=UTC)
VALID = datetime(2026, 12, 21, tzinfo=UTC)
DOCUMENT = {
    "type": "FeatureCollection",
    "features": [
        {
            "type": "Feature",
            "geometry": {"type": "Polygon", "coordinates": [[[36, -1], [37, -1], [37, 0], [36, -1]]]},
            "properties": {"level": 10, "direction": "above", "units": "mm", "polygons": 1, "empty": False},
        }
    ],
}


@override_settings(GEORIVA_BASE_DOMAIN="georiva.test", ALLOWED_HOSTS=["*"])
class DisplayTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        cls.kenya = provision_organisation(name="Kenya Met", slug="kenya")
        cls.uganda = provision_organisation(name="Uganda Met", slug="uganda")
        cls.catalog = Catalog.objects.create(
            organisation=cls.kenya, name="AIFS", slug="aifs", file_format=Catalog.FileFormat.GEOTIFF
        )
        cls.collection = Collection.objects.create(
            catalog=cls.catalog, name="Rain areas", slug="rain-areas", visibility=Collection.Visibility.PUBLIC
        )
        unit, _ = Unit.objects.get_or_create(name="Millimetre", symbol="mm")
        cls.variable = Variable.objects.create(
            collection=cls.collection, name="Rain", slug="tp", source_unit=unit, unit=unit
        )
        cls.item = Item.objects.create(collection=cls.collection, time=VALID, reference_time=RUN)
        key = "kenya/aifs/rain-areas/tp/2026/12/21/tp.geojson"
        storage.assets.save(key, ContentFile(json.dumps(DOCUMENT).encode()))
        cls.shapes = Asset.objects.create(item=cls.item, variable=cls.variable, href=key, format=Asset.Format.GEOJSON)
        cls.member = make_user("kenya-member")
        add_member(cls.member, cls.kenya)
        cls.outsider = make_user("uganda-member")
        add_member(cls.outsider, cls.uganda)

    def setUp(self):
        self.client.defaults["HTTP_HOST"] = "kenya.georiva.test"

    def show(self, asset=None):
        return self.client.get(display_path(asset or self.shapes))

    def test_its_address_names_the_asset_as_stac_does(self):
        self.assertEqual(
            display_path(self.shapes),
            "/api/display/aifs/rain-areas/20261220T000000Z_20261221T000000Z/tp_geojson/",
        )

    def test_a_public_collections_shapes_are_shown_to_anyone(self):
        response = self.show()
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response["Content-Type"], "application/geo+json")
        self.assertEqual(json.loads(response.content), DOCUMENT)
        self.assertIn("public", response["Cache-Control"])

    def test_restricted_files_are_still_shown_and_no_download_is_logged(self):
        Catalog.objects.filter(pk=self.catalog.pk).update(download_access=DownloadAccess.RESTRICTED)
        response = self.show()
        self.assertEqual(response.status_code, 200)
        self.assertFalse(DownloadLog.objects.exists())

    def test_a_private_collection_is_not_there_for_a_visitor(self):
        Collection.objects.filter(pk=self.collection.pk).update(visibility=Collection.Visibility.PRIVATE)
        self.assertEqual(self.show().status_code, 404)

    def test_a_private_collection_is_shown_to_a_member_and_not_kept_by_shared_caches(self):
        Collection.objects.filter(pk=self.collection.pk).update(visibility=Collection.Visibility.PRIVATE)
        self.client.login(username=self.member.username, password=PASSWORD)
        response = self.show()
        self.assertEqual(response.status_code, 200)
        self.assertIn("private", response["Cache-Control"])

    def test_another_organisations_member_does_not_see_a_private_collection(self):
        Collection.objects.filter(pk=self.collection.pk).update(visibility=Collection.Visibility.PRIVATE)
        self.client.login(username=self.outsider.username, password=PASSWORD)
        self.assertEqual(self.show().status_code, 404)

    def test_only_shapes_are_shown_here(self):
        cog = Asset.objects.create(
            item=self.item, variable=self.variable, href="kenya/aifs/rain-areas/tp/x.tif", format=Asset.Format.COG
        )
        self.assertEqual(self.show(cog).status_code, 404)

    def test_an_internal_collection_is_not_there(self):
        Collection.objects.filter(pk=self.collection.pk).update(visibility=Collection.Visibility.INTERNAL)
        self.assertEqual(self.show().status_code, 404)
