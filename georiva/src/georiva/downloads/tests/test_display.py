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
from georiva.processing.models import DerivedProduct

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
class DisplayTestCase(TestCase):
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


class DisplayTests(DisplayTestCase):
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


class RunShapesTests(DisplayTestCase):
    """Which Shapes a run has: what an app that knows its run asks before it draws any."""

    WINDOW = ["2026-12-20T00:00:00Z", "2026-12-21T00:00:00Z"]
    AREAS = {"direction": "above", "units": "mm", "empty": False, "levels": [{"level": 10, "polygons": 1}]}

    def setUp(self):
        super().setUp()
        Item.objects.filter(pk=self.item.pk).update(properties={"georiva:window": self.WINDOW})
        Asset.objects.filter(pk=self.shapes.pk).update(extra_fields={"areas": self.AREAS})

    def ask(self, **params):
        return self.client.get("/api/display/aifs/rain-areas/", {"reference_time": RUN.isoformat(), **params})

    def another(self, time, reference_time=RUN, **fields):
        item = Item.objects.create(collection=self.collection, time=time, reference_time=reference_time)
        shapes = {"variable": self.variable, "format": Asset.Format.GEOJSON, "href": f"kenya/{item.pk}.geojson"}
        return Asset.objects.create(item=item, **shapes | fields)

    def test_a_runs_shapes_say_when_they_are_of_what_they_hold_and_where_to_fetch_them(self):
        response = self.ask()
        self.assertEqual(response.status_code, 200)
        self.assertEqual(
            response.json()["shapes"],
            [
                {
                    "variable": "tp",
                    "time": VALID.isoformat(),
                    "window": self.WINDOW,
                    "url": display_path(self.shapes),
                    "areas": {
                        **self.AREAS,
                        "levels": [{"level": 10, "polygons": 1, "color": "#fde68a", "name": ""}],
                    },
                }
            ],
        )
        self.assertEqual(response["Cache-Control"], "no-store")

    def test_a_level_is_shown_as_its_product_says_now(self):
        product = DerivedProduct.objects.create(
            organisation=self.catalog.organisation,
            name="Rain areas",
            slug="rain-areas",
            graph={},
            output_variable="areas",
            level_styles={"10": {"color": "#00ff00", "name": "Rain"}},
        )
        Collection.objects.filter(pk=self.collection.pk).update(derived_by=product.engine_type)
        (level,) = self.ask().json()["shapes"][0]["areas"]["levels"]
        self.assertEqual((level["color"], level["name"]), ("#00ff00", "Rain"))

    def test_oldest_first_and_no_other_runs(self):
        later = self.another(datetime(2026, 12, 23, tzinfo=UTC))
        sooner = self.another(datetime(2026, 12, 22, tzinfo=UTC))
        self.another(datetime(2026, 12, 22, tzinfo=UTC), reference_time=VALID)
        urls = [shapes["url"] for shapes in self.ask().json()["shapes"]]
        self.assertEqual(urls, [display_path(asset) for asset in (self.shapes, sooner, later)])

    def test_only_shapes_are_listed(self):
        self.another(datetime(2026, 12, 22, tzinfo=UTC), format=Asset.Format.COG)
        self.another(datetime(2026, 12, 23, tzinfo=UTC), href="https://upstream.example/x.geojson")
        self.assertEqual(len(self.ask().json()["shapes"]), 1)

    def test_a_run_with_none_yet_is_an_empty_list(self):
        response = self.ask(reference_time="2026-12-25T00:00:00Z")
        self.assertEqual((response.status_code, response.json()["shapes"]), (200, []))

    def test_a_variables_own(self):
        self.assertEqual(len(self.ask(variable="tp").json()["shapes"]), 1)
        self.assertEqual(self.ask(variable="rain").status_code, 400)

    def test_a_run_must_be_named(self):
        self.assertEqual(self.ask(reference_time="").status_code, 400)
        self.assertEqual(self.ask(reference_time="yesterday").status_code, 400)

    def test_a_private_collections_are_a_members_only(self):
        Collection.objects.filter(pk=self.collection.pk).update(visibility=Collection.Visibility.PRIVATE)
        self.assertEqual(self.ask().status_code, 404)
        self.client.login(username=self.outsider.username, password=PASSWORD)
        self.assertEqual(self.ask().status_code, 404)
        self.client.login(username=self.member.username, password=PASSWORD)
        self.assertEqual(len(self.ask().json()["shapes"]), 1)
