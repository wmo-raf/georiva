"""One rule for "a page can show this asset" (ADR 0067).

What Titiler draws (:func:`drawable_q`), and Shapes: a GeoJSON kept in our
bucket, which the page draws itself. Every dataset page asks the same rule, in
Python (:attr:`Asset.is_showable`) or in the database (:func:`showable_q`), and
the two must never disagree.
"""

from datetime import UTC, datetime, timedelta

from django.test import TestCase

from georiva.core.models import Asset, Item
from georiva.core.storage.asset_location import showable_q
from georiva.organisations.testing import make_org_tree, make_organisation

STORE = "https://data.upstream.example/gfs/v0.1.0.icechunk"

#: (href, format, shapes?, showable?)
CASES = [
    ("kenya/gfs/t2m/2026/03/01/t2m.tif", Asset.Format.COG, False, True),
    (STORE, Asset.Format.ZARR, False, True),
    ("kenya/aifs/areas/tp/2026/03/01/tp.geojson", Asset.Format.GEOJSON, True, True),
    # An upstream's GeoJSON is not ours to serve: the page fetches Shapes from our bucket only.
    ("https://upstream.example/areas.geojson", Asset.Format.GEOJSON, False, False),
    ("kenya/gfs/t2m/2026/03/01/t2m-raw.tif", Asset.Format.GEOTIFF, False, False),
    ("kenya/gfs/t2m/2026/03/01/t2m.png", Asset.Format.PNG, False, False),
]


class ShowableAssetTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        tree = make_org_tree(make_organisation())
        tree["item"].delete()
        cls.assets = {}
        for i, (href, fmt, shapes, showable) in enumerate(CASES):
            item = Item.objects.create(
                collection=tree["collection"],
                time=datetime(2026, 3, 1, tzinfo=UTC) + timedelta(hours=i),
            )
            asset = Asset.objects.create(item=item, variable=tree["variable"], href=href, format=fmt)
            cls.assets[(href, fmt)] = (asset, shapes, showable)

    def test_shapes_are_a_geojson_in_our_bucket(self):
        for (href, fmt), (asset, shapes, _) in self.assets.items():
            with self.subTest(href=href, format=fmt):
                self.assertIs(asset.is_shapes, shapes)

    def test_a_page_shows_what_titiler_draws_and_shapes(self):
        for (href, fmt), (asset, _, showable) in self.assets.items():
            with self.subTest(href=href, format=fmt):
                self.assertIs(asset.is_showable, showable)

    def test_the_q_and_the_property_agree(self):
        by_property = {a.pk for a in Asset.objects.all() if a.is_showable}
        by_q = set(Asset.objects.filter(showable_q()).values_list("pk", flat=True))
        self.assertEqual(by_q, by_property)

    def test_the_q_agrees_through_a_relation(self):
        by_property = {a.item_id for a in Asset.objects.all() if a.is_showable}
        by_q = set(Item.objects.filter(showable_q("assets__")).values_list("pk", flat=True))
        self.assertEqual(by_q, by_property)
