"""
STAC serving must expose only `public` collections — `internal` derivation
intermediates are read by the engine but never served.
"""

import json
from base64 import urlsafe_b64encode
from datetime import UTC, datetime, timedelta
from urllib.parse import parse_qs, urlsplit

from django.contrib.auth import get_user_model
from django.db import connection
from django.db.models import F
from django.test import Client, TestCase
from django.test.utils import CaptureQueriesContext
from django.urls import resolve, reverse

from georiva.core.models import Asset, Catalog, Collection, Item, Unit, Variable
from georiva.core.testing import ANALYST_STOPS, make_style
from georiva.organisations.testing import dial_org, join_org, make_org_tree, make_organisation
from georiva.stac.ids import stac_item_path
from georiva.stac.paging import paginate
from georiva.stac.views import FEATURE_KEY


class STACVisibilityTests(TestCase):
    def setUp(self):
        # The API roots are per organisation and resolved from the Host, so the
        # client has to dial the org that owns these fixtures.
        dial_org(self.client)
        self.catalog = Catalog.objects.create(
            organisation=make_organisation(), name="CMIP6", slug="cmip6", file_format="geotiff"
        )
        self.unit = Unit.objects.create(name="Celsius", symbol="C")

        self.public = Collection.objects.create(
            catalog=self.catalog,
            name="Tas",
            slug="tas",
            visibility=Collection.Visibility.PUBLIC,
        )
        Variable.objects.create(
            collection=self.public,
            slug="tas",
            name="tas",
            source_unit=self.unit,
            unit=self.unit,
            value_min=0,
            value_max=50,
        )

        self.internal = Collection.objects.create(
            catalog=self.catalog,
            name="Tas anomaly",
            slug="tas-anomaly",
            visibility=Collection.Visibility.INTERNAL,
        )
        Variable.objects.create(
            collection=self.internal,
            slug="tas",
            name="tas anomaly",
            source_unit=self.unit,
            unit=self.unit,
            value_min=-25,
            value_max=25,
        )

    def test_collection_list_excludes_internal(self):
        response = self.client.get(reverse("stac:collection-list", args=["cmip6"]))
        self.assertEqual(response.status_code, 200)

        ids = {c["id"] for c in response.json()["collections"]}
        self.assertIn("cmip6/tas/tas", ids)
        self.assertNotIn("cmip6/tas-anomaly/tas", ids)

    def test_collection_detail_404_for_internal(self):
        ok = self.client.get(reverse("stac:collection-detail", args=["cmip6", "tas", "tas"]))
        self.assertEqual(ok.status_code, 200)

        hidden = self.client.get(
            reverse(
                "stac:collection-detail",
                args=["cmip6", "tas-anomaly", "tas"],
            )
        )
        self.assertEqual(hidden.status_code, 404)


class STACRenderExtensionTests(TestCase):
    """Named styles are discovered through the standard Render extension
    (ADR 0023): no bespoke vocabulary, so STAC Browser and Titiler-based
    clients read them natively. The variable's STAC Collection enumerates
    each style with its colormap and rescale; its Items reference the same
    render names without repeating the colormap page after page.
    """

    RENDER_SCHEMA = "https://stac-extensions.github.io/render/v2.0.0/schema.json"

    def setUp(self):
        dial_org(self.client)
        self.catalog = Catalog.objects.create(
            organisation=make_organisation(),
            name="CMIP6",
            slug="cmip6",
            file_format="geotiff",
        )
        self.unit = Unit.objects.create(name="Celsius", symbol="C")
        collection = Collection.objects.create(
            catalog=self.catalog,
            name="Tas",
            slug="tas",
            visibility=Collection.Visibility.PUBLIC,
        )
        self.variable = Variable.objects.create(
            collection=collection,
            slug="tas",
            name="tas",
            source_unit=self.unit,
            unit=self.unit,
            value_min=0,
            value_max=50,
        )
        self.item = Item.objects.create(
            collection=collection,
            time=datetime(2026, 3, 1, 12, 0, tzinfo=UTC),
        )
        Asset.objects.create(item=self.item, variable=self.variable, href="tas.tif", format=Asset.Format.COG)
        make_style(self.variable, "official")
        make_style(self.variable, "analyst", is_default=False, stops=ANALYST_STOPS)

    def _collection(self, variable_slug="tas"):
        response = self.client.get(reverse("stac:collection-detail", args=["cmip6", "tas", variable_slug]))
        self.assertEqual(response.status_code, 200)
        return response.json()

    def _item(self):
        response = self.client.get(reverse("stac:item-detail", args=["cmip6", "tas", "tas", "20260301T120000Z"]))
        self.assertEqual(response.status_code, 200)
        return response.json()

    def test_the_collection_enumerates_each_style_by_slug(self):
        self.assertEqual(
            list(self._collection()["renders"]),
            ["official", "analyst"],
        )

    def test_a_render_entry_carries_asset_rescale_and_colormap(self):
        entry = self._collection()["renders"]["analyst"]
        self.assertEqual(entry["title"], "Analyst")
        self.assertEqual(entry["assets"], ["tas_cog"])
        self.assertEqual(entry["rescale"], [[0.0, 50.0]])
        self.assertEqual(entry["colormap"]["0"], [0, 0, 255, 255])

    def test_the_default_style_is_marked(self):
        renders = self._collection()["renders"]
        self.assertIs(renders["official"]["georiva:default"], True)
        self.assertNotIn("georiva:default", renders["analyst"])

    def test_the_collection_declares_the_extension(self):
        self.assertIn(self.RENDER_SCHEMA, self._collection()["stac_extensions"])

    def test_a_styleless_variable_declares_nothing(self):
        """`renders` is required wherever the extension is declared, so a
        still-grayscale variable carries neither the field nor the URI."""
        other = Collection.objects.create(
            catalog=self.catalog,
            name="Pr",
            slug="pr",
            visibility=Collection.Visibility.PUBLIC,
        )
        Variable.objects.create(
            collection=other,
            slug="pr",
            name="pr",
            source_unit=self.unit,
            unit=self.unit,
            value_min=0,
            value_max=10,
        )
        response = self.client.get(reverse("stac:collection-detail", args=["cmip6", "pr", "pr"])).json()
        self.assertNotIn("renders", response)
        self.assertNotIn(self.RENDER_SCHEMA, response["stac_extensions"])

    def test_an_item_references_the_same_render_names(self):
        item = self._item()
        renders = item["properties"]["renders"]
        self.assertEqual(list(renders), ["official", "analyst"])
        self.assertEqual(renders["analyst"]["assets"], ["tas_cog"])
        self.assertEqual(renders["analyst"]["rescale"], [[0.0, 50.0]])
        self.assertIn(self.RENDER_SCHEMA, item["stac_extensions"])

    def test_an_item_does_not_repeat_the_colormap(self):
        """Items list by the hundred; the colormap lives once, on the
        collection, and the render name is the join."""
        renders = self._item()["properties"]["renders"]
        self.assertNotIn("colormap", renders["official"])

    def test_a_private_collections_renders_are_as_invisible_as_it_is(self):
        """Styles add no access surface of their own (ADR 0023): a caller who
        cannot fetch the collection discovers none of its renderings."""
        Collection.objects.filter(slug="tas").update(
            visibility=Collection.Visibility.PRIVATE,
        )
        response = self.client.get(reverse("stac:collection-detail", args=["cmip6", "tas", "tas"]))
        self.assertEqual(response.status_code, 404)

    def test_a_styleless_variables_item_declares_nothing(self):
        other = Collection.objects.create(
            catalog=self.catalog,
            name="Pr",
            slug="pr",
            visibility=Collection.Visibility.PUBLIC,
        )
        Variable.objects.create(
            collection=other,
            slug="pr",
            name="pr",
            source_unit=self.unit,
            unit=self.unit,
            value_min=0,
            value_max=10,
        )
        Item.objects.create(
            collection=other,
            time=datetime(2026, 3, 1, 12, 0, tzinfo=UTC),
        )
        response = self.client.get(reverse("stac:item-detail", args=["cmip6", "pr", "pr", "20260301T120000Z"])).json()
        self.assertNotIn("renders", response["properties"])
        self.assertNotIn(self.RENDER_SCHEMA, response["stac_extensions"])


class STACForecastHorizonTests(TestCase):
    """An Item's `forecast:horizon` is its exact lead time, as an ISO 8601 duration (#1079)."""

    RUN = datetime(2026, 3, 1, tzinfo=UTC)

    def setUp(self):
        dial_org(self.client)
        tree = make_org_tree(make_organisation())
        tree["item"].delete()
        self.collection, self.variable = tree["collection"], tree["variable"]
        Collection.objects.filter(pk=self.collection.pk).update(visibility=Collection.Visibility.PUBLIC)

    def _properties(self, **times):
        item = Item.objects.create(collection=self.collection, **times)
        Asset.objects.create(item=item, variable=self.variable, href=f"{item.pk}.tif", format=Asset.Format.COG)
        response = self.client.get(stac_item_path(item, self.variable))
        self.assertEqual(response.status_code, 200)
        return response.json()["properties"]

    def _horizon(self, lead):
        return self._properties(time=self.RUN + lead, reference_time=self.RUN).get("forecast:horizon")

    def test_step_zero_has_a_horizon(self):
        self.assertEqual(self._horizon(timedelta(0)), "PT0H")

    def test_whole_hours_are_said_in_hours(self):
        self.assertEqual(self._horizon(timedelta(hours=6)), "PT6H")
        self.assertEqual(self._horizon(timedelta(days=10)), "PT240H")

    def test_the_minutes_are_kept(self):
        self.assertEqual(self._horizon(timedelta(minutes=30)), "PT30M")
        self.assertEqual(self._horizon(timedelta(minutes=90)), "PT1H30M")

    def test_an_item_of_no_run_has_none(self):
        self.assertNotIn("forecast:horizon", self._properties(time=self.RUN))


class STACSearchCollectionIdTests(TestCase):
    """Search accepts the collection id the API itself emits, and those it emitted before (ADR 0072)."""

    def setUp(self):
        dial_org(self.client)
        catalog = Catalog.objects.create(
            organisation=make_organisation(), name="CHIRPS", slug="chirps", file_format="geotiff"
        )
        unit, _ = Unit.objects.get_or_create(name="Millimetre", defaults={"symbol": "mm"})
        collection = Collection.objects.create(
            catalog=catalog,
            name="Monthly",
            slug="chirps-monthly",
            visibility=Collection.Visibility.PUBLIC,
        )
        variable = Variable.objects.create(
            collection=collection, slug="precip", name="precip", source_unit=unit, unit=unit, value_min=0, value_max=500
        )
        item = Item.objects.create(collection=collection, time=datetime(2026, 6, 1, tzinfo=UTC))
        Asset.objects.create(item=item, variable=variable, href="precip.tif", format=Asset.Format.COG)

    def _matched(self, collection_id):
        response = self.client.post(
            reverse("stac:search"),
            {"collections": [collection_id]},
            content_type="application/json",
        )
        self.assertEqual(response.status_code, 200)
        return response.json()["numberMatched"]

    def test_the_emitted_id_matches(self):
        listed = self.client.get(reverse("stac:collection-list", args=["chirps"])).json()["collections"]
        emitted = listed[0]["id"]
        self.assertEqual(emitted, "chirps/chirps-monthly/precip")
        self.assertEqual(self._matched(emitted), 1)

    def test_the_two_part_id_it_gave_before_still_matches(self):
        self.assertEqual(self._matched("chirps-monthly/precip"), 1)

    def test_the_legacy_catalog_variable_id_still_matches(self):
        self.assertEqual(self._matched("chirps/precip"), 1)

    def test_an_unknown_two_part_id_matches_nothing(self):
        self.assertEqual(self._matched("nope/precip"), 0)


class STACSwitchedOffVariableTests(TestCase):
    """A variable switched off is offered nowhere, the files it already has included (#1080)."""

    def setUp(self):
        dial_org(self.client)
        tree = make_org_tree(make_organisation())
        self.collection, self.item, self.off = tree["collection"], tree["item"], tree["variable"]
        Collection.objects.filter(pk=self.collection.pk).update(visibility=Collection.Visibility.PUBLIC)
        self.kept = []
        for slug in ("rain", "wind"):
            variable = Variable.objects.create(
                collection=self.collection,
                name=slug,
                slug=slug,
                source_unit=self.off.unit,
                unit=self.off.unit,
                value_min=0,
                value_max=50,
            )
            Asset.objects.create(item=self.item, variable=variable, href=f"{slug}.tif", format=Asset.Format.COG)
            self.kept.append(f"{self.collection.slug}/{slug}")
        Asset.objects.filter(variable=self.off).update(format=Asset.Format.COG)
        self.off.is_active, self.off.download_access = False, "restricted"
        self.off.save()

    def _found(self, **params):
        response = self.client.post(reverse("stac:search"), params, content_type="application/json")
        self.assertEqual(response.status_code, 200)
        return response.json()["features"]

    def _assert_the_kept_alone(self, features):
        self.assertCountEqual([feature["collection"].split("/")[-1] for feature in features], ["rain", "wind"])
        for feature in features:
            self.assertNotIn(f"{self.off.slug}_cog", feature["assets"])
            # Nor does a document say it holds a restricted file: the only one is left out.
            self.assertNotIn("auth:schemes", feature["properties"])

    def test_a_search_of_everything_leaves_its_files_out(self):
        self._assert_the_kept_alone(self._found())

    def test_a_search_of_several_collections_leaves_its_files_out(self):
        self._assert_the_kept_alone(self._found(collections=self.kept))

    def test_a_search_naming_it_finds_nothing(self):
        named = {"collections": [f"{self.collection.slug}/{self.off.slug}"]}
        response = self.client.post(reverse("stac:search"), named, content_type="application/json")
        self.assertEqual(response.json()["features"], [])

    def test_its_own_items_are_not_found(self):
        catalog = self.collection.catalog.slug
        address = f"/api/stac/collections/{catalog}/{self.collection.slug}/{self.off.slug}/items/"
        self.assertEqual(self.client.get(address).status_code, 404)
        one = f"{address}{self.item.time:%Y%m%dT%H%M%SZ}/"
        self.assertEqual(self.client.get(one).status_code, 404)


class STACSearchItemIdTests(TestCase):
    """Search by `ids` finds the Items the API names: by valid time, or by run and
    valid time, and the last two times of a longer id."""

    def setUp(self):
        dial_org(self.client)
        tree = make_org_tree(make_organisation())
        self.collection = tree["collection"]
        tree["item"].delete()
        Collection.objects.filter(pk=self.collection.pk).update(visibility=Collection.Visibility.PUBLIC)
        run = datetime(2026, 3, 1, 6, tzinfo=UTC)
        for day, reference_time in ((2, None), (2, run), (3, run)):
            item = Item.objects.create(
                collection=self.collection, time=datetime(2026, 3, day, 6, tzinfo=UTC), reference_time=reference_time
            )
            Asset.objects.create(item=item, variable=tree["variable"], href=f"{item.pk}.tif", format=Asset.Format.COG)

    def _found(self, *ids):
        response = self.client.post(reverse("stac:search"), {"ids": list(ids)}, content_type="application/json")
        self.assertEqual(response.status_code, 200)
        return sorted(feature["id"] for feature in response.json()["features"])

    def test_an_id_of_no_run_finds_only_the_item_of_no_run(self):
        self.assertEqual(self._found("20260302T060000Z"), ["20260302T060000Z"])

    def test_an_id_of_a_run_finds_that_runs_item(self):
        self.assertEqual(self._found("20260301T060000Z_20260302T060000Z"), ["20260301T060000Z_20260302T060000Z"])

    def test_a_longer_id_is_read_by_its_last_two_times(self):
        self.assertEqual(self._found("prefix_20260301T060000Z_20260303T060000Z"), ["20260301T060000Z_20260303T060000Z"])

    def test_an_unreadable_id_is_skipped(self):
        self.assertEqual(self._found("garbage", "20260302T060000Z"), ["20260302T060000Z"])


class STACSearchSignedInTests(TestCase):
    """A signed-in browser searches by POST without a CSRF token, as STAC Browser does (#998)."""

    def setUp(self):
        # The test client skips CSRF checks unless told otherwise.
        self.client = Client(enforce_csrf_checks=True)
        dial_org(self.client)
        self.member = get_user_model().objects.create_user("member", "member@example.com", "pw")
        join_org(self.member)
        self.collection = make_org_tree(make_organisation())["collection"]
        Collection.objects.filter(pk=self.collection.pk).update(visibility=Collection.Visibility.PRIVATE)

    def _search(self):
        return self.client.post(reverse("stac:search"), {"limit": 10}, content_type="application/json")

    def test_a_member_finds_private_items_without_a_csrf_token(self):
        self.client.force_login(self.member)
        response = self._search()
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["numberMatched"], 1)

    def test_an_anonymous_search_finds_no_private_item(self):
        response = self._search()
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["numberMatched"], 0)

    def test_another_session_post_still_needs_a_csrf_token(self):
        self.client.force_login(self.member)
        response = self.client.post("/api/analysis/area-statistics/", {}, content_type="application/json")
        self.assertEqual(response.status_code, 403)
        self.assertIn("CSRF", response.json()["detail"])


class STACRawBytesDescribedTests(TestCase):
    """Whoever opens a data asset's href reads the source unit; ``raster:bands``
    says how to turn it into the served unit (ADR 0046 §18). The description is
    generated when read, so it follows the served unit without a rewrite."""

    def setUp(self):
        dial_org(self.client)
        self.catalog = Catalog.objects.create(
            organisation=make_organisation(), name="ERA5", slug="era5", file_format="geotiff"
        )
        self.collection = Collection.objects.create(
            catalog=self.catalog, name="T2m", slug="t2m", visibility=Collection.Visibility.PUBLIC
        )
        kelvin, _ = Unit.objects.get_or_create(symbol="K", defaults={"name": "test K"})
        celsius, _ = Unit.objects.get_or_create(symbol="°C", defaults={"name": "test °C"})
        self.variable = Variable.objects.create(
            collection=self.collection,
            slug="t2m",
            name="t2m",
            source_unit=kelvin,
            unit=celsius,
            value_min=230,
            value_max=330,
        )
        self.item = Item.objects.create(collection=self.collection, time=datetime(2026, 3, 1, 12, 0, tzinfo=UTC))

    def _asset(self, **fields):
        return Asset.objects.create(item=self.item, variable=self.variable, **fields)

    def _band(self, asset_key):
        response = self.client.get(reverse("stac:item-detail", args=["era5", "t2m", "t2m", "20260301T120000Z"]))
        self.assertEqual(response.status_code, 200)
        [band] = response.json()["assets"][asset_key]["raster:bands"]
        return band

    def _assert_describes_kelvin_as_celsius(self, band):
        self.assertEqual(band["scale"], 1)
        self.assertAlmostEqual(band["offset"], -273.15)
        self.assertEqual(band["unit"], "°C")

    def test_a_local_cog_is_described_in_the_served_unit(self):
        self._asset(format=Asset.Format.COG, href="era5/t2m/t2m/2026/03/01/t2m.tif")
        self._assert_describes_kelvin_as_celsius(self._band("t2m_cog"))

    def test_a_remote_cog_is_described_in_the_served_unit(self):
        self._asset(format=Asset.Format.COG, href="https://upstream.example/t2m.tif")
        self._assert_describes_kelvin_as_celsius(self._band("t2m_cog"))

    def test_a_store_asset_is_described_in_the_served_unit(self):
        self._asset(format=Asset.Format.ZARR, href="https://upstream.example/era5.icechunk", store_array="t2m")
        self._assert_describes_kelvin_as_celsius(self._band("t2m_zarr"))

    def test_changing_the_served_unit_changes_the_description_without_touching_the_asset(self):
        asset = self._asset(format=Asset.Format.COG, href="era5/t2m/t2m/2026/03/01/t2m.tif")
        before = Asset.objects.values().get(pk=asset.pk)
        fahrenheit, _ = Unit.objects.get_or_create(symbol="°F", defaults={"name": "test °F"})
        self.variable.unit = fahrenheit
        self.variable.save()

        band = self._band("t2m_cog")
        self.assertAlmostEqual(band["scale"], 1.8)
        self.assertAlmostEqual(band["offset"], -459.67)
        self.assertEqual(band["unit"], "°F")
        self.assertEqual(Asset.objects.values().get(pk=asset.pk), before)

    def test_statistics_are_served_converted(self):
        self._asset(
            format=Asset.Format.COG,
            href="era5/t2m/t2m/2026/03/01/t2m.tif",
            stats_min=273.15,
            stats_max=303.15,
            stats_mean=283.15,
            stats_std=4.0,
        )
        statistics = self._band("t2m_cog")["statistics"]
        self.assertAlmostEqual(statistics["minimum"], 0.0)
        self.assertAlmostEqual(statistics["maximum"], 30.0)
        self.assertAlmostEqual(statistics["mean"], 10.0)
        # A spread has no offset: 4 kelvins apart are 4 degrees Celsius apart.
        self.assertAlmostEqual(statistics["stddev"], 4.0)

    def test_the_collections_value_range_is_in_the_unit_it_names(self):
        """A number beside a served label is served (ADR 0046 §15)."""
        response = self.client.get(reverse("stac:collection-detail", args=["era5", "t2m", "t2m"]))
        summaries = response.json()["summaries"]
        self.assertEqual(summaries["georiva:units"], "°C")
        self.assertEqual(summaries["georiva:value_range"], [-43.15, 56.85])

    def test_an_unconverted_variable_says_its_bytes_need_no_conversion(self):
        self.variable.unit = self.variable.source_unit
        self.variable.save()
        self._asset(format=Asset.Format.COG, href="era5/t2m/t2m/2026/03/01/t2m.tif", stats_min=280.0, stats_max=290.0)
        band = self._band("t2m_cog")
        self.assertEqual((band["scale"], band["offset"], band["unit"]), (1, 0, "K"))
        self.assertEqual(band["statistics"]["minimum"], 280.0)


class STACItemPathTests(TestCase):
    """The path of one Item's STAC document, for one of its Variables: STAC's
    Collection is the Variable, and the Item is named by its times (#855)."""

    def setUp(self):
        tree = make_org_tree(make_organisation())
        self.collection, self.variable = tree["collection"], tree["variable"]
        self.catalog = self.collection.catalog

    def test_an_item_of_a_run_is_named_by_its_run_and_valid_time(self):
        item = Item.objects.create(
            collection=self.collection,
            time=datetime(2026, 3, 2, 6, tzinfo=UTC),
            reference_time=datetime(2026, 3, 1, 6, tzinfo=UTC),
        )

        self.assertEqual(
            stac_item_path(item, self.variable),
            f"/api/stac/collections/{self.catalog.slug}/{self.collection.slug}/{self.variable.slug}"
            "/items/20260301T060000Z_20260302T060000Z/",
        )

    def test_an_item_of_no_run_is_named_by_its_valid_time(self):
        item = Item.objects.create(collection=self.collection, time=datetime(2026, 3, 2, 6, tzinfo=UTC))

        self.assertEqual(
            stac_item_path(item, self.variable),
            f"/api/stac/collections/{self.catalog.slug}/{self.collection.slug}/{self.variable.slug}"
            "/items/20260302T060000Z/",
        )


class STACDataAssetFormatTests(TestCase):
    """A variable's STAC Collection declares the data asset its Items actually
    carry: a COG ingested here, or an array of an Upstream store (ADR 0044) —
    under the key the Items serve it by, which its renders name too."""

    COG = "image/tiff; application=geotiff; profile=cloud-optimized"
    ICECHUNK = "application/x-icechunk"

    def setUp(self):
        dial_org(self.client)
        catalog = Catalog.objects.create(organisation=make_organisation(), name="AIFS", slug="aifs", file_format="zarr")
        collection = Collection.objects.create(
            catalog=catalog, name="AIFS", slug="aifs", visibility=Collection.Visibility.PUBLIC
        )
        unit, _ = Unit.objects.get_or_create(symbol="mm", defaults={"name": "test mm"})
        self.variable = Variable.objects.create(
            collection=collection, slug="tp", name="Rain", source_unit=unit, unit=unit, value_min=0, value_max=50
        )
        make_style(self.variable, "official")
        self.items = [
            Item.objects.create(collection=collection, time=datetime(2026, 3, 1, hour, tzinfo=UTC)) for hour in (0, 6)
        ]

    def _asset(self, item, asset_format, media_type):
        return Asset.objects.create(
            item=item,
            variable=self.variable,
            href=f"https://data.example.org/{asset_format}/{item.pk}",
            format=asset_format,
            media_type=media_type,
        )

    def _collection(self):
        response = self.client.get(reverse("stac:collection-detail", args=["aifs", "aifs", "tp"]))
        self.assertEqual(response.status_code, 200)
        return response.json()

    def _item(self, item):
        response = self.client.get(stac_item_path(item, self.variable))
        self.assertEqual(response.status_code, 200)
        return response.json()

    def test_a_store_variable_declares_its_store_asset_not_a_cog(self):
        for item in self.items:
            self._asset(item, Asset.Format.ZARR, self.ICECHUNK)
        collection = self._collection()
        self.assertEqual(sorted(collection["item_assets"]), ["tp_visual", "tp_zarr"])
        entry = collection["item_assets"]["tp_zarr"]
        self.assertEqual(entry["type"], self.ICECHUNK)
        self.assertEqual(entry["title"], "Rain (Icechunk store)")
        self.assertEqual(entry["description"], "Rain, from an Icechunk store; open it at the item's time")
        self.assertEqual(collection["renders"]["official"]["assets"], ["tp_zarr"])

    def test_the_declared_key_is_the_one_the_items_serve(self):
        for item in self.items:
            self._asset(item, Asset.Format.ZARR, self.ICECHUNK)
        item = self._item(self.items[0])
        self.assertIn("tp_zarr", item["assets"])
        self.assertIn("tp_zarr", self._collection()["item_assets"])
        self.assertEqual(item["properties"]["renders"]["official"]["assets"], ["tp_zarr"])

    def test_a_cog_variable_declares_its_cog(self):
        self._asset(self.items[0], Asset.Format.COG, self.COG)
        collection = self._collection()
        entry = collection["item_assets"]["tp_cog"]
        self.assertEqual((entry["type"], entry["title"]), (self.COG, "Rain (COG)"))
        self.assertEqual(collection["renders"]["official"]["assets"], ["tp_cog"])

    def test_a_variable_holding_nothing_yet_declares_no_data_asset_and_no_render(self):
        collection = self._collection()
        self.assertEqual(list(collection["item_assets"]), ["tp_visual"])
        self.assertNotIn("renders", collection)

    def test_a_variable_holding_both_declares_both_and_renders_the_newest(self):
        self._asset(self.items[0], Asset.Format.COG, self.COG)
        self._asset(self.items[1], Asset.Format.ZARR, self.ICECHUNK)
        collection = self._collection()
        self.assertEqual(sorted(collection["item_assets"]), ["tp_cog", "tp_visual", "tp_zarr"])
        self.assertEqual(collection["renders"]["official"]["assets"], ["tp_zarr"])
        # Each Item's renders name its own data asset.
        self.assertEqual(self._item(self.items[0])["properties"]["renders"]["official"]["assets"], ["tp_cog"])

    def test_the_visual_asset_does_not_say_cog(self):
        self._asset(self.items[0], Asset.Format.ZARR, self.ICECHUNK)
        description = self._item(self.items[0])["assets"]["tp_visual"]["description"]
        self.assertIn("from the data asset", description)
        self.assertNotIn("COG", description)

    def test_an_item_of_outlines_offers_no_picture_titiler_cannot_draw(self):
        """A product's areas are GeoJSON: Titiler draws no thumbnail or texture of them."""
        self._asset(self.items[0], Asset.Format.GEOJSON, "application/geo+json")
        assets = self._item(self.items[0])["assets"]
        self.assertEqual(list(assets), ["tp_geojson"])

    def test_a_variable_of_outlines_declares_no_visual(self):
        self._asset(self.items[0], Asset.Format.GEOJSON, "application/geo+json")
        self.assertEqual(self._collection()["item_assets"], {})


class STACSlotItemTests(TestCase):
    """A calendar slot's Item, a normal over a baseline, is served as the baseline it spans, not as
    the date it is stored under (ADR 0066 §17)."""

    def setUp(self):
        dial_org(self.client)
        catalog = Catalog.objects.create(
            organisation=make_organisation(), name="CHIRPS", slug="chirps", file_format="geotiff"
        )
        collection = Collection.objects.create(
            catalog=catalog,
            name="Dekadal normal",
            slug="dekadal-normal",
            visibility=Collection.Visibility.PUBLIC,
            time_resolution=Collection.TimeResolution.DEKADAL,
        )
        unit, _ = Unit.objects.get_or_create(symbol="mm", defaults={"name": "test mm"})
        self.variable = Variable.objects.create(
            collection=collection, slug="precip", name="Rain", source_unit=unit, unit=unit, value_min=0, value_max=50
        )
        self.collection = collection

    def _properties(self, item):
        response = self.client.get(stac_item_path(item, self.variable))
        self.assertEqual(response.status_code, 200)
        return response.json()["properties"]

    def test_a_slot_item_has_no_datetime_and_spans_its_baseline(self):
        item = Item.objects.create(
            collection=self.collection,
            time=datetime(1991, 6, 11, tzinfo=UTC),
            properties={"georiva:slot": {"resolution": "dekad", "index": 17}, "georiva:baseline": [1991, 2020]},
        )

        properties = self._properties(item)

        self.assertIn("datetime", properties)
        self.assertIsNone(properties["datetime"])
        self.assertEqual(
            (properties["start_datetime"], properties["end_datetime"]),
            ("1991-01-01T00:00:00+00:00", "2020-12-31T23:59:59+00:00"),
        )
        self.assertEqual(properties["georiva:slot"], {"resolution": "dekad", "index": 17})
        self.assertEqual(properties["title"], "Rain (Dekad 17 (Jun 11), 1991–2020)")

    def test_an_item_of_a_date_keeps_it(self):
        item = Item.objects.create(collection=self.collection, time=datetime(2024, 6, 11, tzinfo=UTC))

        properties = self._properties(item)

        self.assertEqual(properties["datetime"], "2024-06-11T00:00:00+00:00")
        self.assertEqual(properties["start_datetime"], "2024-06-11T00:00:00+00:00")


class STACPagingTests(TestCase):
    """The `next` links, followed as served until they end, give every Item once (#1082)."""

    RUNS = [datetime(2026, 3, 1, tzinfo=UTC) + timedelta(hours=6 * n) for n in range(4)]
    STEPS = [timedelta(hours=6 * n) for n in range(4)]

    @classmethod
    def setUpTestData(cls):
        catalog = Catalog.objects.create(
            organisation=make_organisation(), name="Models", slug="models", file_format="grib2"
        )
        unit, _ = Unit.objects.get_or_create(name="Metre", defaults={"symbol": "m"})
        for slug in ("coarse", "fine", "other"):
            collection = Collection.objects.create(
                catalog=catalog, name=slug, slug=slug, visibility=Collection.Visibility.PUBLIC
            )
            variable = Variable.objects.create(
                collection=collection, slug="rain", name="rain", source_unit=unit, unit=unit, value_min=0, value_max=9
            )
            for run in cls.RUNS:
                for step in cls.STEPS:
                    item = Item.objects.create(collection=collection, time=run + step, reference_time=run)
                    Asset.objects.create(
                        item=item, variable=variable, href=f"{slug}/{item.pk}.tif", format=Asset.Format.COG
                    )

    #: What one collection holds: four runs of four steps, up to four of them at one valid time.
    HELD = 16

    def setUp(self):
        dial_org(self.client)
        self.items_url = reverse("stac:items", args=["models", "fine", "rain"])
        self.search_url = reverse("stac:search")

    def _ask(self, link):
        if link.get("method", "GET") == "POST":
            return self.client.post(link["href"], link["body"], content_type="application/json")
        return self.client.get(link["href"])

    def _walk(self, link):
        """The pages from this one on, following each `next` link as served."""
        pages = []
        while link:
            self.assertLess(len(pages), 60, "the next links do not end")
            response = self._ask(link)
            self.assertEqual(response.status_code, 200)
            pages.append(response.json())
            link = self._next(pages[-1])
        return pages

    def _next(self, page):
        return next((link for link in page["links"] if link["rel"] == "next"), None)

    def _assert_every_item_once(self, pages, *slugs):
        features = [feature for page in pages for feature in page["features"]]
        served = [(feature["collection"].split("/")[1], feature["id"]) for feature in features]
        held = [
            (slug, f"{run:%Y%m%dT%H%M%SZ}_{run + step:%Y%m%dT%H%M%SZ}")
            for slug in slugs
            for run in self.RUNS
            for step in self.STEPS
        ]
        self.assertCountEqual(served, held)

    def test_a_variables_items(self):
        for limit in (1, 3, 5, self.HELD):
            with self.subTest(limit=limit):
                self._assert_every_item_once(self._walk({"href": f"{self.items_url}?limit={limit}"}), "fine")

    def test_a_search_by_get(self):
        address = f"{self.search_url}?collections=models/fine/rain&collections=models/coarse/rain&limit=5"
        self._assert_every_item_once(self._walk({"href": address}), "fine", "coarse")

    def test_a_search_by_post_keeps_its_filters(self):
        body = {"collections": ["models/fine/rain", "models/coarse/rain"], "limit": 5}
        pages = self._walk({"method": "POST", "href": self.search_url, "body": body})
        self._assert_every_item_once(pages, "fine", "coarse")

    def test_the_next_link_of_a_post_repeats_the_search(self):
        body = {"collections": ["models/fine/rain"], "datetime": "2026-03-01T06:00:00Z/..", "limit": 2}
        first = self.client.post(self.search_url, body, content_type="application/json").json()
        second = self._ask(self._next(first)).json()
        for page in (first, second):
            link = self._next(page)
            self.assertEqual(link["method"], "POST")
            self.assertEqual(urlsplit(link["href"]).path, self.search_url)
            self.assertEqual(urlsplit(link["href"]).query, "")
            self.assertEqual({name: value for name, value in link["body"].items() if name != "token"}, body)

    def test_the_next_link_of_a_get_carries_one_token(self):
        for page in self._walk({"href": f"{self.items_url}?limit=5&datetime=2026-03-01T00:00:00Z/.."})[:-1]:
            query = parse_qs(urlsplit(self._next(page)["href"]).query)
            self.assertEqual(len(query.pop("token")), 1)
            self.assertEqual(query, {"limit": ["5"], "datetime": ["2026-03-01T00:00:00Z/.."]})

    def test_every_page_says_how_many_match(self):
        body = {"collections": ["models/fine/rain"], "limit": 5}
        walks = (
            {"href": f"{self.items_url}?limit=5"},
            {"href": f"{self.search_url}?collections=models/fine/rain&limit=5"},
            {"method": "POST", "href": self.search_url, "body": body},
        )
        for link in walks:
            with self.subTest(link):
                pages = self._walk(link)
                self.assertEqual([page["numberMatched"] for page in pages], [self.HELD] * 4)
                self.assertEqual([page["context"]["matched"] for page in pages], [self.HELD] * 4)

    def test_only_the_first_page_counts(self):
        for link in ({"href": f"{self.items_url}?limit=5"}, {"href": f"{self.search_url}?limit=5"}):
            with self.subTest(link):
                counts = []
                while link:
                    with CaptureQueriesContext(connection) as queries:
                        page = self._ask(link).json()
                    counts.append(sum("COUNT(" in query["sql"] for query in queries))
                    link = self._next(page)
                self.assertGreater(len(counts), 2)
                self.assertEqual(counts, [1] + [0] * (len(counts) - 1))

    def test_a_blank_token_is_the_first_page(self):
        for url in (self.items_url, self.search_url):
            with self.subTest(url):
                self.assertEqual(
                    self.client.get(url, {"limit": 5, "token": ""}).json()["features"],
                    self.client.get(url, {"limit": 5}).json()["features"],
                )

    def test_a_token_that_cannot_be_read_is_refused(self):
        def token(value):
            return urlsafe_b64encode(value.encode()).decode()

        unreadable = (
            "garbage",
            "é",
            "2026-03-01T06:00:00+00:00",
            token("text"),
            token("2026-03-01T06:00:00+00:00"),
            token("2026-03-01T06:00:00+00:00,1"),
            token("2026-13-01T06:00:00+00:00,1,16"),
            token("2026-03-01T06:00:00,1,16"),
            token("0001-01-01T00:00:00+23:00,1,16"),
            token("2026-03-01T06:00:00+00:00,one,16"),
            token("2026-03-01T06:00:00+00:00,1,many"),
            token("2026-03-01T06:00:00+00:00,1,1,1,16"),
        )
        # A search's names a variable too, and neither is read as the other's.
        self.assertEqual(
            self.client.get(self.items_url, {"token": token("2026-03-01T06:00:00+00:00,1,1,16")}).status_code, 400
        )
        self.assertEqual(
            self.client.get(self.search_url, {"token": token("2026-03-01T06:00:00+00:00,1,16")}).status_code, 400
        )
        for value in unreadable:
            with self.subTest(value):
                self.assertEqual(self.client.get(self.items_url, {"token": value}).status_code, 400)
                self.assertEqual(self.client.get(self.search_url, {"token": value}).status_code, 400)
        for value in (*unreadable, "\ud800", 5, 0, ["a"]):
            with self.subTest(body=value):
                response = self.client.post(self.search_url, {"token": value}, content_type="application/json")
                self.assertEqual(response.status_code, 400)


class STACFilterTests(TestCase):
    """A filter narrows the answer or is refused by name; none is dropped, answering with everything (#1082).

    Three Items a month apart, each in a collection of its own: Kenya's, and one on either side of 180 degrees.
    """

    BOUNDS = {"kenya": [33, -5, 42, 5], "fiji": [175, -20, 179, -10], "samoa": [-175, -15, -171, -10]}
    IDS = {"kenya": "20260401T000000Z", "fiji": "20260501T000000Z", "samoa": "20260601T000000Z"}
    ALL = ["fiji", "kenya", "samoa"]
    KENYA_RING = [[34, -1], [40, -1], [40, 1], [34, 1], [34, -1]]
    PACIFIC_RING = [[-150, -1], [-140, -1], [-140, 1], [-150, 1], [-150, -1]]

    @classmethod
    def setUpTestData(cls):
        catalog = Catalog.objects.create(
            organisation=make_organisation(), name="Rain", slug="rain", file_format="geotiff"
        )
        unit, _ = Unit.objects.get_or_create(name="Metre", defaults={"symbol": "m"})
        for month, (slug, bounds) in enumerate(cls.BOUNDS.items(), start=4):
            collection = Collection.objects.create(
                catalog=catalog, name=slug, slug=slug, visibility=Collection.Visibility.PUBLIC
            )
            variable = Variable.objects.create(
                collection=collection, slug="total", name="total", source_unit=unit, unit=unit, value_min=0, value_max=9
            )
            item = Item.objects.create(collection=collection, time=datetime(2026, month, 1, tzinfo=UTC), bounds=bounds)
            Asset.objects.create(item=item, variable=variable, href=f"{slug}.tif", format=Asset.Format.COG)

    def setUp(self):
        dial_org(self.client)
        self.search_url = reverse("stac:search")
        self.items_url = reverse("stac:items", args=["rain", "kenya", "total"])

    def _get(self, **params):
        return self.client.get(self.search_url, params)

    def _items(self, **params):
        """The items of Kenya's variable."""
        return self.client.get(self.items_url, params)

    def _post(self, body):
        return self.client.post(self.search_url, json.dumps(body), content_type="application/json")

    def _found(self, response):
        self.assertEqual(response.status_code, 200, response.content)
        page = response.json()
        self.assertEqual(page["numberMatched"], len(page["features"]))
        return sorted(feature["collection"].split("/")[1] for feature in page["features"])

    def _assert_refused(self, response, name):
        self.assertEqual(response.status_code, 400, response.content)
        self.assertIn(f"`{name}`", response.json()["detail"])

    # -- ids and collections ---------------------------------------------------------------------------------------

    def test_ids_by_get_are_separated_by_commas_or_repeated(self):
        two = [self.IDS["kenya"], self.IDS["fiji"]]
        self.assertEqual(self._found(self._get(ids=",".join(two))), ["fiji", "kenya"])
        self.assertEqual(self._found(self._get(ids=two)), ["fiji", "kenya"])

    def test_ids_naming_no_item_find_nothing(self):
        for value in ("garbage", "20260402T000000Z", "20261301T000000Z", "garbage,rubbish", ","):
            with self.subTest(value):
                self.assertEqual(self._found(self._get(ids=value)), [])
                self.assertEqual(self._found(self._items(ids=value)), [])
                self.assertEqual(self._found(self._post({"ids": value.split(",")})), [])

    def test_a_blank_list_of_ids_in_an_address_is_not_asked(self):
        for name in ("ids", "collections"):
            with self.subTest(name):
                self.assertEqual(self._found(self._get(**{name: ""})), self.ALL)
                self.assertEqual(self._found(self._items(**{name: ""})), ["kenya"])

    def test_a_variables_items_are_narrowed_by_ids(self):
        self.assertEqual(self._found(self._items(ids=f"{self.IDS['kenya']},garbage")), ["kenya"])
        self.assertEqual(self._found(self._items(ids=self.IDS["fiji"])), [])

    def test_collections_by_get_are_separated_by_commas_or_repeated(self):
        two = ["rain/kenya/total", "rain/fiji/total"]
        self.assertEqual(self._found(self._get(collections=",".join(two))), ["fiji", "kenya"])
        self.assertEqual(self._found(self._get(collections=two)), ["fiji", "kenya"])
        self.assertEqual(self._found(self._get(collections="rain/kenya/total,rain/nope/total")), ["kenya"])

    # -- datetime --------------------------------------------------------------------------------------------------

    def test_a_datetime_is_an_instant_or_a_range(self):
        for value, expected in (
            ("2026-05-01T00:00:00Z", ["fiji"]),
            ("2026-05-01T00:00:00.000Z", ["fiji"]),
            ("2026-05-01t00:00:00z", ["fiji"]),
            ("2026-05-01T03:00:00+03:00", ["fiji"]),
            ("2026-05-01", ["fiji"]),
            ("2026-04-15T00:00:00Z/2026-05-15T00:00:00Z", ["fiji"]),
            ("2026-04-15T00:00:00Z/..", ["fiji", "samoa"]),
            ("/2026-05-01T00:00:00Z", ["fiji", "kenya"]),
        ):
            with self.subTest(value):
                self.assertEqual(self._found(self._get(datetime=value)), expected)
                self.assertEqual(self._found(self._post({"datetime": value})), expected)

    def test_a_day_with_no_time_is_the_whole_of_that_day(self):
        kenya = Item.objects.get(collection__slug="kenya")
        Item.objects.filter(pk=kenya.pk).update(time=datetime(2026, 4, 1, 23, 59, 59, tzinfo=UTC))
        for value, expected in (
            ("2026-04-01", ["kenya"]),
            ("2026-04-01/2026-04-01", ["kenya"]),
            ("../2026-04-01", ["kenya"]),
            ("2026-04-01/..", self.ALL),
            ("2026-03-31", []),
            ("2026-04-02", []),
            ("../2026-03-31", []),
            ("2026-04-02/..", ["fiji", "samoa"]),
            ("2026-04-01T00:00:00Z", []),
            ("../2026-04-01T00:00:00Z", []),
            ("../2026-04-01T23:59:59Z", ["kenya"]),
        ):
            with self.subTest(value):
                self.assertEqual(self._found(self._get(datetime=value)), expected)
                self.assertEqual(self._found(self._post({"datetime": value})), expected)
                self.assertEqual(self._found(self._items(datetime=value)), [c for c in expected if c == "kenya"])

    def test_a_datetime_that_cannot_be_read_is_refused(self):
        unreadable = (
            "2026",
            "2026-05",
            "2026-13",
            "2026-02-30T00:00:00Z",
            "2026-05-01T00:00:00 00:00",
            "0001-01-01T00:00:00+23:00",
            "yesterday",
            "2026-05/2026-06",
            "2026-05-01T00:00:00Z/soon",
            "2026-05-01/2026-06-01/2026-07-01",
        )
        for value in unreadable:
            with self.subTest(value):
                self._assert_refused(self._get(datetime=value), "datetime")
                self._assert_refused(self.client.get(self.items_url, {"datetime": value}), "datetime")
                self._assert_refused(self._post({"datetime": value}), "datetime")
        for value in (5, 0, False, ["2026-05-01T00:00:00Z"], {"a": 1}, "\ud800"):
            with self.subTest(body=value):
                self._assert_refused(self._post({"datetime": value}), "datetime")

    # -- bbox ------------------------------------------------------------------------------------------------------

    def test_a_bbox_of_six_numbers_is_read_without_its_heights(self):
        for box, expected in (([30, -10, 0, 45, 10, 100], ["kenya"]), ([-150, -10, 0, -140, 10, 100], [])):
            with self.subTest(box):
                self.assertEqual(self._found(self._get(bbox=",".join(map(str, box)))), expected)
                self.assertEqual(self._found(self._post({"bbox": box})), expected)

    def test_a_bbox_whose_west_is_past_its_east_crosses_180(self):
        for box, expected in (
            ([170, -20, -170, 0], ["fiji", "samoa"]),
            ([170, -20, 0, -170, 0, 100], ["fiji", "samoa"]),
            ([178, -20, -178, 0], ["fiji"]),
            ([170, 0, -170, 20], []),
            ([170, -20, 180, 0], ["fiji"]),
        ):
            with self.subTest(box):
                self.assertEqual(self._found(self._get(bbox=",".join(map(str, box)))), expected)
                self.assertEqual(self._found(self._post({"bbox": box})), expected)
        items = {"bbox": "170,-20,-170,0"}
        for slug, matched in (("fiji", 1), ("samoa", 1), ("kenya", 0)):
            with self.subTest(slug):
                page = self.client.get(reverse("stac:items", args=["rain", slug, "total"]), items).json()
                self.assertEqual(page["numberMatched"], matched)

    def test_a_bbox_that_cannot_be_read_is_refused(self):
        for value in ("1,2,3", "1,2,3,4,5", "a,b,c,d", "1,2,,4", "nan,0,1,1", "0,0,inf,1", "0,10,10,0", "[0,0,1,1]"):
            with self.subTest(value):
                self._assert_refused(self._get(bbox=value), "bbox")
                self._assert_refused(self.client.get(self.items_url, {"bbox": value}), "bbox")
                self._assert_refused(self._post({"bbox": value}), "bbox")
        for value in (5, 0, [1, 2, 3], [[0, 0], [1, 1]], [0, 0, None, 1], [0, 0, 10**400, 1], {"west": 0}):
            with self.subTest(body=value):
                self._assert_refused(self._post({"bbox": value}), "bbox")

    # -- intersects ------------------------------------------------------------------------------------------------

    def test_intersects_is_read_by_get_and_by_post(self):
        for geometry, expected in (
            ({"type": "Point", "coordinates": [37, 1]}, ["kenya"]),
            ({"type": "Point", "coordinates": [37, 1, 1600]}, ["kenya"]),
            ({"type": "Point", "coordinates": [-145, 0]}, []),
            ({"type": "Polygon", "coordinates": [self.KENYA_RING]}, ["kenya"]),
            ({"type": "Polygon", "coordinates": [self.PACIFIC_RING]}, []),
        ):
            with self.subTest(geometry):
                self.assertEqual(self._found(self._get(intersects=json.dumps(geometry))), expected)
                self.assertEqual(self._found(self._post({"intersects": geometry})), expected)
                self.assertEqual(self._found(self._items(intersects=json.dumps(geometry))), expected)

    def test_an_intersects_that_cannot_be_read_or_is_not_supported_is_refused(self):
        for geometry in (
            {"type": "MultiPolygon", "coordinates": [[self.PACIFIC_RING]]},
            {"type": "LineString", "coordinates": self.KENYA_RING},
            {"type": "Feature", "geometry": {"type": "Point", "coordinates": [37, 1]}},
            {"type": ["Point"], "coordinates": [37, 1]},
            {"type": "Polygon"},
            {"type": "Polygon", "coordinates": []},
            {"type": "Polygon", "coordinates": [[]]},
            {"type": "Polygon", "coordinates": [[37, 1], [38, 2]]},
            {"type": "Polygon", "coordinates": 5},
            {"type": "Point", "coordinates": []},
            {"type": "Point", "coordinates": [37]},
            {"type": "Point", "coordinates": ["a", "b"]},
            {"type": "Point", "coordinates": None},
            {},
            [],
            5,
        ):
            with self.subTest(geometry):
                self._assert_refused(self._get(intersects=json.dumps(geometry)), "intersects")
                self._assert_refused(self._post({"intersects": geometry}), "intersects")
                self._assert_refused(self._items(intersects=json.dumps(geometry)), "intersects")
        self._assert_refused(self._get(intersects="POINT(37 1)"), "intersects")
        endless = '{"intersects": {"type": "Point", "coordinates": [1e999, 0]}}'
        self._assert_refused(self.client.post(self.search_url, endless, content_type="application/json"), "intersects")

    # -- the body --------------------------------------------------------------------------------------------------

    def test_a_body_that_is_no_object_is_refused(self):
        for body in ([], [{"limit": 1}], "text", 5, None):
            with self.subTest(body):
                self.assertEqual(self._post(body).status_code, 400)

    def test_ids_and_collections_that_are_not_lists_of_text_are_refused(self):
        for name in ("ids", "collections"):
            for value in ([1], [None], [["a"]], "a", 5, 0, {"a": 1}, ["\ud800"], ["\x00"]):
                with self.subTest(name, value=value):
                    self._assert_refused(self._post({name: value}), name)
            self._assert_refused(self._get(**{name: "\x00"}), name)

    def test_a_limit_that_is_no_number_is_refused(self):
        for value in ("many", "1.5"):
            with self.subTest(value):
                self._assert_refused(self._get(limit=value), "limit")
                self._assert_refused(self.client.get(self.items_url, {"limit": value}), "limit")
        for body in ('{"limit": 1e999}', '{"limit": "many"}', '{"limit": [1]}'):
            with self.subTest(body):
                response = self.client.post(self.search_url, body, content_type="application/json")
                self._assert_refused(response, "limit")

    # -- what is not supported -------------------------------------------------------------------------------------

    def test_a_filter_is_refused(self):
        self._assert_refused(self._get(**{"filter": "id = 'nope'", "filter-lang": "cql2-text"}), "filter")
        self._assert_refused(self.client.get(self.items_url, {"filter": "id = 'nope'"}), "filter")
        expression = {"op": "=", "args": [{"property": "id"}, "nope"]}
        self._assert_refused(self._post({"filter": expression, "filter-lang": "cql2-json"}), "filter")

    def test_a_query_is_refused(self):
        self._assert_refused(self._get(query='{"id": {"eq": "nope"}}'), "query")
        self._assert_refused(self._items(query='{"id": {"eq": "nope"}}'), "query")
        self._assert_refused(self._post({"query": {"id": {"eq": "nope"}}}), "query")

    def test_no_document_claims_the_filter_extension(self):
        for name in ("stac:conformance", "stac:landing"):
            with self.subTest(name):
                classes = self.client.get(reverse(name)).json()["conformsTo"]
                self.assertIn("https://api.stacspec.org/v1.0.0/item-search", classes)
                self.assertEqual([uri for uri in classes if "filter" in uri], [])

    def test_what_clients_send_unasked_is_not_refused(self):
        """Parameters left empty, and those of extensions that would not narrow the answer, change nothing."""
        for params in (
            {"datetime": "", "bbox": "", "intersects": "", "limit": "", "token": "", "filter": "", "query": ""},
            {"filter-lang": "cql2-text", "sortby": "-properties.datetime", "fields": "id", "limit": "100"},
            {"limit": "5000"},
        ):
            with self.subTest(params):
                self.assertEqual(self._found(self._get(**params)), self.ALL)
                self.assertEqual(self._found(self.client.get(self.items_url, params)), ["kenya"])
        names = ("collections", "ids", "bbox", "datetime", "intersects", "limit", "token", "filter", "query")
        for body in (
            {},
            dict.fromkeys(names),
            dict.fromkeys(names, ""),
            {"collections": [], "ids": [], "bbox": [], "filter": {}},
            {"filter-lang": "cql2-json", "sortby": [{"field": "id", "direction": "asc"}], "fields": {}, "query": {}},
        ):
            with self.subTest(body):
                self.assertEqual(self._found(self._post(body)), self.ALL)
        self.assertEqual(self._found(self.client.post(self.search_url, content_type="application/json")), self.ALL)


class STACLinksTests(TestCase):
    """An id or a link served leads to what it names (#1082).

    Two catalogs, each with a forecast of rain and wind: rain has no step 0, as a run's total has none.
    """

    RUN = datetime(2026, 3, 1, tzinfo=UTC)
    STEP_0, STEP_6 = STEPS = ("20260301T000000Z_20260301T000000Z", "20260301T000000Z_20260301T060000Z")
    #: Every Feature a search of everything finds.
    ALL = [
        ("gfs/forecast/rain", STEP_6),
        ("gfs/forecast/wind", STEP_0),
        ("gfs/forecast/wind", STEP_6),
        ("icon/forecast/rain", STEP_6),
        ("icon/forecast/wind", STEP_0),
        ("icon/forecast/wind", STEP_6),
    ]

    @classmethod
    def setUpTestData(cls):
        cls.organisation = make_organisation()
        cls.unit, _ = Unit.objects.get_or_create(name="Metre", defaults={"symbol": "m"})
        for slug in ("gfs", "icon"):
            cls._make_forecast(slug)

    @classmethod
    def _make_forecast(cls, slug, organisation=None, **collection):
        catalog = Catalog.objects.create(
            organisation=organisation or cls.organisation, name=slug, slug=slug, file_format="grib2"
        )
        collection = Collection.objects.create(
            catalog=catalog,
            name="Forecast",
            slug="forecast",
            **{"visibility": Collection.Visibility.PUBLIC, "is_forecast": True, **collection},
        )
        variables = [cls._make_variable(collection, name) for name in ("rain", "wind")]
        for hours in (0, 6):
            item = Item.objects.create(
                collection=collection, time=cls.RUN + timedelta(hours=hours), reference_time=cls.RUN
            )
            for variable in variables if hours else variables[1:]:
                cls._hold(item, variable)
        collection.recalculate_extent()
        return collection

    @classmethod
    def _make_variable(cls, collection, slug, **fields):
        return Variable.objects.create(
            collection=collection,
            slug=slug,
            name=slug,
            source_unit=cls.unit,
            unit=cls.unit,
            value_min=0,
            value_max=9,
            **fields,
        )

    @staticmethod
    def _hold(item, variable, asset_format=Asset.Format.COG):
        return Asset.objects.create(
            item=item, variable=variable, href=f"{variable.pk}/{item.pk}.{asset_format}", format=asset_format
        )

    def setUp(self):
        dial_org(self.client)

    def _search(self, *collections, **params):
        response = self.client.get(reverse("stac:search"), {"collections": collections, **params})
        self.assertEqual(response.status_code, 200, response.content)
        return response.json()

    def _found(self, *collections, **params):
        page = self._search(*collections, **params)
        self.assertEqual(page["numberMatched"], len(page["features"]))
        self.assertEqual(page["context"]["matched"], len(page["features"]))
        return sorted((feature["collection"], feature["id"]) for feature in page["features"])

    # -- a search's Features (bug 18) ------------------------------------------------------------------------------

    def test_a_search_gives_a_feature_for_each_variable_an_item_holds(self):
        self.assertEqual(self._found(), self.ALL)
        self.assertEqual(self._found("gfs/forecast/rain", "icon/forecast/wind"), [self.ALL[0], *self.ALL[-2:]])

    def test_each_feature_carries_its_own_variables_assets_only(self):
        for feature in self._search()["features"]:
            variable = feature["collection"].split("/")[-1]
            with self.subTest(feature["collection"]):
                self.assertEqual(set(feature["assets"]), {f"{variable}_cog", "thumbnail", f"{variable}_visual"})
                self.assertTrue(feature["properties"]["title"].startswith(f"{variable} (Ref "))

    def test_a_variable_an_item_holds_in_two_formats_is_one_feature(self):
        item = Item.objects.get(collection__catalog__slug="gfs", time=self.RUN)
        self._hold(item, Variable.objects.get(collection=item.collection, slug="wind"), Asset.Format.GEOTIFF)

        self.assertEqual(self._found(), self.ALL)

    def test_a_searchs_pages_give_every_feature_once(self):
        for limit in range(1, len(self.ALL) + 1):
            with self.subTest(limit=limit):
                features, url = [], f"{reverse('stac:search')}?limit={limit}"
                while url:
                    self.assertLess(len(features), len(self.ALL))
                    page = self.client.get(url).json()
                    self.assertEqual(page["numberMatched"], len(self.ALL))
                    features += [(feature["collection"], feature["id"]) for feature in page["features"]]
                    url = next((link["href"] for link in page["links"] if link["rel"] == "next"), None)
                self.assertEqual(sorted(features), self.ALL)

    def test_items_that_lose_their_rows_while_a_page_is_read_do_not_end_the_walk(self):
        # The two newest Items have no row, as if their assets went after the page's Items were chosen.
        collection = Collection.objects.get(catalog__slug="gfs")
        for days in (1, 2):
            Item.objects.create(collection=collection, time=self.RUN + timedelta(days=days), reference_time=self.RUN)
        # One row to each other Item, so that these leave the page short.
        rows = Item.objects.filter(assets__variable__slug="wind").annotate(variable_pk=F("assets__variable"))
        self.assertEqual(rows.count(), 4)

        found, token = [], None
        while True:
            page = paginate(rows, limit=1, token=token, key=FEATURE_KEY, items=Item.objects.all())
            found += [(row.pk, row.variable_pk) for row in page.rows]
            token = page.next_token
            if token is None:
                break

        self.assertCountEqual(found, rows.values_list("pk", "variable_pk"))

    def test_more_features_and_variables_make_no_more_queries(self):
        def queries(url):
            with CaptureQueriesContext(connection) as captured:
                self.assertEqual(self.client.get(url).status_code, 200)
            return len(captured)

        collection = Collection.objects.get(catalog__slug="gfs")
        # A vector's files are restricted when those of its u or v are, which its siblings say.
        vector = self._make_variable(
            collection,
            "gust",
            transform_type="vector_magnitude",
            sources=[("u_component", {"source_name": "u"}), ("v_component", {"source_name": "v"})],
        )
        item = Item.objects.create(collection=collection, time=self.RUN + timedelta(days=1), reference_time=self.RUN)
        self._hold(item, vector)
        urls = [reverse("stac:search"), reverse("stac:items", args=["gfs", "forecast", "gust"]) + "?include_past=true"]
        before = [queries(url) for url in urls]
        for n in range(5):
            item = Item.objects.create(
                collection=collection, time=self.RUN + timedelta(days=2 + n), reference_time=self.RUN
            )
            self._hold(item, vector)
            self._hold(item, self._make_variable(collection, f"more-{n}"))

        self.assertEqual([queries(url) for url in urls], before)

    # -- ids (bugs 19 and 24) --------------------------------------------------------------------------------------

    def test_a_collection_is_named_by_its_catalog_too(self):
        for catalog in ("gfs", "icon"):
            listed = self.client.get(reverse("stac:collection-list", args=[catalog])).json()["collections"]
            detail = self.client.get(reverse("stac:collection-detail", args=[catalog, "forecast", "rain"])).json()
            items = self.client.get(reverse("stac:items", args=[catalog, "forecast", "rain"]), {"include_past": "true"})
            with self.subTest(catalog):
                self.assertEqual({one["id"] for one in listed}, {f"{catalog}/forecast/{v}" for v in ("rain", "wind")})
                self.assertEqual(detail["id"], f"{catalog}/forecast/rain")
                self.assertEqual({one["collection"] for one in items.json()["features"]}, {detail["id"]})

    def test_the_queryables_name_a_catalogs_collections_by_their_ids(self):
        body = self.client.get(reverse("stac:catalog-queryables", args=["gfs"])).json()
        self.assertCountEqual(body["properties"]["collection"]["enum"], ["gfs/forecast/rain", "gfs/forecast/wind"])

    def test_every_id_listed_can_be_searched(self):
        found = {
            collection["id"]: self._found(collection["id"])
            for url in (
                reverse("stac:catalog-list"),
                *(reverse("stac:collection-list", args=[catalog]) for catalog in ("gfs", "icon")),
            )
            for collection in self.client.get(url).json()["collections"]
        }
        self.assertEqual(
            found,
            {
                **{catalog: [one for one in self.ALL if one[0].startswith(catalog)] for catalog in ("gfs", "icon")},
                **{
                    f"{catalog}/forecast/{variable}": [
                        one for one in self.ALL if one[0] == f"{catalog}/forecast/{variable}"
                    ]
                    for catalog in ("gfs", "icon")
                    for variable in ("rain", "wind")
                },
            },
        )

    def test_the_older_ids_are_still_read(self):
        self.assertEqual(self._found("forecast/rain"), [one for one in self.ALL if one[0].endswith("rain")])
        self.assertEqual(self._found("gfs/rain"), self.ALL[:1])
        self.assertEqual(self._found("rain"), [one for one in self.ALL if one[0].endswith("rain")])

    def test_an_id_that_names_a_catalog_and_a_variable_is_the_catalogs(self):
        collection = Collection.objects.get(catalog__slug="icon")
        named = self._make_variable(collection, "gfs")
        self._hold(Item.objects.filter(collection=collection).first(), named)

        self.assertEqual(self._found("gfs"), self.ALL[:3])
        # The catalog is still listed when it has nothing to show, so its id is not read as the variable's.
        Collection.objects.filter(catalog__slug="gfs").update(visibility=Collection.Visibility.PRIVATE)
        self.assertEqual(self._found("gfs"), [])

    def test_no_id_reaches_what_the_caller_may_not_see(self):
        self._make_forecast("ecmwf", visibility=Collection.Visibility.PRIVATE)
        self._make_forecast("raw", visibility=Collection.Visibility.INTERNAL)
        self._make_forecast("uganda", organisation=make_organisation("uganda"))
        for name in ("ecmwf", "raw", "uganda"):
            for collection_id in (name, f"{name}/rain", f"{name}/forecast/rain"):
                with self.subTest(collection_id):
                    self.assertEqual(self._found(collection_id), [])
        for collection_id in ("rain", "forecast/rain"):
            with self.subTest(collection_id):
                self.assertEqual(self._found(collection_id), [one for one in self.ALL if one[0].endswith("rain")])
        self.assertEqual(self._found(), self.ALL)

    def test_a_members_search_by_catalog_finds_its_private_items(self):
        self._make_forecast("ecmwf", visibility=Collection.Visibility.PRIVATE)
        user = get_user_model().objects.create_user("wanjiru", password="pw")
        join_org(user, self.organisation.slug)
        self.client.force_login(user)

        self.assertEqual(len(self._found("ecmwf")), 3)

    # -- items a variable is in (bug 20) ---------------------------------------------------------------------------

    def test_a_variables_items_are_those_that_hold_it(self):
        for variable, steps in (("rain", self.STEPS[1:]), ("wind", self.STEPS)):
            url = reverse("stac:items", args=["gfs", "forecast", variable])
            page = self.client.get(url, {"include_past": "true"}).json()
            with self.subTest(variable):
                self.assertEqual(sorted(feature["id"] for feature in page["features"]), list(steps))
                self.assertEqual(page["numberMatched"], len(steps))
                self.assertEqual(page["context"]["matched"], len(steps))

    def test_a_collections_interval_is_that_of_the_items_that_hold_it(self):
        first, last = "2026-03-01T00:00:00+00:00", "2026-03-01T06:00:00+00:00"
        never = self._make_variable(Collection.objects.get(catalog__slug="gfs"), "never")
        listed = self.client.get(reverse("stac:collection-list", args=["gfs"])).json()["collections"]
        intervals = {one["id"].split("/")[-1]: one["extent"]["temporal"]["interval"] for one in listed}
        self.assertEqual(intervals, {"rain": [[last, last]], "wind": [[first, last]], never.slug: [[None, None]]})
        detail = self.client.get(reverse("stac:collection-detail", args=["gfs", "forecast", "rain"])).json()
        self.assertEqual(detail["extent"]["temporal"]["interval"], [[last, last]])

    # -- past items (bug 22) ---------------------------------------------------------------------------------------

    def test_a_past_item_is_served_by_its_id_while_it_exists_and_stays_out_of_the_list(self):
        Collection.objects.update(retain_past_forecasts=False)
        items = reverse("stac:items", args=["gfs", "forecast", "wind"])

        self.assertEqual(self.client.get(items).json()["features"], [])
        for feature in self.client.get(items, {"include_past": "true"}).json()["features"]:
            address = next(link["href"] for link in feature["links"] if link["rel"] == "self")
            response = self.client.get(address)
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.json(), feature)
        Item.objects.all().delete()
        self.assertEqual(self.client.get(f"{items}{self.STEPS[0]}/").status_code, 404)

    # -- links -----------------------------------------------------------------------------------------------------

    def test_the_landing_page_links_the_api_description(self):
        links = self.client.get(reverse("stac:landing")).json()["links"]
        link = next(link for link in links if link["rel"] == "service-desc")
        response = self.client.get(link["href"])
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response["Content-Type"], link["type"])
        self.assertEqual(response.json()["openapi"], "3.0.3")
        for path in response.json()["paths"]:
            with self.subTest(path):
                resolve("/api/stac" + path.replace("{", "").replace("}", ""))

    def test_the_api_description_is_json_to_whoever_asks(self):
        browser = "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8"
        described = "application/vnd.oai.openapi+json;version=3.0"
        for accept in (described, "application/vnd.oai.openapi+json", "application/json", browser, "*/*"):
            with self.subTest(accept):
                response = self.client.get(reverse("stac:openapi"), headers={"accept": accept})
                self.assertEqual(response.status_code, 200)
                self.assertEqual(response["Content-Type"], described)
                self.assertEqual(json.loads(response.content)["openapi"], "3.0.3")

    def test_an_edr_collection_links_the_stac_collection_of_each_active_variable(self):
        self._make_variable(Collection.objects.get(catalog__slug="gfs"), "off", is_active=False)
        links = self.client.get(reverse("edr:collection-detail", args=["gfs.forecast"])).json()["links"]

        self.assertNotIn("canonical", [link["rel"] for link in links])
        related = [link["href"] for link in links if link["rel"] == "related" and "/api/stac/" in link["href"]]
        self.assertCountEqual(
            [self.client.get(href).json()["id"] for href in related], ["gfs/forecast/rain", "gfs/forecast/wind"]
        )

    def test_no_link_is_a_404(self):
        """Every link to this API, asked for in the type it states and followed for as long as they lead on."""
        Collection.objects.filter(catalog__slug="gfs").update(retain_past_forecasts=False)
        self._make_forecast("ecmwf", visibility=Collection.Visibility.PRIVATE)
        self._make_variable(Collection.objects.get(catalog__slug="gfs"), "off", is_active=False)
        waiting = [
            {"href": reverse("stac:landing")},
            {"href": reverse("edr:landing")},
            {"href": f"{reverse('stac:search')}?limit=1"},
            {"href": f"{reverse('stac:items', args=['gfs', 'forecast', 'wind'])}?include_past=true&limit=1"},
            {"href": reverse("stac:search"), "method": "POST", "body": {"limit": 1}},
        ]
        followed, visited = set(), set()
        while waiting:
            link = waiting.pop()
            method, href, body = link.get("method", "GET"), link["href"], link.get("body", {})
            path = urlsplit(href).path
            accept = {"headers": {"accept": link["type"]}} if "type" in link else {}
            key = (method, href, link.get("type"), json.dumps(body, sort_keys=True))
            if key in followed or not path.startswith("/api/"):
                continue
            followed.add(key)
            with self.subTest(method, href=href, rel=link.get("rel")):
                response = (
                    self.client.post(href, body, content_type="application/json", **accept)
                    if method == "POST"
                    else self.client.get(href, **accept)
                )
                self.assertEqual(response.status_code, 200)
            if response.status_code != 200:
                continue
            visited.add(resolve(path).view_name)
            waiting += self._links_in(response.json())
        self.assertLessEqual(
            {
                *(f"stac:{name}" for name in ("landing", "conformance", "openapi", "search", "catalog-list")),
                *(f"stac:{name}" for name in ("catalog-detail", "collection-detail", "items", "item-detail")),
                *(f"edr:{name}" for name in ("landing", "conformance", "collection-list", "collection-detail")),
                "run-list",
            },
            visited,
        )

    def _links_in(self, document):
        """The links of a document and of every one it holds: a list's collections, a page's features."""
        if isinstance(document, list):
            return [link for one in document for link in self._links_in(one)]
        if not isinstance(document, dict):
            return []
        links = document.get("links")
        links = links if isinstance(links, list) else []
        return [*links, *(link for name, one in document.items() if name != "links" for link in self._links_in(one))]
