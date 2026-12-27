"""
Public dataset pages must not surface `internal` collections — they are
derivation intermediates, read by the engine but never served.
"""

import json
import re
from datetime import UTC, datetime, timedelta

from adminboundarymanager.models import AdminBoundary
from django.contrib.auth import get_user_model
from django.contrib.gis.geos import MultiPolygon, Polygon
from django.core.exceptions import ValidationError
from django.db import connection
from django.test import TestCase, override_settings
from django.test.utils import CaptureQueriesContext
from django.urls import reverse

from georiva.core.models import Asset, Catalog, Collection, Item, Variable
from georiva.core.testing import ANALYST_STOPS, make_style
from georiva.organisations.provisioning import provision_organisation
from georiva.organisations.testing import dial_org, make_org_tree, make_organisation
from georiva.organisations.tests.factories import add_member, make_user


def _boundary(*, level, gid):
    """An admin boundary at one level — geometry is irrelevant here, since the
    page asks only whether rows exist, not where they fall."""
    return AdminBoundary.objects.create(
        name_0="Testland",
        gid_0=gid,
        level=level,
        geom=MultiPolygon(Polygon.from_bbox((-170, -80, 170, 80))),
    )


class DatasetVisibilityTests(TestCase):
    def setUp(self):
        # Dataset pages are per organisation and resolved from the Host.
        dial_org(self.client)
        self.catalog = Catalog.objects.create(
            organisation=make_organisation(), name="CMIP6", slug="cmip6", file_format="geotiff"
        )
        Collection.objects.create(
            catalog=self.catalog,
            name="Tas",
            slug="tas",
            visibility=Collection.Visibility.PUBLIC,
        )
        Collection.objects.create(
            catalog=self.catalog,
            name="Tas anomaly",
            slug="tas-anomaly",
            visibility=Collection.Visibility.INTERNAL,
        )

    def test_available_dates_404_for_internal(self):
        ok = self.client.get(reverse("datasets:collection-available-dates", args=["cmip6", "tas"]))
        self.assertEqual(ok.status_code, 200)

        hidden = self.client.get(reverse("datasets:collection-available-dates", args=["cmip6", "tas-anomaly"]))
        self.assertEqual(hidden.status_code, 404)


@override_settings(GEORIVA_BASE_DOMAIN="georiva.test", ALLOWED_HOSTS=["*"])
class ItemDetailMachinePlaneConfigTests(TestCase):
    """The map's config block, which is where Django hands tenancy to the client.

    The item map talks to MinIO and Martin directly — neither of which can see
    the Host that decided which organisation this page belongs to. So the org
    reaches them only through this JSON block, and two things have to hold: it
    must parse (the Martin URL carries query params, and HTML-escaping their
    ``&`` would break ``JSON.parse`` on a page that otherwise looks fine), and
    every address in it must name *this* portal's organisation.
    """

    @classmethod
    def setUpTestData(cls):
        cls.organisation = provision_organisation(name="Kenya Met", slug="kenya")
        from georiva.pages.datasets.models import DatasetsIndexPage

        cls.index = DatasetsIndexPage.objects.descendant_of(cls.organisation.site.root_page).get()

        tree = make_org_tree(cls.organisation)
        cls.catalog = tree["catalog"]
        cls.collection = tree["collection"]
        cls.item = tree["item"]
        cls.variable = tree["variable"]
        # The map only offers the choropleth for a collection that has levels,
        # and only lists an item that has a COG for the active variable.
        Collection.objects.filter(pk=cls.collection.pk).update(
            boundary_stats_timing="on_arrival", boundary_stats_levels=[1]
        )
        cls.collection.refresh_from_db()
        Asset.objects.filter(item=cls.item).update(format=Asset.Format.COG)
        from georiva.core.models import Item

        Item.objects.filter(pk=cls.item.pk).update(bounds=[20.0, -12.0, 52.0, 23.0])
        cls.item.refresh_from_db()

    def setUp(self):
        self.client.defaults["HTTP_HOST"] = "kenya.georiva.test"

    def _config(self):
        url = f"{self.index.url}{self.catalog.slug}/{self.collection.slug}/items/{self.item.pk}/"
        response = self.client.get(url)
        self.assertEqual(response.status_code, 200, url)
        body = response.content.decode()
        start = body.index('id="grItemConfig"')
        start = body.index(">", start) + 1
        raw = body[start : body.index("</script>", start)]
        return json.loads(raw)

    def test_the_config_block_is_parseable_json(self):
        """The `&` in the Martin URL must survive as `&`, not as `&amp;`."""
        self.assertIn("martinBoundaryStatsUrl", self._config())

    def test_the_martin_url_names_this_portals_organisation(self):
        url = self._config()["martinBoundaryStatsUrl"]
        self.assertIn("/martin/boundary_stats/{z}/{x}/{y}?", url)
        self.assertIn("org=kenya", url)
        self.assertIn(f"catalog={self.catalog.slug}", url)
        self.assertIn(f"collection={self.collection.slug}", url)

    def test_texture_urls_are_injected_per_variable(self):
        """The map reads server-built encoded-texture URLs (ADR 0021) — it
        never rebuilds the machine-plane grammar client-side."""
        config = self._config()
        self.assertIn(self.variable.slug, config["textureUrls"])
        url = config["textureUrls"][self.variable.slug]
        self.assertIn(
            f"/titiler/kenya/{self.catalog.slug}/{self.collection.slug}/{self.variable.slug}/encoded-preview.png?",
            url,
        )
        self.assertIn("v=", url)

    def test_the_map_reads_edr_at_the_collections_qualified_id(self):
        # A collection slug is unique only within its catalog (#687).
        self.assertEqual(
            self._config()["edrUrl"],
            f"/api/edr/collections/{self.catalog.slug}.{self.collection.slug}/",
        )

    def test_item_bounds_place_the_overlay(self):
        """The texture is georeferenced by the item's own bounds, not the
        collection extent (a derived collection may have none at all)."""
        self.assertEqual(self._config()["itemBounds"], [20.0, -12.0, 52.0, 23.0])

    def test_the_map_serves_the_default_style_only(self):
        """Dataset pages stay on the default style (ADR 0023): an alternate
        named style must not change the palette the map layer carries."""
        make_style(
            self.variable,
            "official",
            stops=[{"value": 0.0, "color": "#000000"}, {"value": 50.0, "color": "#ffffff"}],
        )
        make_style(self.variable, "analyst", is_default=False, stops=ANALYST_STOPS)
        url = f"{self.index.url}{self.catalog.slug}/{self.collection.slug}/items/{self.item.pk}/"
        response = self.client.get(url)
        self.assertEqual(response.status_code, 200)
        layers = {layer["slug"]: layer for layer in response.context["map_layers"]}
        self.assertEqual(
            layers[self.variable.slug]["palette"],
            [[0.0, [0, 0, 0]], [50.0, [255, 255, 255]]],
        )


@override_settings(GEORIVA_BASE_DOMAIN="georiva.test", ALLOWED_HOSTS=["*"])
class ItemDetailBoundaryAvailabilityTests(TestCase):
    """Where the Boundaries control is offered (ADR 0065 §3).

    At the levels the collection lists that have boundaries loaded, whether or
    not their statistics are computed: picking a level computes them.
    """

    @classmethod
    def setUpTestData(cls):
        cls.organisation = provision_organisation(name="Kenya Met", slug="kenya")
        from georiva.pages.datasets.models import DatasetsIndexPage

        cls.index = DatasetsIndexPage.objects.descendant_of(cls.organisation.site.root_page).get()

        tree = make_org_tree(cls.organisation)
        cls.catalog = tree["catalog"]
        cls.collection = tree["collection"]
        cls.item = tree["item"]
        cls.variable = tree["variable"]

        # A second variable, so "aggregated" can be true of one and false of the
        # other — the case a per-collection flag cannot express.
        from georiva.core.models import Variable

        cls.other_variable = Variable.objects.create(
            collection=cls.collection,
            name="Rainfall",
            slug="rainfall",
            source_unit=cls.variable.unit,
            unit=cls.variable.unit,
            value_min=0,
            value_max=50,
        )
        Asset.objects.create(item=cls.item, variable=cls.other_variable, href="rain.tif")
        Asset.objects.filter(item=cls.item).update(format=Asset.Format.COG)

        Collection.objects.filter(pk=cls.collection.pk).update(
            boundary_stats_timing="on_arrival", boundary_stats_levels=[1, 2]
        )
        cls.collection.refresh_from_db()

        cls.level_1 = _boundary(level=1, gid="TST1")
        cls.level_2 = _boundary(level=2, gid="TST2")

    def setUp(self):
        self.client.defaults["HTTP_HOST"] = "kenya.georiva.test"

    # -- helpers -----------------------------------------------------------

    def _response(self):
        url = f"{self.index.url}{self.catalog.slug}/{self.collection.slug}/items/{self.item.pk}/"
        response = self.client.get(url)
        self.assertEqual(response.status_code, 200, url)
        return response

    def _levels(self):
        return self._response().context["boundary_stats_levels"]

    def _config(self):
        body = self._response().content.decode()
        start = body.index('id="grItemConfig"')
        start = body.index(">", start) + 1
        return json.loads(body[start : body.index("</script>", start)])

    # -- assertions --------------------------------------------------------

    def test_the_map_has_a_button_to_zoom_to_its_data_with_or_without_areas(self):
        button = (
            '<button type="button" class="gr-map-toolbar-btn" id="grZoomToData" title="Zoom to data"'
            ' aria-label="Zoom to data"><i class="bi bi-aspect-ratio" aria-hidden="true"></i></button>'
        )
        self.assertContains(self._response(), button, count=1, html=True)

        Collection.objects.filter(pk=self.collection.pk).update(boundary_stats_timing="off")

        self.assertContains(self._response(), button, count=1, html=True)

    def test_the_picker_names_the_variable_on_the_map(self):
        url = f"{self.index.url}{self.catalog.slug}/{self.collection.slug}/items/{self.item.pk}/"
        for variable in (self.variable, self.other_variable):
            response = self.client.get(url, {"variable": variable.slug})
            self.assertContains(
                response,
                f'<span class="gr-sidebar-filter-current" id="grVariableCurrent">{variable.name}</span>',
                count=1,
                html=True,
            )

    def test_a_tapped_area_has_a_place_only_where_areas_are_offered(self):
        self.assertContains(self._response(), 'id="grTappedArea"', count=1)

        Collection.objects.filter(pk=self.collection.pk).update(boundary_stats_timing="off")

        response = self._response()
        self.assertNotContains(response, 'id="grTappedArea"')
        self.assertContains(response, 'id="grTappedPoint"', count=1)

    def test_the_levels_are_offered_before_anything_is_computed(self):
        from georiva.analysis.zonal_stats.models import BoundaryZonalStats

        response = self._response()

        self.assertEqual(response.context["boundary_stats_levels"], [1, 2])
        self.assertIn('data-mode="boundaries"', response.content.decode())
        # And opening the page computes nothing.
        self.assertFalse(BoundaryZonalStats.objects.exists())

    def test_a_level_with_no_boundaries_loaded_is_not_offered(self):
        self.level_2.delete()

        self.assertEqual(self._levels(), [1])

    def test_a_level_the_collection_does_not_list_is_not_offered(self):
        Collection.objects.filter(pk=self.collection.pk).update(boundary_stats_levels=[1])

        self.assertEqual(self._levels(), [1])

    def test_switching_off_hides_the_map_and_switching_back_shows_it(self):
        collection = Collection.objects.filter(pk=self.collection.pk)

        collection.update(boundary_stats_timing="off")
        self.assertNotIn('data-mode="boundaries"', self._response().content.decode())

        for timing in ("on_view", "on_arrival"):
            collection.update(boundary_stats_timing=timing)
            self.assertEqual(self._levels(), [1, 2])

    def test_a_variable_that_is_off_is_offered_no_level_and_the_others_are(self):
        from georiva.core.models import Variable

        self.variable.sort_order = 1
        self.variable.save()  # first, so the one on the map
        Variable.objects.filter(pk=self.variable.pk).update(has_area_map=False)

        response = self._response()

        self.assertEqual(response.context["active_var_slug"], self.variable.slug)
        self.assertEqual(response.context["boundary_levels_active"], [])
        self.assertEqual(list(self._config()["boundaryAssetsByVariable"]), [self.other_variable.slug])

        Variable.objects.filter(collection=self.collection).update(has_area_map=False)
        self.assertNotIn('data-mode="boundaries"', self._response().content.decode())

    def test_a_variable_drawn_from_a_store_has_an_area_map_and_the_wait_is_explained(self):
        explained = "read from their source"
        self.assertNotIn(explained, self._response().content.decode())

        assets = Asset.objects.filter(variable=self.other_variable)
        assets.update(format=Asset.Format.ZARR, store_array="rain", href="https://data.example.com/gfs.icechunk")

        self.assertEqual(
            set(self._config()["boundaryAssetsByVariable"]), {self.variable.slug, self.other_variable.slug}
        )
        self.assertIn(explained, self._response().content.decode())

    def test_the_config_names_the_asset_of_each_variable(self):
        assets = dict(Asset.objects.filter(item=self.item).values_list("variable__slug", "pk"))

        self.assertEqual(self._config()["boundaryAssetsByVariable"], assets)

    def test_only_a_signed_in_viewer_is_given_a_csrf_token(self):
        self.assertEqual(self._config()["csrfToken"], "")

        self.client.force_login(get_user_model().objects.create_user("viewer", "v@x.com", "pw"))
        self.assertTrue(self._config()["csrfToken"])


@override_settings(GEORIVA_BASE_DOMAIN="georiva.test", ALLOWED_HOSTS=["*"])
class CollectionListingItemLinkTests(TestCase):
    """A card on the items listing opens the item map on the variable it shows.

    The thumbnail is drawn for the sidebar's variable, so the link has to carry
    that variable; otherwise the item page falls back to its first one.
    """

    @classmethod
    def setUpTestData(cls):
        cls.organisation = provision_organisation(name="Kenya Met", slug="kenya")
        from georiva.pages.datasets.models import DatasetsIndexPage

        cls.index = DatasetsIndexPage.objects.descendant_of(cls.organisation.site.root_page).get()

        tree = make_org_tree(cls.organisation)
        cls.catalog = tree["catalog"]
        cls.collection = tree["collection"]
        cls.item = tree["item"]
        cls.variable = tree["variable"]

        from georiva.core.models import Variable

        cls.other_variable = Variable.objects.create(
            collection=cls.collection,
            name="Rainfall",
            slug="rainfall",
            source_unit=cls.variable.unit,
            unit=cls.variable.unit,
            value_min=0,
            value_max=50,
        )
        Asset.objects.create(item=cls.item, variable=cls.other_variable, href="rain.tif")
        Asset.objects.filter(item=cls.item).update(format=Asset.Format.COG)
        Collection.objects.filter(pk=cls.collection.pk).update(visibility=Collection.Visibility.PUBLIC)

    def setUp(self):
        self.client.defaults["HTTP_HOST"] = "kenya.georiva.test"

    def _card_href(self, **params):
        url = f"{self.index.url}{self.catalog.slug}/{self.collection.slug}/"
        response = self.client.get(url, params)
        self.assertEqual(response.status_code, 200, url)
        body = response.content.decode()
        item_path = f"{url}items/{self.item.pk}/"
        start = body.index(item_path)
        return body[start : body.index('"', start)]

    def test_the_card_carries_the_selected_variable(self):
        href = self._card_href(variable=self.other_variable.slug)
        self.assertTrue(href.endswith(f"?variable={self.other_variable.slug}"), href)

    def test_the_edr_button_names_the_collection_by_its_qualified_id(self):
        body = self._page()
        self.assertIn(f'<a href="/api/edr/collections/{self.catalog.slug}.{self.collection.slug}/"', body)
        self.assertNotIn(f'"/api/edr/collections/{self.collection.slug}/"', body)

    def test_the_card_carries_the_default_variable_when_none_is_chosen(self):
        href = self._card_href()
        self.assertIn("?variable=", href)

    def _page(self, **params):
        url = f"{self.index.url}{self.catalog.slug}/{self.collection.slug}/"
        response = self.client.get(url, params)
        self.assertEqual(response.status_code, 200, url)
        return response.content.decode()

    def _panel(self, **params):
        body = self._page(**params)
        panel = body[body.index('<div class="gr-connect">') :]
        return panel[: panel.index('<div class="gr-sidepanel-backdrop"')]

    # -- View in app (ADR 0063) ----------------------------------------------

    def _rendered(self, *answers, **params):
        """The page, with one served app per ``answers`` entry: a function from
        a Variable to its AppLinks, which the app's ``links_for`` maps over."""
        from unittest.mock import patch

        from georiva.core.web_apps import WebAppMount

        def links_for(answer):
            return lambda request, variables: {v.pk: answer(v) for v in variables if answer(v)}

        mounts = [
            WebAppMount(
                plugin=f"app{n}_plugin",
                slug=f"app{n}",
                index=f"app{n}/index.html",
                name=f"App {n}",
                path=f"/app/app{n}/",
                icon="cloud-sun",
                links_for=links_for(answer),
            )
            for n, answer in enumerate(answers)
        ]
        with patch("georiva.pages.home.portal_apps.served_web_apps", return_value=mounts):
            return self._page(**params)

    def _strip(self, body):
        panel = body[body.index('<div class="gr-connect">') :]
        panel = panel[: panel.index('<div class="gr-connect-body"')]
        return panel[panel.index("</details>") :]

    def _sidebar_row(self, body, variable):
        row = body[body.index(f'value="{variable.slug}"') :]
        return row[: row.index("</label>")]

    def test_the_apps_showing_the_variable_are_chips_under_the_header(self):
        from georiva.core.web_apps import AppLink

        body = self._rendered(
            lambda v: [AppLink("Rain", {"quantity": v.slug})],
            lambda v: [AppLink("Wet", {"q": "w"})],
            variable=self.other_variable.slug,
        )
        strip = self._strip(body)

        self.assertIn('class="gr-app-strip"', strip)
        self.assertIn('href="/app/app0/?quantity=rainfall" target="_blank" rel="noopener"', strip)
        self.assertIn('href="/app/app1/?q=w"', strip)
        summary = body[body.index('<summary class="gr-items-variable-header"') :]
        self.assertNotIn("<a ", summary[: summary.index("</summary>")])

    def test_no_app_showing_the_variable_is_no_strip(self):
        body = self._rendered(lambda v: [])

        self.assertNotIn("gr-app-strip", body)
        self.assertIn("gr-connect-toggle", body)

    def test_the_sidebar_marks_each_variable_an_app_shows(self):
        from georiva.core.web_apps import AppLink

        body = self._rendered(lambda v: [AppLink("Rain")] if v.pk == self.other_variable.pk else [])

        self.assertIn("In App 0", self._sidebar_row(body, self.other_variable))
        self.assertNotIn("gr-app-mark", self._sidebar_row(body, self.variable))

    def test_a_variable_in_many_apps_shows_two_marks_and_a_count(self):
        from georiva.core.web_apps import AppLink

        body = self._rendered(*[lambda v: [AppLink("x")]] * 3)
        row = self._sidebar_row(body, self.variable)

        self.assertEqual(row.count('class="gr-app-mark"'), 2)
        self.assertIn("+1", row)
        self.assertIn("In App 0, App 1, App 2", row)

    def test_the_stac_row_points_at_the_selected_variable(self):
        # A STAC Collection is one Variable, so the link needs all three slugs;
        # the two-slug form (catalog/collection) is not a route in the STAC API.
        panel = self._panel(variable=self.other_variable.slug)
        origin = "http://kenya.georiva.test"
        stac_path = f"/api/stac/collections/{self.catalog.slug}/{self.collection.slug}/{self.other_variable.slug}/"
        self.assertIn(f'href="{origin}{stac_path}"', panel)
        self.assertNotIn(f'/api/stac/collections/{self.catalog.slug}/{self.collection.slug}/"', panel)

    def test_a_visitor_selecting_the_text_gets_the_absolute_url(self):
        # The pill's text, the copy button and the open link hold one value, so
        # a hand-selected URL works in a client as well as a copied one.
        panel = self._panel()
        url = f"http://kenya.georiva.test/api/edr/collections/{self.collection.catalog.slug}.{self.collection.slug}/"
        self.assertIn(f'data-copy="{url}"', panel)
        self.assertIn(f'href="{url}"', panel)
        self.assertIn(
            f'<span class="gr-api-pill-origin">http://kenya.georiva.test</span>/api/edr/collections/{self.collection.catalog.slug}.{self.collection.slug}/</code>',
            panel,
        )

    def test_the_header_reports_the_variable_s_item_count(self):
        panel = self._panel(variable=self.other_variable.slug)
        header = panel[: panel.index("</summary>")]
        self.assertIn("Rainfall", header)
        self.assertIn("1 item", header)

    def test_the_panel_lists_stac_wmts_xyz_and_edr(self):
        panel = self._panel()
        for label in ("STAC", "WMTS", "XYZ tiles", "EDR"):
            self.assertIn(f">{label}</span>", panel)
        self.assertIn("/titiler/kenya/wmts", panel)
        self.assertIn(f"/api/edr/collections/{self.collection.catalog.slug}.{self.collection.slug}/", panel)

    def test_xyz_row_is_spelt_in_z_x_y(self):
        panel = self._panel()
        self.assertIn("{z}/{x}/{y}.png", panel)
        self.assertNotIn("{TileMatrix}", panel)

    def test_a_public_collection_carries_no_key(self):
        panel = self._panel()
        self.assertNotIn("api_key", panel)
        self.assertNotIn("YOUR_KEY", panel)

    def test_a_private_collection_carries_the_placeholder_and_note(self):
        Collection.objects.filter(pk=self.collection.pk).update(visibility=Collection.Visibility.PRIVATE)
        member = make_user("connect-member")
        add_member(member, self.organisation)
        self.client.force_login(member)
        panel = self._panel()
        self.assertIn("api_key=YOUR_KEY", panel)
        self.assertIn("This collection is private", panel)

    def test_the_wmts_row_offers_how_to_use_and_ships_its_steps(self):
        body = self._page()
        self.assertIn('data-howto="wmts"', body)
        self.assertIn('id="grHowto-wmts"', body)
        self.assertIn("Add WMS/WMTS Layer", body)

    def test_xyz_row_asks_for_a_time_because_the_tile_route_requires_one(self):
        panel = self._panel()
        self.assertIn("{z}/{x}/{y}.png?time={Time}", panel)
        self.assertNotIn("{Reftime}", panel)

    def _give_the_item_a_run(self):
        Item.objects.filter(pk=self.item.pk).update(reference_time=datetime(2026, 1, 1, tzinfo=UTC))

    def test_a_collection_with_runs_also_asks_for_a_reftime(self):
        self._give_the_item_a_run()
        panel = self._panel()
        self.assertIn("{z}/{x}/{y}.png?time={Time}&amp;reftime={Reftime}", panel)

    def test_runs_are_judged_by_the_data_not_the_forecast_flag(self):
        # A hindcast or reanalysis collection has runs without being a forecast;
        # EDR and WMTS already say so, and the panel has to agree with them.
        self._give_the_item_a_run()
        self.assertFalse(Collection.objects.get(pk=self.collection.pk).is_forecast)
        self.assertIn("{Reftime}", self._panel())

    def test_a_forecast_flag_without_runs_does_not_ask_for_a_reftime(self):
        Collection.objects.filter(pk=self.collection.pk).update(is_forecast=True)
        self.assertNotIn("{Reftime}", self._panel())

    def test_the_xyz_row_offers_its_guide_listing_times_from_edr(self):
        body = self._page(variable=self.other_variable.slug)
        self.assertIn('data-howto="xyz"', body)
        guide = body[body.index('id="grHowto-xyz"') :]
        guide = guide[: guide.index("</template>")]
        self.assertIn(f"/api/edr/collections/{self.collection.catalog.slug}.{self.collection.slug}/", guide)
        self.assertNotIn("/api/stac/", guide)
        self.assertIn("extent.temporal.values", guide)
        self.assertIn('data-tab="leaflet"', guide)
        self.assertIn('data-tab="maplibre"', guide)
        self.assertIn("leafletjs.com", guide)
        self.assertIn("maplibre.org", guide)

    def test_a_guide_for_runs_reads_them_from_edr(self):
        self._give_the_item_a_run()
        body = self._page()
        guide = body[body.index('id="grHowto-xyz"') :]
        guide = guide[: guide.index("</template>")]
        self.assertIn("x-georiva.runs", guide)
        self.assertIn("run.valid_times", guide)

    def _guide(self, name, **params):
        body = self._page(**params)
        guide = body[body.index(f'id="grHowto-{name}"') :]
        return guide[: guide.index("</template>")]

    def test_every_row_has_a_guide(self):
        body = self._page()
        for name in ("stac", "wmts", "xyz", "edr"):
            self.assertIn(f'data-howto="{name}"', body)

    def test_the_stac_guide_reads_this_variable_through_the_items_endpoint(self):
        guide = self._guide("stac", variable=self.other_variable.slug)
        origin = "http://kenya.georiva.test"
        collection_id = f"{self.catalog.slug}/{self.collection.slug}/{self.other_variable.slug}"
        self.assertIn(f'get_collection("{collection_id}")', guide)
        self.assertIn(f"{origin}/api/stac/collections/{collection_id}/items/", guide)
        self.assertIn("/stac-browser/", guide)

    def test_the_stac_guide_does_not_teach_search(self):
        # Search needs a different id from the one the API reports (#582).
        self.assertNotIn("/search", self._guide("stac"))

    def _other_tools(self, **params):
        guide = self._guide("stac", **params)
        section = guide[guide.index("Use it in other tools") :]
        return section[: section.index("Good to know")]

    def test_the_stac_guide_opens_an_open_dataset_in_other_tools_without_a_key(self):
        section = self._other_tools()

        self.assertIn("http://kenya.georiva.test/api/stac/", section)
        self.assertIn("Add Raster Layer", section)
        for about_keys in ("X-API-Key", "api_key", "YOUR_KEY", "API Header"):
            self.assertNotIn(about_keys, section)

    def _make_private(self):
        Collection.objects.filter(pk=self.collection.pk).update(visibility=Collection.Visibility.PRIVATE)
        member = make_user("stac-guide-member")
        add_member(member, self.organisation)
        self.client.force_login(member)

    def assertTeachesBothWaysToSendAKey(self, section):
        self.assertIn("X-API-Key", section)
        self.assertIn("API Header", section)
        self.assertIn("QGIS 4.2", section)
        self.assertIn("GDAL 3.11", section)
        self.assertIn("?api_key=YOUR_KEY", section)
        self.assertIn("saved projects, logs and shared links", section)
        self.assertIn("only to addresses that start with <code>http://kenya.georiva.test</code>", section)

    def test_the_stac_guide_gives_both_ways_to_send_a_key_for_a_restricted_dataset(self):
        Variable.objects.filter(pk=self.variable.pk).update(download_access="restricted")

        section = self._other_tools(variable=self.variable.slug)
        self.assertTeachesBothWaysToSendAKey(section)
        self.assertIn("FILE_ADDRESS?api_key=YOUR_KEY", section)
        self.assertNotIn("X-API-Key", self._other_tools(variable=self.other_variable.slug))

    def test_an_open_variable_of_a_restricted_collection_needs_no_key(self):
        # Its files go through the gate, which lets anyone take them (ADR 0057).
        Collection.objects.filter(pk=self.collection.pk).update(download_access="restricted")
        Variable.objects.filter(pk=self.variable.pk).update(download_access="open")

        self.assertNotIn("YOUR_KEY", self._other_tools(variable=self.variable.slug))
        self.assertTeachesBothWaysToSendAKey(self._other_tools(variable=self.other_variable.slug))

    def test_a_private_dataset_with_open_files_sends_the_key_for_a_file_too(self):
        # Its files are no more public than it is: they go through the gate (#1038).
        self._make_private()

        section = self._other_tools(variable=self.variable.slug)
        self.assertTeachesBothWaysToSendAKey(section)
        self.assertIn("FILE_ADDRESS?api_key=YOUR_KEY", section)
        self.assertNotIn("without one", section)

    def test_a_private_dataset_with_gated_files_sends_the_key_for_a_file_too(self):
        # The gate answers 404 to a caller who cannot see the collection, Open variable or not.
        self._make_private()
        Collection.objects.filter(pk=self.collection.pk).update(download_access="restricted")
        Variable.objects.filter(pk=self.variable.pk).update(download_access="open")

        self.assertIn("FILE_ADDRESS?api_key=YOUR_KEY", self._other_tools(variable=self.variable.slug))

    def test_the_edr_guide_says_data_queries_are_not_there_yet(self):
        guide = self._guide("edr")
        edr_id = f"{self.collection.catalog.slug}.{self.collection.slug}"
        self.assertIn(f"http://kenya.georiva.test/api/edr/collections/{edr_id}/", guide)
        self.assertIn("extent.temporal.values", guide)
        self.assertIn("not available yet", guide)
        self.assertNotIn("x-georiva.runs", guide)

    def test_the_edr_guide_lists_runs_when_the_collection_has_them(self):
        self._give_the_item_a_run()
        self.assertIn("x-georiva.runs", self._guide("edr"))

    def test_the_capabilities_pill_opens_the_same_wmts_guide(self):
        panel = self._panel()
        alt = panel[panel.index("gr-connect-alt") :]
        alt = alt[: alt.index("</div>\n                        </div>")]
        self.assertIn('data-howto="wmts"', alt)

    def test_the_wmts_guide_explains_both_urls(self):
        guide = self._guide("wmts")
        self.assertIn("http://kenya.georiva.test/titiler/kenya/wmts", guide)
        self.assertIn("http://kenya.georiva.test/api/wmts/kenya/WMTSCapabilities.xml", guide)
        self.assertIn("Which URL do I use?", guide)


STORE = "https://data.upstream.example/gfs/v0.1.0.icechunk"


@override_settings(GEORIVA_BASE_DOMAIN="georiva.test", ALLOWED_HOSTS=["*"])
class StoreBackedCollectionPageTests(TestCase):
    """A store-backed collection shows on every public surface (#686).

    Titiler draws a Store asset from its Upstream store (ADR 0044 §9), so the
    pages offer it wherever they offer a COG — but it is not a file, so it is
    never a download: the item page names its store and array instead.
    """

    @classmethod
    def setUpTestData(cls):
        cls.organisation = provision_organisation(name="Kenya Met", slug="kenya")
        from georiva.pages.datasets.models import DatasetsIndexPage

        cls.index = DatasetsIndexPage.objects.descendant_of(cls.organisation.site.root_page).get()
        tree = make_org_tree(cls.organisation)
        cls.catalog = tree["catalog"]
        cls.collection = tree["collection"]
        cls.variable = tree["variable"]
        Collection.objects.filter(pk=cls.collection.pk).update(visibility=Collection.Visibility.PUBLIC)

        cls.cog_item = tree["item"]
        Asset.objects.filter(item=cls.cog_item).update(format=Asset.Format.COG, href="kenya/t2m/2026/03/01/t2m.tif")
        Item.objects.filter(pk=cls.cog_item.pk).update(bounds=[20.0, -12.0, 52.0, 23.0])

        cls.store_item = Item.objects.create(
            collection=cls.collection,
            time=datetime(2025, 11, 16, 6, tzinfo=UTC),
            reference_time=datetime(2025, 11, 16, tzinfo=UTC),
            bounds=[-180.0, -90.0, 180.0, 90.0],
        )
        Asset.objects.create(
            item=cls.store_item,
            variable=cls.variable,
            href=STORE,
            format=Asset.Format.ZARR,
            store_array="temperature_2m",
        )

    def setUp(self):
        self.client.defaults["HTTP_HOST"] = "kenya.georiva.test"

    def _collection_url(self):
        return f"{self.index.url}{self.catalog.slug}/{self.collection.slug}/"

    def _item_page(self, item):
        response = self.client.get(f"{self._collection_url()}items/{item.pk}/")
        self.assertEqual(response.status_code, 200)
        return response.content.decode()

    def _item_config(self, item):
        body = self._item_page(item)
        start = body.index('id="grItemConfig"')
        start = body.index(">", start) + 1
        return json.loads(body[start : body.index("</script>", start)])

    def test_the_dates_picker_lists_the_store_items_dates(self):
        response = self.client.get(
            reverse("datasets:collection-available-dates", args=[self.catalog.slug, self.collection.slug]),
            {"level": "years", "variable": self.variable.slug},
        )
        self.assertEqual(response.json()["values"], [2025, 2026])

    def test_the_listing_shows_both_items_with_tokened_thumbnails(self):
        body = self.client.get(self._collection_url()).content.decode()
        for item in (self.cog_item, self.store_item):
            with self.subTest(item=item.pk):
                self.assertIn(f"{self._collection_url()}items/{item.pk}/", body)
                self.assertIn(f"time={item.time_iso.replace(':', '%3A')}", body)
        thumbnails = re.findall(r'[^"]*/preview\.webp\?[^"]*', body)
        self.assertEqual(len(thumbnails), 2, thumbnails)
        for url in thumbnails:
            # Tokened, so each caches as immutable.
            self.assertIn("v=", url)

    def test_the_item_page_draws_a_store_asset_and_a_cog(self):
        for item in (self.cog_item, self.store_item):
            with self.subTest(item=item.pk):
                self.assertIn(self.variable.slug, self._item_config(item)["textureUrls"])

    def test_a_store_asset_is_not_a_download_and_names_its_store_and_array(self):
        body = self._item_page(self.store_item)
        self.assertNotIn("gr-downloads-btn", body)
        self.assertIn(STORE, body)
        self.assertIn("temperature_2m", body)
        self.assertIn("read from the provider", body)

    def test_a_vector_store_asset_names_the_two_arrays_it_is_computed_from(self):
        speed = Variable.objects.create(
            collection=self.collection,
            slug="wind_speed_10m",
            name="Wind speed 10m",
            source_unit=self.variable.source_unit,
            unit=self.variable.unit,
            transform_type=Variable.TransformType.VECTOR_MAGNITUDE,
            sources=[
                {"type": "u_component", "value": {"source_name": "wind_u_10m"}},
                {"type": "v_component", "value": {"source_name": "wind_v_10m"}},
            ],
        )
        Asset.objects.create(item=self.store_item, variable=speed, href=STORE, format=Asset.Format.ZARR)

        body = self._item_page(self.store_item)

        self.assertIn("wind_u_10m", body)
        self.assertIn("wind_v_10m", body)

    def _open_the_data(self, item, **params):
        response = self.client.get(f"{self._collection_url()}items/{item.pk}/", params)
        self.assertEqual(response.status_code, 200)
        body = response.content.decode()
        at = body.index('class="gr-section gr-open-data"')
        return body[at : body.index("</section>", at)]

    def test_the_store_is_named_once_for_all_its_arrays(self):
        rain = Variable.objects.create(
            collection=self.collection,
            name="Rain",
            slug="rain",
            source_unit=self.variable.source_unit,
            unit=self.variable.unit,
        )
        Asset.objects.create(
            item=self.store_item, variable=rain, href=STORE, format=Asset.Format.ZARR, store_array="rain"
        )
        section = self._open_the_data(self.store_item)
        self.assertEqual(section.count(f'data-copy="{STORE}"'), 1)
        self.assertIn('data-copy="rain"', section)
        self.assertIn('data-copy="temperature_2m"', section)

    def test_the_slice_is_given_as_values(self):
        section = self._open_the_data(self.store_item)
        self.assertIn("2025-11-16T06:00:00Z", section)
        self.assertIn("2025-11-16T00:00:00Z", section)
        self.assertIn("+6h", section)

    def test_an_arrays_selection_is_shown(self):
        Asset.objects.filter(item=self.store_item).update(store_selection={"statistic": "mean"})
        section = " ".join(self._open_the_data(self.store_item).split())
        self.assertRegex(section, r"statistic\s*=\s*mean")

    def test_the_variable_on_the_map_is_marked(self):
        section = self._open_the_data(self.store_item)
        self.assertEqual(section.count("gr-open-data-row--on-map"), 1)
        self.assertIn("on map", section)

    def test_a_row_off_the_map_offers_to_show_it_there(self):
        rain = Variable.objects.create(
            collection=self.collection,
            name="Rain",
            slug="rain",
            source_unit=self.variable.source_unit,
            unit=self.variable.unit,
        )
        Asset.objects.create(
            item=self.store_item, variable=rain, href=STORE, format=Asset.Format.ZARR, store_array="rain"
        )
        section = self._open_the_data(self.store_item, variable=self.variable.slug)
        self.assertIn('data-show-on-map="rain"', section)
        # The row on the map carries one too, hidden behind its tag: the map
        # can switch away from it without a reload.
        self.assertIn(f'data-show-on-map="{self.variable.slug}"', section)

    def test_only_a_variable_the_map_draws_can_be_shown_there(self):
        from georiva.pages.datasets.open_data import store_cards

        asset = Asset.objects.get(item=self.store_item, variable=self.variable)
        (drawn,) = store_cards(self.store_item, [asset], "", {self.variable.slug})[0].rows
        (undrawn,) = store_cards(self.store_item, [asset], "", set())[0].rows
        self.assertTrue(drawn.drawable)
        self.assertFalse(undrawn.drawable)

    def test_the_snippet_opens_the_field_on_the_map(self):
        Asset.objects.filter(item=self.store_item).update(store_selection={"statistic": "mean"})
        section = self._open_the_data(self.store_item)
        self.assertIn("Open in Python", section)
        self.assertIn(f"icechunk.http_storage(&quot;{STORE}&quot;)", section)
        self.assertIn("ds[&quot;temperature_2m&quot;].sel(statistic=&quot;mean&quot;)", section)
        self.assertIn("np.datetime64(&quot;2025-11-16T00:00:00&quot;)", section)
        self.assertIn("field = field.sel(where)", section)
        self.assertIn("np.timedelta64(6, &quot;h&quot;)", section)

    def _downloads(self, item):
        body = self._item_page(item)
        at = body.index('class="gr-section gr-downloads"')
        return body[at : body.index("</section>", at)]

    def test_a_download_row_names_its_format_size_and_link(self):
        Asset.objects.filter(item=self.cog_item).update(file_size=4732378)
        section = self._downloads(self.cog_item)
        asset = Asset.objects.get(item=self.cog_item)
        self.assertIn("COG", section)
        self.assertIn("4.5\xa0MB", section)
        self.assertIn(f'href="{asset.url}"', section)
        self.assertIn(f'data-copy="{asset.url}"', section)
        self.assertIn("gr-open-data-row--on-map", section)

    def test_a_download_offers_python_that_reads_it(self):
        section = self._downloads(self.cog_item)
        asset = Asset.objects.get(item=self.cog_item)
        self.assertIn("Open in Python", section)
        self.assertIn(f"url = &quot;{asset.url}&quot;", section)

    def test_a_remote_download_names_its_host(self):
        Asset.objects.filter(item=self.cog_item).update(href="https://upstream.example/data/t2m.tif")
        section = self._downloads(self.cog_item)
        self.assertIn("upstream.example", section)
        self.assertIn("Remote", section)

    def test_a_cog_is_still_a_download(self):
        body = self._item_page(self.cog_item)
        self.assertIn("gr-downloads-btn", body)
        self.assertNotIn("read from the provider", body)


@override_settings(GEORIVA_BASE_DOMAIN="georiva.test", ALLOWED_HOSTS=["*"])
class VariableOrderTests(TestCase):
    """Variables with no `sort_order` — every harvested collection's, before
    #763 — are listed by name, not in whatever order Postgres finds the rows,
    which a dump and restore or a VACUUM FULL changes (#763)."""

    @classmethod
    def setUpTestData(cls):
        cls.organisation = provision_organisation(name="Kenya Met", slug="kenya")
        from georiva.pages.datasets.models import DatasetsIndexPage

        cls.index = DatasetsIndexPage.objects.descendant_of(cls.organisation.site.root_page).get()
        tree = make_org_tree(cls.organisation, name="Wind speed")
        cls.catalog, cls.collection, cls.item = tree["catalog"], tree["collection"], tree["item"]
        unit = tree["variable"].unit

        from georiva.core.models import Variable

        # Inserted in neither name nor slug order, every `sort_order` NULL.
        for name, slug in (("Pressure", "msl"), ("Air temperature", "t2m"), ("Cloud cover", "tcc")):
            variable = Variable.objects.create(
                collection=cls.collection, name=name, slug=slug, source_unit=unit, unit=unit, value_min=0, value_max=1
            )
            Asset.objects.create(item=cls.item, variable=variable, href=f"{slug}.tif")
        Asset.objects.filter(item=cls.item).update(format=Asset.Format.COG)
        Collection.objects.filter(pk=cls.collection.pk).update(visibility=Collection.Visibility.PUBLIC)
        # "forecast" is the tree's own Variable, named "Wind speed".
        cls.by_name = ["t2m", "tcc", "msl", "forecast"]

    def setUp(self):
        self.client.defaults["HTTP_HOST"] = "kenya.georiva.test"

    def _get(self, suffix=""):
        response = self.client.get(f"{self.index.url}{self.catalog.slug}/{self.collection.slug}/{suffix}")
        self.assertEqual(response.status_code, 200)
        return response.context

    def test_the_collection_page_lists_variables_by_name_and_defaults_to_the_first(self):
        context = self._get()

        self.assertEqual([v.slug for v in context["variables"]], self.by_name)
        self.assertEqual(context["active_var_slug"], "t2m")

    def test_a_sort_order_still_comes_first(self):
        from georiva.core.models import Variable

        Variable.objects.filter(slug="msl").update(sort_order=0)

        context = self._get()

        self.assertEqual([v.slug for v in context["variables"]], ["msl", "t2m", "tcc", "forecast"])
        self.assertEqual(context["active_var_slug"], "msl")

    def test_the_folded_filter_names_the_level_of_the_variable_listed(self):
        from georiva.core.models import Variable

        variable = Variable.objects.get(slug="t2m", collection=self.collection)
        level = {"source_name": "t", "vertical_dimension": "isobaricInhPa", "vertical_value": 850.0}
        variable.sources = [("primary", level)]
        variable.save()

        response = self.client.get(f"{self.index.url}{self.catalog.slug}/{self.collection.slug}/?variable=t2m")

        self.assertContains(response, '<span class="gr-sidebar-filter-current">Air temperature · 850 hPa</span>')

    def test_the_item_page_draws_variables_by_name_and_defaults_to_the_first(self):
        context = self._get(f"items/{self.item.pk}/")

        self.assertEqual([a.variable.slug for a in context["map_assets"]], self.by_name)
        self.assertEqual(context["active_var_slug"], "t2m")


@override_settings(GEORIVA_BASE_DOMAIN="georiva.test", ALLOWED_HOSTS=["*"])
class CollectionItemListingTests(TestCase):
    """The collection page lists the Items that have an asset Titiler can draw
    for the active Variable — each once, newest first, 24 to a page (#764).

    Asked as "has such an asset" rather than joined to the assets, so Postgres
    can read Item in `(collection_id, time)` order and stop at the page's end
    instead of sorting every matching row."""

    @classmethod
    def setUpTestData(cls):
        cls.organisation = provision_organisation(name="Kenya Met", slug="kenya")
        from georiva.pages.datasets.models import DatasetsIndexPage

        cls.index = DatasetsIndexPage.objects.descendant_of(cls.organisation.site.root_page).get()
        tree = make_org_tree(cls.organisation, name="Wind speed")
        cls.catalog, cls.collection = tree["catalog"], tree["collection"]
        tree["item"].delete()
        Collection.objects.filter(pk=cls.collection.pk).update(visibility=Collection.Visibility.PUBLIC)
        unit = tree["variable"].unit

        from georiva.core.models import Variable

        def variable(name, slug):
            return Variable.objects.create(
                collection=cls.collection, name=name, slug=slug, source_unit=unit, unit=unit, value_min=0, value_max=1
            )

        # "Air temperature" sorts first, so it is the page's default Variable.
        t2m, rain = variable("Air temperature", "t2m"), variable("Rainfall", "rain")

        cls.listed = []
        for hour in range(50):
            time = datetime(2026, 3, 1, tzinfo=UTC) + timedelta(hours=hour)
            item = Item.objects.create(collection=cls.collection, time=time)
            kind = hour % 5
            if kind == 0:
                # Only the other Variable.
                Asset.objects.create(item=item, variable=rain, href=f"rain-{hour}.tif", format=Asset.Format.COG)
            elif kind == 1:
                # The active Variable, but in nothing Titiler draws — beside a
                # drawable asset of another: the conditions hold on one asset.
                Asset.objects.create(item=item, variable=t2m, href=f"t2m-{hour}.tif", format=Asset.Format.GEOTIFF)
                Asset.objects.create(item=item, variable=rain, href=f"rain-{hour}.tif", format=Asset.Format.COG)
            elif kind == 2:
                # Two drawable assets for the active Variable: still one card.
                Asset.objects.create(item=item, variable=t2m, href=f"t2m-{hour}.tif", format=Asset.Format.COG)
                Asset.objects.create(
                    item=item, variable=t2m, href=STORE, format=Asset.Format.ZARR, store_array="temperature_2m"
                )
                cls.listed.append(item.pk)
            else:
                Asset.objects.create(item=item, variable=t2m, href=f"t2m-{hour}.tif", format=Asset.Format.COG)
                Asset.objects.create(item=item, variable=rain, href=f"rain-{hour}.tif", format=Asset.Format.COG)
                cls.listed.append(item.pk)
        # Newest first.
        cls.listed.reverse()

    def setUp(self):
        self.client.defaults["HTTP_HOST"] = "kenya.georiva.test"

    def _get(self, **params):
        response = self.client.get(f"{self.index.url}{self.catalog.slug}/{self.collection.slug}/", params)
        self.assertEqual(response.status_code, 200)
        return response.context

    def test_the_items_with_a_drawable_asset_for_the_variable_are_listed_once_newest_first(self):
        first, second = self._get()["items"], self._get(p=2)["items"]

        from georiva.pages.datasets.models import ITEMS_PER_PAGE

        self.assertEqual(len(self.listed), 30)
        self.assertEqual(first.paginator.count, 30)
        self.assertEqual(first.paginator.num_pages, -(-30 // ITEMS_PER_PAGE))
        self.assertEqual([item.pk for item in first] + [item.pk for item in second], self.listed)

    def test_a_run_that_is_no_date_is_no_run_asked_for(self):
        for asked in ("2026-13-45T00:00", "not-a-time"):
            with self.subTest(asked):
                self.assertEqual(self._get(run=asked)["items"].paginator.count, 30)

    def test_a_date_no_calendar_has_does_not_narrow_the_listing(self):
        beyond = "9" * 30
        impossible = ("99999", "0", "10000-01", "0-01", "2026-13", "2026-02-30", beyond, f"{beyond}-01")
        for asked in (*impossible, "2026-03-01T24:00", f"2026-03-01T{beyond}"):
            with self.subTest(asked):
                self.assertEqual(self._get(date=asked)["items"].paginator.count, 30)

    def test_the_first_and_last_years_are_dates_that_hold_nothing(self):
        for asked in ("1", "9999"):
            with self.subTest(asked):
                self.assertEqual(self._get(date=asked)["items"].paginator.count, 0)

    def test_the_listing_and_its_count_do_not_deduplicate_whole_items(self):
        # DISTINCT over every Item column is what forced the sort of every
        # matching row; a forecast's DISTINCT over its run times is not this.
        from django.db import connection
        from django.test.utils import CaptureQueriesContext

        with CaptureQueriesContext(connection) as queries:
            self._get()

        item_table = Item._meta.db_table
        distinct_items = [q["sql"] for q in queries if f'DISTINCT "{item_table}"."id"' in q["sql"]]
        self.assertEqual(distinct_items, [])


class ForecastRunsFixture(TestCase):
    """A public forecast collection with three runs of three lead times each."""

    R1 = datetime(2026, 3, 1, 0, tzinfo=UTC)
    R2 = datetime(2026, 3, 1, 6, tzinfo=UTC)
    R3 = datetime(2026, 3, 1, 12, tzinfo=UTC)
    LEADS = (0, 6, 24)

    @classmethod
    def setUpTestData(cls):
        from georiva.ingestion.models import RunIngestion
        from georiva.pages.datasets.models import DatasetsIndexPage

        cls.organisation = provision_organisation(name="Kenya Met", slug="kenya")
        cls.index = DatasetsIndexPage.objects.descendant_of(cls.organisation.site.root_page).get()
        tree = make_org_tree(cls.organisation, name="Wind speed")
        cls.catalog, cls.collection = tree["catalog"], tree["collection"]
        tree["item"].delete()
        Collection.objects.filter(pk=cls.collection.pk).update(
            visibility=Collection.Visibility.PUBLIC, is_forecast=True
        )
        unit = tree["variable"].unit

        def variable(name, slug):
            return Variable.objects.create(
                collection=cls.collection, name=name, slug=slug, source_unit=unit, unit=unit, value_min=0, value_max=1
            )

        # "Air temperature" sorts first, so it is the page's default Variable.
        t2m, rain, msl = variable("Air temperature", "t2m"), variable("Rainfall", "rain"), variable("Pressure", "msl")

        # R1 and R2 are closed, R3 is still arriving. Rain is only in R1, pressure only in R3.
        held = {cls.R1: (t2m, rain), cls.R2: (t2m,), cls.R3: (t2m, msl)}
        cls.items = {}
        for run, variables in held.items():
            cls.items[run] = []
            for lead in cls.LEADS:
                time = run + timedelta(hours=lead)
                item = Item.objects.create(collection=cls.collection, time=time, reference_time=run)
                for v in variables:
                    Asset.objects.create(item=item, variable=v, href=f"{v.slug}-{item.pk}.tif", format=Asset.Format.COG)
                cls.items[run].append(item.pk)

        closed = RunIngestion.Status.CLOSED
        RunIngestion.objects.create(collection=cls.collection, reference_time=cls.R1, status=closed)
        RunIngestion.objects.create(collection=cls.collection, reference_time=cls.R2, status=closed)
        RunIngestion.objects.create(collection=cls.collection, reference_time=cls.R3, status=RunIngestion.Status.OPEN)

    def setUp(self):
        self.client.defaults["HTTP_HOST"] = "kenya.georiva.test"

    def _get(self, **params):
        response = self.client.get(f"{self.index.url}{self.catalog.slug}/{self.collection.slug}/", params)
        self.assertEqual(response.status_code, 200)
        return response

    def _listed(self, **params):
        return sorted(item.pk for item in self._get(**params).context["items"])


@override_settings(GEORIVA_BASE_DOMAIN="georiva.test", ALLOWED_HOSTS=["*"])
class CollectionsPerPageTests(TestCase):
    """How many catalogs the index lists to a page is an editor's to set; none is not a number of them."""

    @classmethod
    def setUpTestData(cls):
        from georiva.pages.datasets.models import DatasetsIndexPage

        cls.organisation = provision_organisation(name="Kenya Met", slug="kenya")
        cls.index = DatasetsIndexPage.objects.descendant_of(cls.organisation.site.root_page).get()
        cls.catalog = make_org_tree(cls.organisation)["catalog"]

    def test_zero_is_refused(self):
        self.index.collections_per_page = 0
        with self.assertRaises(ValidationError) as refused:
            self.index.full_clean()
        self.assertEqual(list(refused.exception.message_dict), ["collections_per_page"])

        self.index.collections_per_page = 1
        self.index.full_clean()

    def test_an_index_already_holding_zero_lists_its_catalogs(self):
        type(self.index).objects.filter(pk=self.index.pk).update(collections_per_page=0)

        response = self.client.get(self.index.url, HTTP_HOST="kenya.georiva.test")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(list(response.context["catalogs"]), [self.catalog])

    def test_its_pages_are_named_by_page_and_keep_the_filters(self):
        make_org_tree(self.organisation, slug="second")
        type(self.index).objects.filter(pk=self.index.pk).update(collections_per_page=1)

        response = self.client.get(self.index.url, {"q": ""}, HTTP_HOST="kenya.georiva.test")

        self.assertContains(response, "Page 1 of 2")
        self.assertContains(response, 'href="?q=&amp;page=2"')
        self.assertNotContains(response, "&amp;p=2")

    def test_a_filter_nothing_carries_is_still_named_in_its_header(self):
        response = self.client.get(self.index.url, {"topic": "gone"}, HTTP_HOST="kenya.georiva.test")

        self.assertContains(response, '<span class="gr-sidebar-filter-current">gone</span>', html=True)
        self.assertContains(response, '<span class="gr-sidebar-filter-current">All</span>', html=True)


@override_settings(GEORIVA_BASE_DOMAIN="georiva.test", ALLOWED_HOSTS=["*"])
class ForecastDefaultRunTests(ForecastRunsFixture):
    """A forecast collection's page shows one run at a time, the latest complete
    one unless another is asked for. There is no "All runs": the same valid time
    once per run, interleaved, reads as nothing."""

    def test_a_bare_page_lists_the_latest_complete_run(self):
        # R3 is newer, but still arriving.
        self.assertEqual(self._listed(), sorted(self.items[self.R2]))

    def test_without_a_complete_run_the_newest_run_is_listed(self):
        from georiva.ingestion.models import RunIngestion

        RunIngestion.objects.filter(collection=self.collection).update(status=RunIngestion.Status.OPEN)
        self.assertEqual(self._listed(), sorted(self.items[self.R3]))

    def test_each_listed_time_says_its_exact_lead(self):
        Item.objects.filter(pk=self.items[self.R2][1]).update(time=self.R2 + timedelta(minutes=30))

        body = " ".join(self._get().content.decode().split())

        leads = re.findall(r'<i class="bi bi-clock"></i> (\S+) </span>', body)
        self.assertEqual(leads, ["+0h", "+30min", "+24h"])

    def test_an_asked_run_is_listed(self):
        self.assertEqual(self._listed(run=self.R3.isoformat()), sorted(self.items[self.R3]))
        self.assertEqual(self._listed(run=self.R1.isoformat()), sorted(self.items[self.R1]))

    def test_an_empty_run_is_the_default(self):
        self.assertEqual(self._listed(run=""), sorted(self.items[self.R2]))

    def test_a_run_no_longer_there_falls_back_to_the_latest_with_a_notice(self):
        gone = datetime(2026, 2, 1, tzinfo=UTC).isoformat()
        for asked in (gone, "not-a-time"):
            response = self._get(run=asked)
            self.assertEqual(sorted(i.pk for i in response.context["items"]), sorted(self.items[self.R2]), asked)
            self.assertContains(response, "That run is no longer available, showing the latest.")

    def test_a_run_that_is_no_date_falls_back_to_the_latest_with_a_notice(self):
        for asked in ("2026-13-45T00:00", "2026-02-30T00:00:00Z"):
            with self.subTest(asked):
                response = self._get(run=asked)
                self.assertEqual(sorted(i.pk for i in response.context["items"]), sorted(self.items[self.R2]))
                self.assertContains(response, "That run is no longer available, showing the latest.")

    def test_the_default_run_carries_no_notice(self):
        self.assertNotContains(self._get(), "no longer available")

    def test_a_named_variable_opens_the_newest_complete_run_that_has_it(self):
        self.assertEqual(self._listed(variable="rain"), sorted(self.items[self.R1]))

    def test_a_named_variable_in_no_complete_run_opens_the_newest_run_that_has_it(self):
        self.assertEqual(self._listed(variable="msl"), sorted(self.items[self.R3]))

    def test_a_date_narrows_the_run_to_its_times_that_day(self):
        self.assertEqual(self._listed(date="2026-03-02"), [self.items[self.R2][2]])

    def test_a_date_the_run_does_not_reach_says_so(self):
        response = self._get(date="2026-03-05")
        self.assertEqual(len(response.context["items"]), 0)
        self.assertContains(response, "This run has no times on 2026-03-05.")

    def test_the_run_list_has_no_all_runs_and_labels_the_latest_and_the_arriving(self):
        body = self._get().content.decode()
        select = body[body.index('id="grRefTimeFilter"') : body.index("</select>", body.index('id="grRefTimeFilter"'))]
        self.assertNotIn("All runs", select)
        options = re.findall(r'<option value="([^"]*)"\s*(selected)?>\s*([^<]*?)\s*</option>', select)
        self.assertEqual(
            [(value, selected, " ".join(label.split())) for value, selected, label in options],
            [
                (self.R3.isoformat(), "", "01 Mar 2026 12:00 UTC (in progress)"),
                # The default is asked for by no run at all, so changing the
                # Variable re-opens the default for that Variable.
                ("", "selected", "01 Mar 2026 06:00 UTC (latest)"),
                (self.R1.isoformat(), "", "01 Mar 2026 00:00 UTC"),
            ],
        )

    def test_an_asked_run_is_selected(self):
        body = self._get(run=self.R1.isoformat()).content.decode()
        self.assertRegex(body, rf'<option value="{re.escape(self.R1.isoformat())}"\s*selected>')

    def test_a_forecast_collection_without_runs_lists_every_item(self):
        Item.objects.filter(collection=self.collection).exclude(reference_time=self.R1).delete()
        Item.objects.filter(collection=self.collection).update(reference_time=None)
        response = self._get()
        self.assertEqual(sorted(i.pk for i in response.context["items"]), sorted(self.items[self.R1]))
        self.assertNotContains(response, 'id="grRefTimeFilter"')


@override_settings(GEORIVA_BASE_DOMAIN="georiva.test", ALLOWED_HOSTS=["*"])
class ActiveFiltersTests(ForecastRunsFixture):
    """What is listed is said above the cards, so nobody has to scroll to the
    filters to learn which run they are looking at."""

    def _between(self, body, start, end):
        at = body.index(start)
        return " ".join(body[at : body.index(end, at)].split())

    def _active_filters(self, **params):
        body = self._get(**params).content.decode()
        if 'class="gr-items-active-filters"' not in body:
            return None
        return self._between(body, 'class="gr-items-active-filters"', "</ul>")

    def test_the_run_listed_heads_the_cards(self):
        line = self._active_filters()
        self.assertIn("Run · 01 Mar 2026 06:00 UTC", line)
        self.assertIn("latest", line)
        self.assertNotIn("no longer available", line)

    def test_each_filter_is_served_folded_for_a_phone_and_says_what_it_is_set_to(self):
        body = self._get(date="2026-03-01").content.decode()
        for card, said in (("filter-date", "01 Mar 2026"), ("filter-reftime", "01 Mar 2026 06:00 UTC")):
            with self.subTest(card):
                header = self._between(body, f'id="{card}"', "bi-chevron-down")
                self.assertIn('data-narrow="closed"', header)
                self.assertIn(f'<span class="gr-sidebar-filter-current">{said}</span>', header)

    def test_an_arriving_run_says_so(self):
        line = self._active_filters(run=self.R3.isoformat())
        self.assertIn("01 Mar 2026 12:00 UTC", line)
        self.assertIn("in progress", line)
        self.assertNotIn("latest", line)

    def test_a_run_no_longer_there_is_noted_beside_the_run(self):
        line = self._active_filters(run="2026-02-01T00:00:00+00:00")
        self.assertIn("That run is no longer available, showing the latest.", line)

    def test_a_date_is_listed_with_a_way_to_clear_it(self):
        line = self._active_filters(date="2026-03-02", variable="t2m")
        self.assertIn("02 Mar 2026", line)
        clear = re.search(r'<a href="\?([^"]*)"[^>]*aria-label="Clear date"', line)
        self.assertIsNotNone(clear, line)
        self.assertNotIn("date=", clear.group(1))
        self.assertIn("variable=t2m", clear.group(1))

    def test_no_date_no_date_chip(self):
        self.assertNotIn("Clear date", self._active_filters())

    def test_the_date_reads_at_the_granularity_picked(self):
        for picked, shown in (
            ("2026", "2026"),
            ("2026-03", "Mar 2026"),
            ("2026-03-02", "02 Mar 2026"),
            ("2026-03-02T06:00", "02 Mar 2026 06:00 UTC"),
        ):
            self.assertIn(f"{shown} <a", self._active_filters(date=picked), picked)

    def test_a_collection_without_runs_or_a_date_has_no_line(self):
        Collection.objects.filter(pk=self.collection.pk).update(is_forecast=False)
        self.assertIsNone(self._active_filters())


@override_settings(GEORIVA_BASE_DOMAIN="georiva.test", ALLOWED_HOSTS=["*"])
class ItemMapTimeCardTests(ForecastRunsFixture):
    """The item map says which time it draws, above the legend, so the map
    orients without scrolling back to the page header."""

    def _card(self, pk):
        response = self.client.get(f"{self.index.url}{self.catalog.slug}/{self.collection.slug}/items/{pk}/")
        self.assertEqual(response.status_code, 200)
        body = response.content.decode()
        at = body.index('class="gr-map-time"')
        return " ".join(body[at : body.index("</dl>", at)].split())

    @staticmethod
    def _text(card):
        """The card's rows, without the spans that keep each time on one line."""
        return re.sub(r"</?span[^>]*>", "", card)

    def test_a_run_item_shows_its_valid_time_run_and_lead(self):
        card = self._card(self.items[self.R2][2])
        self.assertIn("Valid</dt> <dd>02 Mar 2026 06:00 UTC</dd>", self._text(card))
        self.assertIn("Run</dt> <dd>01 Mar 2026 06:00 UTC</dd>", self._text(card))
        self.assertIn("Lead</dt> <dd>+24h</dd>", card)

    def test_the_run_itself_is_lead_zero(self):
        self.assertIn("Lead</dt> <dd>+0h</dd>", self._card(self.items[self.R2][0]))

    def _header_and_card_leads(self, pk):
        """The lead the page header's chip says, and the map card's."""
        response = self.client.get(f"{self.index.url}{self.catalog.slug}/{self.collection.slug}/items/{pk}/")
        body = " ".join(response.content.decode().split())
        return (
            re.search(r'<i class="bi bi-clock"></i> (\S+) </span>', body).group(1),
            re.search(r"<dt>Lead</dt> <dd>([^<]*)</dd>", body).group(1),
        )

    def test_the_header_and_the_card_say_the_same_exact_lead(self):
        pk = self.items[self.R2][0]
        for minutes, said in ((0, "+0h"), (30, "+30min"), (90, "+1h30min")):
            with self.subTest(said):
                Item.objects.filter(pk=pk).update(time=self.R2 + timedelta(minutes=minutes))
                self.assertEqual(self._header_and_card_leads(pk), (said, said))

    def test_an_item_without_a_run_shows_its_valid_time_only(self):
        pk = self.items[self.R1][0]
        Item.objects.filter(pk=pk).update(reference_time=None)
        card = self._card(pk)
        self.assertIn("Valid</dt>", card)
        self.assertNotIn("Run</dt>", card)
        self.assertNotIn("Lead</dt>", card)

    def test_a_daily_valid_time_carries_no_hour(self):
        Collection.objects.filter(pk=self.collection.pk).update(time_resolution="daily")
        self.assertIn("<dd>02 Mar 2026</dd>", self._text(self._card(self.items[self.R2][2])))


@override_settings(GEORIVA_BASE_DOMAIN="georiva.test", ALLOWED_HOSTS=["*"])
class AppLinkTimeTests(ForecastRunsFixture):
    """An App link opens the app at the time on screen (#958): the dataset page's
    strip at the run the visitor chose, the item page's at the item's run and
    valid time. The app writes them into its own query; core only tells it."""

    @staticmethod
    def _links_for(shown=None):
        """An app showing the Variables slugged ``shown``, or every one."""
        from georiva.core.web_apps import AppLink

        def links_for(request, variables, run=None, time=None):
            query = {"v": "x"}
            if run:
                query["run"] = run.strftime("%Y%m%d%H")
            if time:
                query["time"] = time.strftime("%Y%m%d%H")
            return {v.pk: [AppLink(v.slug, query)] for v in variables if shown is None or v.slug in shown}

        return links_for

    def _body(self, url, shown=None, **params):
        from unittest.mock import patch

        from georiva.core.web_apps import WebAppMount

        mount = WebAppMount(
            "viewer_plugin", "viewer", "viewer/index.html", "Viewer", "/app/viewer/", links_for=self._links_for(shown)
        )
        with patch("georiva.pages.home.portal_apps.served_web_apps", return_value=[mount]):
            response = self.client.get(url, params)
        self.assertEqual(response.status_code, 200)
        return response.content.decode()

    def _strip_hrefs(self, body):
        strip = body[body.index('class="gr-app-strip') :]
        strip = strip[: strip.index("</ul>")]
        return re.findall(r'href="([^"]+)"', strip)

    def _collection_url(self):
        return f"{self.index.url}{self.catalog.slug}/{self.collection.slug}/"

    def test_the_default_run_is_not_named(self):
        """The viewer opens its own latest run; a copied link does not stay on an old one."""
        hrefs = self._strip_hrefs(self._body(self._collection_url()))
        self.assertEqual(hrefs, ["/app/viewer/?v=x"])

    def test_a_chosen_run_is_named(self):
        hrefs = self._strip_hrefs(self._body(self._collection_url(), run=self.R1.isoformat()))
        self.assertEqual(hrefs, ["/app/viewer/?v=x&amp;run=2026030100"])

    def test_a_run_that_is_not_there_is_not_named(self):
        """The page lists its default instead, and says so; the link follows the page."""
        body = self._body(self._collection_url(), run="2020-01-01T00:00:00+00:00")
        self.assertEqual(self._strip_hrefs(body), ["/app/viewer/?v=x"])

    def test_the_item_page_names_the_items_run_and_valid_time(self):
        pk = self.items[self.R2][1]
        body = self._body(f"{self._collection_url()}items/{pk}/")
        self.assertEqual(self._strip_hrefs(body), ["/app/viewer/?v=x&amp;run=2026030106&amp;time=2026030112"])

    def _item_strip(self, pk, shown=None, **params):
        body = self._body(f"{self._collection_url()}items/{pk}/", shown=shown, **params)
        row = 'class="gr-app-strip gr-item-app-strip"'
        if row not in body:
            return None
        strip = body[body.index(row) :]
        return strip[: strip.index("</section>")]

    def test_the_item_page_strip_is_above_the_map(self):
        """Seen before the map, without scrolling past it."""
        body = self._body(f"{self._collection_url()}items/{self.items[self.R1][0]}/")
        self.assertLess(body.index('class="gr-app-strip gr-item-app-strip"'), body.index('class="gr-map-shell"'))

    def test_the_item_page_strip_holds_each_mapped_variables_links_and_shows_the_one_on_the_map(self):
        """The map switches variable in place, so each variable's links are drawn and the active one shown."""
        strip = self._item_strip(self.items[self.R1][0], variable="rain")
        lists = re.findall(r'<ul class="gr-app-strip-chips"[^>]*>', strip)
        self.assertEqual(len(lists), 2, lists)
        self.assertIn('data-variable="rain"', next(tag for tag in lists if "hidden" not in tag))
        self.assertIn('data-variable="t2m"', next(tag for tag in lists if "hidden" in tag))

    def test_a_variable_no_app_shows_keeps_the_row_with_a_line_saying_so(self):
        """The row stays, so the map does not jump as the visitor switches variable."""
        strip = self._item_strip(self.items[self.R1][0], shown={"rain"}, variable="t2m")
        self.assertIn("No app shows Air temperature", strip)
        self.assertEqual(len(re.findall(r'<ul class="gr-app-strip-chips"', strip)), 1)

    def test_no_row_when_no_app_shows_any_variable_on_the_map(self):
        self.assertIsNone(self._item_strip(self.items[self.R1][0], shown=set()))


class StoreSnippetTests(TestCase):
    """The "Open in Python" snippet opens the same field GeoRiva reads: the
    store over HTTP, the feed's confirmed places authorized, the item's slice."""

    def _snippet(self, **kwargs):
        from georiva.pages.datasets.open_data import python_snippet

        given = {
            "href": STORE,
            "pins": {},
            "allow_http": False,
            "paths": ("temperature_2m",),
            "selection": (),
            "transform": "",
            "valid": datetime(2025, 11, 16, 6, tzinfo=UTC),
            "run": datetime(2025, 11, 16, tzinfo=UTC),
        }
        given.update(kwargs)
        return python_snippet(**given)

    def test_without_places_the_store_is_opened_as_it_is(self):
        snippet = self._snippet()
        self.assertIn(f'storage = icechunk.http_storage("{STORE}")', snippet)
        self.assertIn("repo = icechunk.Repository.open(storage)", snippet)
        self.assertNotIn("VirtualChunkContainer", snippet)

    def test_each_confirmed_place_is_authorized_anonymously(self):
        snippet = self._snippet(pins={"s3://bucket/": "us-west-2", "gs://other/": "", "https://host/folder/": ""})
        self.assertIn(
            'icechunk.VirtualChunkContainer("s3://bucket/", icechunk.s3_store(region="us-west-2", anonymous=True))',
            snippet,
        )
        self.assertIn('"s3://bucket/": icechunk.s3_anonymous_credentials(),', snippet)
        self.assertIn('icechunk.VirtualChunkContainer("gs://other/", icechunk.gcs_store())', snippet)
        self.assertIn('"gs://other/": icechunk.gcs_credentials(anonymous=True),', snippet)
        self.assertIn('icechunk.VirtualChunkContainer("https://host/folder/", icechunk.http_store())', snippet)
        self.assertIn("authorize_virtual_chunk_access=credentials", snippet)

    def test_a_trailing_slash_is_dropped_as_the_reader_drops_it(self):
        self.assertIn(f'icechunk.http_storage("{STORE}")', self._snippet(href=STORE + "/"))

    def test_a_plain_http_store_is_allowed_when_the_feed_allows_it(self):
        snippet = self._snippet(href="http://data.example/s.icechunk", allow_http=True)
        self.assertIn('icechunk.http_storage("http://data.example/s.icechunk", opts={"allow_http": "true"})', snippet)

    def test_a_run_is_selected_by_its_reference_time_and_lead(self):
        snippet = self._snippet()
        self.assertIn('run = next(d for d in field.dims if field[d].dtype.kind == "M")', snippet)
        self.assertIn('where = {run: np.datetime64("2025-11-16T00:00:00"), lead: np.timedelta64(6, "h")}', snippet)
        self.assertIn("field = field.sel(where)", snippet)

    def test_a_lead_of_part_hours_is_in_seconds(self):
        snippet = self._snippet(valid=datetime(2025, 11, 16, 0, 30, tzinfo=UTC))
        self.assertIn('np.timedelta64(1800, "s")', snippet)

    def test_a_store_without_runs_is_selected_by_valid_time(self):
        snippet = self._snippet(run=None)
        self.assertIn('where = {time: np.datetime64("2025-11-16T06:00:00")}', snippet)
        self.assertNotIn("lead", snippet)

    def test_a_selection_is_applied_by_value(self):
        snippet = self._snippet(selection=(("statistic", "mean"), ("member", 3)))
        self.assertIn('field = ds["temperature_2m"].sel(statistic="mean", member=3)', snippet)

    def test_an_array_in_a_group_is_opened_from_its_group(self):
        snippet = self._snippet(paths=("surface/temperature_2m",))
        self.assertIn('group="surface"', snippet)
        self.assertIn('ds["temperature_2m"]', snippet)

    def test_a_vector_is_computed_from_u_and_v(self):
        speed = self._snippet(paths=("wind_u_10m", "wind_v_10m"), transform="vector_magnitude")
        self.assertIn('u = ds["wind_u_10m"]', speed)
        self.assertIn('v = ds["wind_v_10m"]', speed)
        self.assertIn("u, v = u.sel(where), v.sel(where)", speed)
        self.assertIn("field = np.hypot(u, v)", speed)
        direction = self._snippet(paths=("wind_u_10m", "wind_v_10m"), transform="vector_direction")
        self.assertIn("field = np.mod(np.degrees(np.arctan2(u, v)) + 180, 360)", direction)

    def test_the_snippet_is_python(self):
        import ast

        for kwargs in (
            {},
            {"run": None},
            {"paths": ("wind_u_10m", "wind_v_10m"), "transform": "vector_magnitude"},
            {"pins": {"s3://bucket/": "us-west-2"}},
        ):
            ast.parse(self._snippet(**kwargs))


@override_settings(GEORIVA_BASE_DOMAIN="georiva.test", ALLOWED_HOSTS=["*"])
class CollectionMetadataSectionTests(ForecastRunsFixture):
    """The collection's metadata is its own section between the header and the
    Items, a table like the item page's, open until folded away."""

    def _body(self):
        return self._get().content.decode()

    def _table(self):
        body = self._body()
        at = body.index('class="gr-meta-table"')
        table = body[at : body.index("</table>", at)]
        rows = re.findall(r"<th[^>]*>(.*?)</th>\s*<td[^>]*>(.*?)</td>", table, re.S)
        return [(re.sub(r"<[^>]+>", "", k).strip(), " ".join(re.sub(r"<[^>]+>", " ", v).split())) for k, v in rows]

    def test_it_sits_between_the_header_and_the_items_open(self):
        body = self._body()
        header_end = body.index("</section>", body.index('class="gr-catalog-header"'))
        details = body.index('<details class="gr-collection-metadata-details" open>')
        items = body.index('<h2 class="gr-section-title">Items</h2>')

        self.assertLess(header_end, details)
        self.assertLess(details, items)
        self.assertNotIn("gr-catalog-meta-grid", body)

    def test_the_rows_in_order(self):
        Collection.objects.filter(pk=self.collection.pk).update(
            time_resolution=Collection.TimeResolution.HOURLY,
            time_start=self.R1,
            time_end=self.R3,
            crs="EPSG:4326",
            bounds=[20.0, -12.0, 52.0, 23.0],
        )
        rows = self._table()

        self.assertEqual(
            [k for k, _ in rows],
            [
                "Time resolution",
                "Time range",
                "Items",
                "CRS",
                "Spatial extent",
                "File format",
                "Status",
                "EDR Collection",
            ],
        )
        values = dict(rows)
        self.assertEqual(values["Time range"], "01 Mar 2026 → 01 Mar 2026")
        self.assertEqual(values["Items"], "9")
        self.assertIn("W 20.0000 S -12.0000 E 52.0000 N 23.0000", values["Spatial extent"])

    def test_the_spatial_extent_copies_in_stac_order(self):
        Collection.objects.filter(pk=self.collection.pk).update(bounds=[20.0, -12.0, 52.0, 23.0])

        self.assertIn('data-copy="20.0,-12.0,52.0,23.0"', self._body())

    def test_the_edr_row_links_the_collections_edr_document(self):
        from georiva.edr.ids import edr_collection_path

        self.assertIn(f'href="{edr_collection_path(self.collection)}"', self._body())

    def test_empty_fields_have_no_row(self):
        Collection.objects.filter(pk=self.collection.pk).update(
            time_resolution="", time_start=None, time_end=None, crs="", bounds=None
        )
        # The page counts the Items, and says their CRS rather than the collection's (#1074, #1077).
        Item.objects.filter(collection=self.collection).delete()
        keys = [k for k, _ in self._table()]

        self.assertEqual(keys, ["File format", "Status", "EDR Collection"])


@override_settings(GEORIVA_BASE_DOMAIN="georiva.test", ALLOWED_HOSTS=["*"])
class ItemTimeseriesRunToggleTests(ForecastRunsFixture):
    """A forecast item's timeseries panel charts the item's own run by default,
    with a toggle to the latest complete run or newest-run-wins (#904). Each
    choice carries the ``reference_time`` the point request sends; the toggling
    itself is JavaScript, checked by hand on the page."""

    def _page(self, pk):
        response = self.client.get(f"{self.index.url}{self.catalog.slug}/{self.collection.slug}/items/{pk}/")
        self.assertEqual(response.status_code, 200)
        return response.content.decode()

    def _choices(self, pk):
        """The toggle's choices, in order: (label, reference_time sent, pressed)."""
        body = self._page(pk)
        buttons = re.findall(r"<button[^>]*\bdata-ts-run=[^>]*>.*?</button>", body, re.S)
        return [
            (
                " ".join(re.sub(r"<[^>]+>", " ", b).split()),
                re.search(r'data-ts-run="([^"]*)"', b).group(1),
                re.search(r'aria-pressed="(true|false)"', b).group(1) == "true",
            )
            for b in buttons
        ]

    def test_a_forecast_item_charts_its_own_run_by_default(self):
        self.assertEqual(
            self._choices(self.items[self.R2][2]),
            [
                ("This run", "2026-03-01T06:00:00Z", True),
                ("Latest complete", "latest", False),
                ("Newest run wins", "", False),
            ],
        )

    def test_an_item_without_a_run_has_no_toggle(self):
        pk = self.items[self.R1][0]
        Item.objects.filter(pk=pk).update(reference_time=None)
        self.assertEqual(self._choices(pk), [])
        self.assertNotIn('id="grTsRunToggle"', self._page(pk))

    def test_the_panel_holds_its_notices_unshown_until_an_answer_calls_for_one(self):
        body = self._page(self.items[self.R2][2])
        self.assertRegex(body, r'id="grTsPeriod" hidden>\s*The full series is too long to chart at once')
        self.assertIn('id="grTsPeriodDates"', body)
        self.assertIn('id="grTsEmpty" hidden>No values at this point.', body)

    def test_each_choice_is_a_run_the_point_api_answers_for(self):
        # No readable assets, so each answer is an empty series that names its run.
        Asset.objects.filter(item__collection=self.collection).delete()
        variable = f"{self.catalog.slug}/{self.collection.slug}/t2m"
        answered = {}
        for label, reference_time, _ in self._choices(self.items[self.R2][2]):
            params = {"variable": variable, "lat": 0, "lon": 0}
            if reference_time:
                params["reference_time"] = reference_time
            response = self.client.get(reverse("timeseries:point"), params)
            self.assertEqual(response.status_code, 200, response.content)
            answered[label] = response.json()["reference_time"]
        self.assertEqual(
            answered,
            {
                "This run": "2026-03-01T06:00:00Z",
                "Latest complete": "2026-03-01T06:00:00Z",  # R3 is still arriving
                "Newest run wins": None,
            },
        )


@override_settings(GEORIVA_BASE_DOMAIN="georiva.test", ALLOWED_HOSTS=["*"])
class ItemMetadataTableTests(ForecastRunsFixture):
    """The item's metadata as a table: its times as copyable values, its space,
    its id and when it was last written, and its STAC JSON last."""

    def _table(self, pk):
        response = self.client.get(f"{self.index.url}{self.catalog.slug}/{self.collection.slug}/items/{pk}/")
        self.assertEqual(response.status_code, 200)
        body = response.content.decode()
        at = body.index('class="gr-meta-table"')
        table = body[at : body.index("</table>", at)]
        rows = re.findall(r"<th[^>]*>(.*?)</th>\s*<td[^>]*>(.*?)</td>", table, re.S)
        return [(re.sub(r"<[^>]+>", "", k).strip(), " ".join(re.sub(r"<[^>]+>", " ", v).split())) for k, v in rows]

    def test_the_rows_in_order(self):
        pk = self.items[self.R2][2]
        Item.objects.filter(pk=pk).update(bounds=[20.0, -12.0, 52.0, 23.0], width=360, height=180)
        rows = dict(self._table(pk))
        self.assertEqual(
            [k for k, _ in self._table(pk)],
            ["Valid time", "Run", "Lead", "Bounding box", "CRS", "Dimensions", "Item ID", "Updated", "STAC Item"],
        )
        self.assertEqual(rows["Valid time"], "2026-03-02T06:00:00Z")
        self.assertEqual(rows["Run"], "2026-03-01T06:00:00Z")
        self.assertEqual(rows["Lead"], "+24h")
        self.assertIn("W 20.0000 S -12.0000 E 52.0000 N 23.0000", rows["Bounding box"])
        self.assertEqual(rows["Item ID"], str(pk))
        self.assertRegex(rows["Updated"], r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$")

    def test_the_bounding_box_copies_in_stac_order(self):
        pk = self.items[self.R2][0]
        Item.objects.filter(pk=pk).update(bounds=[20.0, -12.0, 52.0, 23.0])
        response = self.client.get(f"{self.index.url}{self.catalog.slug}/{self.collection.slug}/items/{pk}/")
        self.assertContains(response, 'data-copy="20.0,-12.0,52.0,23.0"')

    def test_an_item_without_a_run_has_no_run_rows(self):
        pk = self.items[self.R1][0]
        Item.objects.filter(pk=pk).update(reference_time=None)
        keys = [k for k, _ in self._table(pk)]
        self.assertNotIn("Run", keys)
        self.assertNotIn("Lead", keys)
        self.assertNotIn("Bounding box", keys)


@override_settings(GEORIVA_BASE_DOMAIN="georiva.test", ALLOWED_HOSTS=["*"])
class ItemStacLinkTests(ForecastRunsFixture):
    """The item page's STAC Item link opens the item's STAC document for the
    Variable on the map: STAC's Collection is the Variable, and the Item is
    named by its times (#855)."""

    def _page(self, pk, **params):
        url = f"{self.index.url}{self.catalog.slug}/{self.collection.slug}/items/{pk}/"
        response = self.client.get(url, params)
        self.assertEqual(response.status_code, 200)
        return response.content.decode()

    def _stac_href(self, body):
        at = body.index('id="grStacItemLink"')
        tag = body[body.rindex("<a", 0, at) : body.index(">", at)]
        return re.search(r'href="([^"]+)"', tag).group(1)

    def _path(self, variable_slug, item_id):
        return f"/api/stac/collections/{self.catalog.slug}/{self.collection.slug}/{variable_slug}/items/{item_id}/"

    def test_it_links_the_item_for_the_variable_on_the_map(self):
        pk = self.items[self.R1][1]

        self.assertEqual(self._stac_href(self._page(pk)), self._path("t2m", "20260301T000000Z_20260301T060000Z"))
        self.assertEqual(
            self._stac_href(self._page(pk, variable="rain")), self._path("rain", "20260301T000000Z_20260301T060000Z")
        )

    def test_each_variable_on_the_map_has_its_link_for_the_map_to_switch_to(self):
        body = self._page(self.items[self.R1][0])

        at = body.index('id="grStacItemPaths"')
        paths = json.loads(body[body.index(">", at) + 1 : body.index("</script>", at)])
        self.assertEqual(
            paths,
            {
                "t2m": self._path("t2m", "20260301T000000Z_20260301T000000Z"),
                "rain": self._path("rain", "20260301T000000Z_20260301T000000Z"),
            },
        )

    def test_the_link_serves_the_items_stac_document(self):
        href = self._stac_href(self._page(self.items[self.R2][2]))

        response = self.client.get(href)

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["id"], "20260301T060000Z_20260302T060000Z")

    def test_an_item_with_nothing_on_the_map_links_a_variable_it_has(self):
        item = Item.objects.create(collection=self.collection, time=datetime(2026, 3, 5, tzinfo=UTC))
        rain = Variable.objects.get(collection=self.collection, slug="rain")
        Asset.objects.create(item=item, variable=rain, href="rain.tif", format=Asset.Format.GEOTIFF)

        self.assertEqual(self._stac_href(self._page(item.pk)), self._path("rain", "20260305T000000Z"))

    def test_a_past_item_links_its_document_until_retention_deletes_it(self):
        """STAC's lists hide it, and its own document is served while it exists (#1082)."""
        Collection.objects.filter(pk=self.collection.pk).update(retain_past_forecasts=False)

        href = self._stac_href(self._page(self.items[self.R1][0]))

        self.assertEqual(self.client.get(href).status_code, 200)

    def test_an_item_with_no_assets_has_no_stac_link(self):
        item = Item.objects.create(collection=self.collection, time=datetime(2026, 3, 5, tzinfo=UTC))

        self.assertNotIn('id="grStacItemLink"', self._page(item.pk))


class DownloadSnippetTests(TestCase):
    """The download snippet reads the file over HTTP and gives values in the
    page's unit: the bytes hold the source unit (ADR 0046 §18)."""

    def _snippet(self, **kwargs):
        from georiva.pages.datasets.open_data import download_snippet

        given = {"url": "https://files.example/t2m.tif", "scale": 1.0, "offset": 0.0, "source": "K", "unit": "K"}
        given.update(kwargs)
        return download_snippet(**given)

    def test_the_file_is_read_with_nodata_masked(self):
        snippet = self._snippet()
        self.assertIn('url = "https://files.example/t2m.tif"', snippet)
        self.assertIn("with rasterio.open(url) as src:", snippet)
        self.assertIn("field = src.read(1, masked=True)", snippet)

    def test_no_conversion_no_line(self):
        self.assertNotIn("field = field *", self._snippet())

    def test_a_conversion_is_applied_into_the_unit_shown(self):
        snippet = self._snippet(offset=-273.15, unit="°C")
        self.assertIn("field = field * 1.0 + -273.15  # K → °C, the unit shown here", snippet)

    def test_the_snippet_is_python(self):
        import ast

        ast.parse(self._snippet(scale=1000.0, unit="mm", source="m"))


class CardsFixture(ForecastRunsFixture):
    """The forecast fixture, read as the text of the pages its cards are on."""

    def _text(self, url):
        response = self.client.get(url)
        self.assertEqual(response.status_code, 200)
        return " ".join(re.sub(r"<[^>]+>", " ", response.content.decode()).split())

    def _collection(self, slug, *, is_forecast, visibility=Collection.Visibility.PUBLIC, **extent):
        collection = Collection.objects.create(
            catalog=self.catalog, name=slug, slug=slug, is_forecast=is_forecast, visibility=visibility
        )
        Collection.objects.filter(pk=collection.pk).update(**extent)
        return collection

    def _run(self, collection, reference_time):
        from georiva.ingestion.models import RunIngestion

        Item.objects.create(collection=collection, time=reference_time, reference_time=reference_time)
        RunIngestion.objects.create(
            collection=collection, reference_time=reference_time, status=RunIngestion.Status.CLOSED
        )


@override_settings(GEORIVA_BASE_DOMAIN="georiva.test", ALLOWED_HOSTS=["*"])
class CardTimeTests(CardsFixture):
    """A dataset card holding a forecast collection says its latest run, not its
    last valid time, which is days ahead. One holding none says the range its
    data spans."""

    LATEST = "Run 01 Mar 06:00 UTC"

    def _make_climate(self):
        Collection.objects.filter(pk=self.collection.pk).update(
            is_forecast=False,
            time_start=datetime(1981, 1, 1, tzinfo=UTC),
            time_end=datetime(2026, 11, 30, tzinfo=UTC),
        )

    def test_the_datasets_index_card_shows_the_latest_complete_run(self):
        # R3 is newer, but still arriving.
        self.assertIn(self.LATEST, self._text(self.index.url))

    def test_every_card_says_the_run_its_age_and_that_the_source_may_be_ahead_the_same_way(self):
        from django.utils.timesince import timesince

        from georiva.pages.datasets.cards import CardTime

        short = CardTime(run=self.R2).run_age_short
        tooltip = f"The newest complete run on this portal, from {timesince(self.R2, depth=1)} ago."
        for url in (self.index.url, f"{self.index.url}{self.catalog.slug}/"):
            response = self.client.get(url)
            self.assertIn(f"{self.LATEST} · {short} ago", self._text(url), url)
            self.assertContains(response, tooltip)
            self.assertContains(response, "bi-arrow-repeat")

    def test_the_home_page_cards_show_the_latest_complete_run(self):
        from georiva.pages.home.models import FeaturedCatalog

        home = self.organisation.site.root_page.specific
        FeaturedCatalog.objects.create(page=home, catalog=self.catalog)
        # Once under Featured, once under the latest datasets.
        self.assertEqual(self._text(home.url).count(self.LATEST), 2)

    def test_the_catalog_page_collection_card_shows_the_latest_complete_run(self):
        self.assertIn(self.LATEST, self._text(f"{self.index.url}{self.catalog.slug}/"))

    def test_a_catalog_with_any_forecast_collection_shows_a_run_not_a_range(self):
        self._collection(
            "climate",
            is_forecast=False,
            time_start=datetime(1981, 1, 1, tzinfo=UTC),
            time_end=datetime(2026, 11, 30, tzinfo=UTC),
        )
        text = self._text(self.index.url)
        self.assertIn(self.LATEST, text)
        self.assertNotIn("1981", text)

    def test_the_newest_latest_run_across_forecast_collections_is_shown(self):
        self._run(self._collection("gfs-half", is_forecast=True), datetime(2026, 3, 2, 0, tzinfo=UTC))
        self.assertIn("Run 02 Mar 00:00 UTC", self._text(self.index.url))

    def test_a_run_of_a_collection_the_visitor_may_not_see_is_not_shown(self):
        hidden = self._collection("gfs-private", is_forecast=True, visibility=Collection.Visibility.PRIVATE)
        self._run(hidden, datetime(2026, 3, 2, 0, tzinfo=UTC))
        text = self._text(self.index.url)
        self.assertIn(self.LATEST, text)
        self.assertNotIn("02 Mar 00:00", text)

    def test_every_non_forecast_card_shows_the_years_its_data_spans(self):
        self._make_climate()
        for url in (self.index.url, f"{self.index.url}{self.catalog.slug}/"):
            self.assertIn("1981 – 2026", self._text(url), url)


class CardTimeValueTests(ForecastRunsFixture):
    """What a card says when there is little to say, and how short its run age is."""

    def test_the_short_age_is_minutes_then_hours_then_days(self):
        from django.utils import timezone

        from georiva.pages.datasets.cards import CardTime

        now = timezone.now()
        for ago, short in [
            (timedelta(minutes=5), "5m"),
            (timedelta(hours=8), "8h"),
            (timedelta(hours=47), "47h"),
            (timedelta(days=3), "3d"),
        ]:
            self.assertEqual(CardTime(run=now - ago).run_age_short, short)

    def test_a_forecast_without_runs_says_nothing_rather_than_a_range(self):
        from georiva.pages.datasets.cards import catalog_card_time, collection_card_time

        Item.objects.filter(collection=self.collection).delete()
        Collection.objects.filter(pk=self.collection.pk).update(
            time_start=datetime(2026, 3, 1, tzinfo=UTC), time_end=datetime(2026, 3, 10, tzinfo=UTC)
        )
        self.collection.refresh_from_db()
        self.assertFalse(catalog_card_time(Collection.objects.filter(pk=self.collection.pk)))
        self.assertFalse(collection_card_time(self.collection))

    def test_a_non_forecast_without_data_says_nothing(self):
        from georiva.pages.datasets.cards import catalog_card_time

        Collection.objects.filter(pk=self.collection.pk).update(is_forecast=False, time_start=None, time_end=None)
        self.assertFalse(catalog_card_time(Collection.objects.filter(pk=self.collection.pk)))


@override_settings(GEORIVA_BASE_DOMAIN="georiva.test", ALLOWED_HOSTS=["*"])
class CardCountTests(CardsFixture):
    """Every catalog card counts the collections its visitor may see, in the right number."""

    def _cards(self):
        from georiva.pages.home.models import FeaturedCatalog

        home = self.organisation.site.root_page.specific
        FeaturedCatalog.objects.get_or_create(page=home, catalog=self.catalog)
        # The datasets index, and the home page's Featured and latest datasets.
        return [(self.index.url, 1), (home.url, 2)]

    def _assert_count(self, label):
        for url, cards in self._cards():
            text = self._text(url)
            self.assertEqual(text.count(label), cards, url)

    def test_one_collection_is_singular(self):
        self._assert_count("1 collection ")

    def test_more_collections_are_plural(self):
        self._collection("climate", is_forecast=False)
        self._assert_count("2 collections")

    def test_a_collection_the_visitor_may_not_see_is_not_counted(self):
        self._collection("hidden", is_forecast=False, visibility=Collection.Visibility.PRIVATE)
        self._assert_count("1 collection ")

    def test_collection_cards_count_variables_in_the_right_number(self):
        text = self._text(f"{self.index.url}{self.catalog.slug}/")
        self.assertIn(f"{self.collection.variables.count()} variables", text)
        Variable.objects.filter(collection=self.collection).exclude(slug="t2m").delete()
        self.assertIn("1 variable ", self._text(f"{self.index.url}{self.catalog.slug}/"))

    def test_collection_cards_count_the_items_there_are(self):
        url = f"{self.index.url}{self.catalog.slug}/"
        self._collection("empty", is_forecast=False)
        self.assertIn(" 9 items ", self._text(url))
        self.assertNotIn(" 0 items ", self._text(url))

        Item.objects.filter(collection=self.collection).exclude(pk=self.items[self.R1][0]).delete()
        self.assertIn(" 1 item ", self._text(url))

    def test_counting_the_items_of_more_collections_makes_no_more_queries(self):
        url = f"{self.index.url}{self.catalog.slug}/"

        def counting():
            with CaptureQueriesContext(connection) as queries:
                self.client.get(url)
            return len([q for q in queries if "COUNT(" in q["sql"] and '"georivacore_item"' in q["sql"]])

        self.assertEqual(counting(), 1)
        for n in range(3):
            self._collection(f"more-{n}", is_forecast=False)
        self.assertEqual(counting(), 1)
