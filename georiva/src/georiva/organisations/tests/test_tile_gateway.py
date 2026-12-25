"""Proof that the tile side-door is shut.

ADR 0014 gave collections a ``private`` tier and hid them on all four Django
planes, then recorded the hole it could not close: Titiler and Martin answer
without resolving a tenant, so a private collection's *rasters* stayed readable
by anyone who could spell the URL. Operators were told in as many words not to
treat the tier as a security boundary for tiles.

This is the gate that lets them. Nginx asks Django before it proxies, and these
tests are that question and its answers — the same three audiences the other
planes already agree on, asked over a tile URL instead of a STAC one.

Two things are worth stating about the answers, because both look like
inconsistencies and neither is:

*Denial is 403 here and 404 everywhere else.* ``auth_request`` understands only
2xx, 401 and 403; anything else fails the outer request with a 500 rather than
denying it. So the view speaks the protocol and one ``error_page`` line in
``deploy/nginx/nginx.conf`` turns it into the 404 the caller sees. The tests
below assert the status the *gate* returns, which is the one the code controls.

*The host is checked here and not on tile-config.* Both carry the organisation
in the path, but this subrequest also carries the browser's real Host, so there
is something to check the segment against — and where there is, ADR 0013 says it
wins.
"""

from django.db import connection
from django.test import TestCase, override_settings
from django.test.utils import CaptureQueriesContext
from django.urls import reverse

from georiva.accounts.models import ApiKey
from georiva.core.machine_plane import scope_of
from georiva.core.models import Collection, Variable
from georiva.organisations.models import OrganisationMembership
from georiva.organisations.provisioning import provision_organisation

from .factories import PASSWORD, add_member, make_user
from .test_private_visibility import (
    INTERNAL_SLUG,
    PRIVATE_SLUG,
    PUBLIC_SLUG,
    build_tiered_catalog,
)

#: Statuses the gate is allowed to answer. Nginx turns anything else into a 500,
#: so a fourth value appearing here would be a tile failing rather than a tile
#: being refused.
ALLOW = 204
DENY = 403


#: Martin's triple, naming the public collection of the paths below.
MARTIN_QUERY = "org=kenya&catalog=forecast&collection=rainfall&variable=rain"

#: Paths whose segments are not the same once normalised.
REWRITTEN_PATHS = (
    "/titiler/kenya/forecast/rainfall/x/../../other/rain/point/37,0",
    "/titiler/kenya/forecast/rainfall/x/%2e%2e/%2E%2E/other/rain/point/37,0",
    "/titiler/kenya/forecast/rainfall/x/.%2e/%2e./other/rain/point/37,0",
    "/titiler/kenya/forecast/rainfall/x%2F..%2f..%2Fother/rain/point/37,0",
    "/titiler/kenya/forecast/rainfall/x%5C..%5cother/rain/point/37,0",
    "/titiler/kenya/forecast/rainfall/x\\..\\other/rain/point/37,0",
    "/titiler/kenya/forecast/rainfall/./rain/point/37,0",
    "/titiler/kenya/forecast/rainfall/rain/x/..",
    "/titiler/kenya/forecast/rainfall/rain/x#/y",
    "/titiler/kenya/forecast/rainfall/x/../../../../uganda/forecast/other/rain/point/37,0",
    "/martin/boundary_stats/../../titiler/kenya/forecast/other/rain/point/37,0",
    "/martin/boundary_stats/%2e%2e/catalog",
)


def titiler_uri(collection_slug, org="kenya", catalog="forecast", variable=None):
    """A Titiler tile URL of the shape ``core.machine_plane`` builds."""
    variable = variable or collection_slug
    return (
        f"/titiler/{org}/{catalog}/{collection_slug}/{variable}"
        f"/tiles/WebMercatorQuad/6/38/32.png?time=2026-03-01T12:00:00Z"
    )


def vector_uri(collection_slug, org="kenya", catalog="forecast", u=None, v=None):
    """A two-band u/v texture URL: the pair rides in the query, the collection in the path (#593)."""
    return (
        f"/titiler/{org}/{catalog}/{collection_slug}/vector-preview.png"
        f"?u_variable={u or collection_slug}&v_variable={v or collection_slug}&time=2026-03-01T12:00:00Z&v=abcd1234"
    )


def wmts_uri(collection_slug, org="kenya", catalog="forecast", request="GetTile", layer=None, extra=""):
    """A KVP request against the org-scoped WMTS endpoint under the proxy."""
    layer = layer if layer is not None else f"{catalog}:{collection_slug}:{collection_slug}"
    return (
        f"/titiler/{org}/wmts?SERVICE=WMTS&VERSION=1.0.0&REQUEST={request}"
        f"&LAYER={layer}&TILEMATRIXSET=WebMercatorQuad"
        f"&TILEMATRIX=6&TILEROW=32&TILECOL=38&FORMAT=image/png{extra}"
    )


def wmts_capabilities_uri(org="kenya"):
    """The bare discovery request: no LAYER, because it asks about them all."""
    return f"/titiler/{org}/wmts?SERVICE=WMTS&VERSION=1.0.0&REQUEST=GetCapabilities"


def martin_uri(collection_slug, org="kenya", catalog="forecast", variable=None):
    """A Martin zonal-stats tile URL, everything it names in the query as ADR 0013 requires."""
    return (
        f"/martin/boundary_stats/6/38/32"
        f"?org={org}&catalog={catalog}&collection={collection_slug}"
        f"&variable={variable or collection_slug}&time=2026-03-01T12:00:00Z&admin_level=1"
    )


class ScopeOfTests(TestCase):
    """The address reader, on its own.

    It is the inverse of the URL builders it sits beside, and the reason it sits
    beside them: a reader that drifts from the writer authorises one collection
    while the tile server reads another.
    """

    def test_a_titiler_tile_scopes_to_its_org_catalog_and_collection(self):
        self.assertEqual(
            tuple(scope_of(titiler_uri("rainfall"))),
            ("kenya", "forecast", "rainfall", ("rainfall",)),
        )

    def test_a_titiler_preview_scopes_the_same_way_as_a_tile(self):
        uri = "/titiler/kenya/forecast/rainfall/rain/preview.webp?time=x"
        self.assertEqual(tuple(scope_of(uri)), ("kenya", "forecast", "rainfall", ("rain",)))

    def test_a_titiler_url_stopping_short_of_a_variable_scopes_to_nothing(self):
        """It addresses no data, so there is nothing to authorise."""
        self.assertIsNone(scope_of("/titiler/kenya/forecast/rainfall/"))

    def test_the_tile_servers_own_docs_scope_to_nothing(self):
        self.assertIsNone(scope_of("/titiler/openapi.json"))

    def test_a_martin_tile_scopes_to_the_triple_in_its_query(self):
        self.assertEqual(
            tuple(scope_of(martin_uri("rainfall"))),
            ("kenya", "forecast", "rainfall", ("rainfall",)),
        )

    def test_a_martin_tile_missing_part_of_the_triple_scopes_to_nothing(self):
        self.assertIsNone(scope_of("/martin/boundary_stats/6/38/32?org=kenya&catalog=forecast"))

    def test_a_martin_tile_with_a_blank_triple_member_scopes_to_nothing(self):
        self.assertIsNone(scope_of("/martin/boundary_stats/6/38/32?org=kenya&catalog=forecast&collection="))

    def test_a_repeated_parameter_scopes_to_nothing(self):
        """Which duplicate Martin would pick is not visible from here.

        Authorising one and having the tile server read the other is the whole
        failure this gate exists to prevent, so a request that leaves the choice
        open is refused rather than guessed at.
        """
        self.assertIsNone(
            scope_of("/martin/boundary_stats/6/38/32?org=kenya&org=uganda&catalog=forecast&collection=rainfall")
        )

    def test_a_martin_tile_naming_no_one_variable_scopes_to_nothing(self):
        base = "/martin/boundary_stats/6/38/32?org=kenya&catalog=forecast&collection=rainfall"
        for query in ("", "&variable=", "&variable=rain&variable=snow", "&variable=&variable=rain"):
            with self.subTest(query=query):
                self.assertIsNone(scope_of(base + query))

    def test_a_vector_texture_scopes_to_both_its_variables(self):
        self.assertEqual(
            tuple(scope_of(vector_uri("wind", u="u10", v="v10"))),
            ("kenya", "forecast", "wind", ("u10", "v10")),
        )

    def test_a_vector_texture_not_naming_one_pair_scopes_to_nothing(self):
        base = "/titiler/kenya/forecast/wind/vector-preview.png?time=x"
        for query in (
            "",
            "&u_variable=u10",
            "&u_variable=u10&v_variable=",
            "&u_variable=u10&u_variable=off&v_variable=v10",
            "&u_variable=u10&v_variable=v10&v_variable=",
        ):
            with self.subTest(query=query):
                self.assertIsNone(scope_of(base + query))

    def test_martins_other_endpoints_scope_to_nothing(self):
        self.assertIsNone(scope_of("/martin/catalog"))

    def test_an_unrelated_path_scopes_to_nothing(self):
        self.assertIsNone(scope_of("/api/stac/forecast/"))

    def test_an_empty_uri_scopes_to_nothing(self):
        self.assertIsNone(scope_of(""))

    def test_a_percent_encoded_slug_is_left_encoded(self):
        """So it matches no row and is denied — the right answer for an address
        trying to be two things at once."""
        scope = scope_of("/titiler/kenya/forecast/priv%61te/v/preview.webp")
        self.assertEqual(scope.collection, "priv%61te")

    def test_an_address_the_proxy_would_rewrite_scopes_to_nothing(self):
        """The address judged is the address the tile server is asked for."""
        for path in REWRITTEN_PATHS:
            with self.subTest(path=path):
                self.assertIsNone(scope_of(f"{path}?{MARTIN_QUERY}"))

    def test_encoding_that_moves_no_segment_is_still_an_address(self):
        root = "/titiler/kenya/forecast/rainfall/rain"
        for uri in (
            f"{root}/point/37%2C0?time=2026-03-01T12%3A00%3A00Z",
            f"{root}/point/37,0?time=2026-03-01T12:00:00%2B00:00",
            f"{root}/preview.webp?style=a%2Fb&note=/../x",
            f"{root}/tiles/WebMercatorQuad/6/38/32@2x.png",
            f"{root}/tiles/WebMercatorQuad/6/38/32/10/20.json",
        ):
            with self.subTest(uri=uri):
                self.assertEqual(tuple(scope_of(uri)), ("kenya", "forecast", "rainfall", ("rain",)))


class WmtsScopeOfTests(TestCase):
    """The WMTS arm of the address reader (#355).

    A KVP GetTile names its data in the ``LAYER`` parameter rather than the
    path, so the reader has one new place to look — and the same posture
    everywhere it looks: anything ambiguous, repeated or half-spelt scopes to
    nothing and is denied.
    """

    def test_a_gettile_scopes_to_the_layers_collection(self):
        self.assertEqual(
            tuple(scope_of(wmts_uri("rainfall"))),
            ("kenya", "forecast", "rainfall", ("rainfall",)),
        )

    def test_a_getfeatureinfo_scopes_the_same_way_as_a_gettile(self):
        self.assertEqual(
            tuple(scope_of(wmts_uri("rainfall", request="GetFeatureInfo"))),
            ("kenya", "forecast", "rainfall", ("rainfall",)),
        )

    def test_the_org_comes_from_the_path_not_the_layer(self):
        """The layer identifier never carries the organisation (#354)."""
        scope = scope_of(wmts_uri("rainfall", org="uganda"))
        self.assertEqual(scope.org, "uganda")

    def test_kvp_parameter_names_are_read_case_insensitively(self):
        """OGC KVP names are case-insensitive, and legacy clients exercise that."""
        uri = "/titiler/kenya/wmts?request=GetTile&layer=forecast:rainfall:rain"
        self.assertEqual(tuple(scope_of(uri)), ("kenya", "forecast", "rainfall", ("rain",)))

    def test_the_request_value_is_read_case_insensitively_too(self):
        uri = "/titiler/kenya/wmts?REQUEST=gettile&LAYER=forecast:rainfall:rain"
        self.assertEqual(tuple(scope_of(uri)), ("kenya", "forecast", "rainfall", ("rain",)))

    def test_a_getcapabilities_scopes_to_the_organisation_alone(self):
        """Discovery names no collection: per-layer filtering is Django's."""
        scope = scope_of(wmts_capabilities_uri())
        self.assertEqual(scope.org, "kenya")
        self.assertIsNone(scope.catalog)
        self.assertIsNone(scope.collection)

    def test_a_missing_request_parameter_scopes_to_nothing(self):
        self.assertIsNone(scope_of("/titiler/kenya/wmts?LAYER=a:b:c"))

    def test_an_unknown_request_scopes_to_nothing(self):
        self.assertIsNone(scope_of("/titiler/kenya/wmts?REQUEST=GetLegendGraphic&LAYER=a:b:c"))

    def test_a_gettile_without_a_layer_scopes_to_nothing(self):
        self.assertIsNone(scope_of("/titiler/kenya/wmts?REQUEST=GetTile"))

    def test_a_layer_short_of_three_parts_scopes_to_nothing(self):
        self.assertIsNone(scope_of("/titiler/kenya/wmts?REQUEST=GetTile&LAYER=forecast:rainfall"))

    def test_a_layer_with_a_blank_part_scopes_to_nothing(self):
        self.assertIsNone(scope_of("/titiler/kenya/wmts?REQUEST=GetTile&LAYER=forecast::rain"))

    def test_a_repeated_layer_scopes_to_nothing(self):
        """Which duplicate the shim would pick is not visible from here."""
        self.assertIsNone(
            scope_of("/titiler/kenya/wmts?REQUEST=GetTile&LAYER=forecast:public:rain&LAYER=forecast:private:rain")
        )

    def test_a_layer_repeated_across_spellings_scopes_to_nothing(self):
        """Case-insensitive names make ``layer`` and ``LAYER`` the same
        parameter, so two spellings are a repetition, not two parameters."""
        self.assertIsNone(
            scope_of("/titiler/kenya/wmts?REQUEST=GetTile&layer=forecast:public:rain&LAYER=forecast:private:rain")
        )

    def test_a_repeated_request_scopes_to_nothing(self):
        self.assertIsNone(scope_of("/titiler/kenya/wmts?REQUEST=GetCapabilities&REQUEST=GetTile&LAYER=a:b:c"))

    def test_a_path_below_the_endpoint_scopes_to_nothing(self):
        self.assertIsNone(scope_of("/titiler/kenya/wmts/extra?REQUEST=GetCapabilities"))

    def test_an_encoded_layer_decodes_like_every_query_value(self):
        """Path slugs stay encoded; query values decode — the shim behind the
        proxy reads the same decoded LAYER, so what is authorised is what
        will be read. Martin's triple already behaves this way."""
        uri = "/titiler/kenya/wmts?REQUEST=GetTile&LAYER=forecast%3Apriv%61te%3Arain"
        self.assertEqual(scope_of(uri).collection, "private")

    def test_a_catalog_named_wmts_still_scopes_as_a_tile_route(self):
        """The endpoint is exactly three segments; a five-segment path whose
        catalog happens to be called ``wmts`` keeps the tile grammar."""
        uri = "/titiler/kenya/wmts/rainfall/rain/preview.webp"
        self.assertEqual(tuple(scope_of(uri)), ("kenya", "wmts", "rainfall", ("rain",)))


@override_settings(GEORIVA_BASE_DOMAIN="georiva.test", ALLOWED_HOSTS=["*"])
class TileGatewayTestCase(TestCase):
    """Two organisations, each carrying all three tiers, asked on Kenya's host."""

    @classmethod
    def setUpTestData(cls):
        cls.kenya = provision_organisation(name="Kenya Met", slug="kenya")
        cls.uganda = provision_organisation(name="Uganda Met", slug="uganda")
        build_tiered_catalog(cls.kenya)
        build_tiered_catalog(cls.uganda)

        cls.member = make_user("kenya-member")
        add_member(cls.member, cls.kenya)
        cls.outsider = make_user("uganda-member")
        add_member(cls.outsider, cls.uganda)
        cls.superuser = make_user("instance-admin", superuser=True)

        # Both credentials, minted once. A key is the only way to reach a
        # private tile from a client that holds a URL and nothing else, so it
        # belongs to the fixture rather than to the one class that names it.
        _, cls.member_key = ApiKey.objects.mint(user=cls.member, name="qgis")
        _, cls.outsider_key = ApiKey.objects.mint(user=cls.outsider, name="qgis")

    def setUp(self):
        self.client.defaults["HTTP_HOST"] = "kenya.georiva.test"

    def login(self, user):
        self.client.login(username=user.username, password=PASSWORD)

    def ask(self, uri, **extra):
        """Put nginx's question to the gate: may this URI be proxied?"""
        return self.client.get(reverse("tile_auth"), HTTP_X_ORIGINAL_URI=uri, **extra).status_code


class VectorTextureTests(TileGatewayTestCase):
    """A texture built from two variables is as visible as the collection holding both."""

    def test_a_public_texture_is_served_anonymously(self):
        self.assertEqual(self.ask(vector_uri(PUBLIC_SLUG)), ALLOW)

    def test_a_private_texture_is_refused_anonymously(self):
        self.assertEqual(self.ask(vector_uri(PRIVATE_SLUG)), DENY)

    def test_a_private_texture_is_served_to_a_member(self):
        self.login(self.member)
        self.assertEqual(self.ask(vector_uri(PRIVATE_SLUG)), ALLOW)

    def test_a_private_texture_is_refused_to_another_organisations_member(self):
        self.login(self.outsider)
        self.assertEqual(self.ask(vector_uri(PRIVATE_SLUG)), DENY)


class SwitchedOffVariableTests(TileGatewayTestCase):
    """A variable switched off is served to nobody, whatever a cache still holds of it (#1080).

    Its neighbours in the collection stay as visible as they were.
    """

    @classmethod
    def setUpTestData(cls):
        super().setUpTestData()
        shown = Variable.objects.get(collection__catalog__organisation=cls.kenya, slug=PUBLIC_SLUG)
        cls.off = Variable.objects.create(
            collection=shown.collection,
            name="Off",
            slug="off",
            source_unit=shown.unit,
            unit=shown.unit,
            value_min=0,
            value_max=50,
            is_active=False,
        )

    def addresses(self, slug):
        """Every way of asking for a picture drawn with ``slug``."""
        root = f"/titiler/kenya/forecast/{PUBLIC_SLUG}/{slug}"
        layer = f"forecast:{PUBLIC_SLUG}:{slug}"
        return {
            "tile": titiler_uri(PUBLIC_SLUG, variable=slug),
            "encoded texture": f"{root}/encoded-preview.png?time=x&v=abcd1234",
            "colorized preview": f"{root}/preview.webp?time=x&v=abcd1234",
            "point": f"{root}/point/37,0?time=x",
            "vector, as u": vector_uri(PUBLIC_SLUG, u=slug, v=PUBLIC_SLUG),
            "vector, as v": vector_uri(PUBLIC_SLUG, u=PUBLIC_SLUG, v=slug),
            "WMTS": wmts_uri(PUBLIC_SLUG, layer=layer),
            "WMTS, lower case": f"/titiler/kenya/wmts?request=gettile&layer={layer}",
            "WMTS identify": wmts_uri(PUBLIC_SLUG, layer=layer, request="GetFeatureInfo"),
            "area statistics": martin_uri(PUBLIC_SLUG, variable=slug),
        }

    def test_no_address_of_it_is_served_to_anyone(self):
        for who in (None, self.member, self.superuser):
            if who is not None:
                self.login(who)
            for name, uri in self.addresses("off").items():
                with self.subTest(name, who=str(who)):
                    self.assertEqual(self.ask(uri), DENY)

    def test_an_active_variable_of_the_same_collection_is_served(self):
        for name, uri in self.addresses(PUBLIC_SLUG).items():
            with self.subTest(name):
                self.assertEqual(self.ask(uri), ALLOW)

    def test_switched_back_on_it_is_served_again(self):
        self.off.is_active = True
        self.off.save()
        for name, uri in self.addresses("off").items():
            with self.subTest(name):
                self.assertEqual(self.ask(uri), ALLOW)

    def test_spelling_its_name_encoded_does_not_let_it_through(self):
        """Titiler decodes the path, so only a name that matches a row is served."""
        self.assertEqual(self.ask(titiler_uri(PUBLIC_SLUG, variable="o%66f")), DENY)

    def test_an_active_variable_of_the_name_elsewhere_does_not_answer_for_it(self):
        private = Collection.objects.get(catalog__organisation=self.kenya, slug=PRIVATE_SLUG)
        Variable.objects.create(
            collection=private,
            name="Off",
            slug="off",
            source_unit=self.off.unit,
            unit=self.off.unit,
            value_min=0,
            value_max=50,
        )
        self.assertEqual(self.ask(titiler_uri(PUBLIC_SLUG, variable="off")), DENY)


class TitilerTilesTests(TileGatewayTestCase):
    """The raster plane, across the three tiers and the three audiences."""

    def test_a_public_tile_is_served_anonymously(self):
        self.assertEqual(self.ask(titiler_uri(PUBLIC_SLUG)), ALLOW)

    def test_a_private_tile_is_refused_anonymously(self):
        self.assertEqual(self.ask(titiler_uri(PRIVATE_SLUG)), DENY)

    def test_a_private_tile_is_served_to_a_member(self):
        self.login(self.member)
        self.assertEqual(self.ask(titiler_uri(PRIVATE_SLUG)), ALLOW)

    def test_a_private_tile_is_refused_to_another_organisations_member(self):
        self.login(self.outsider)
        self.assertEqual(self.ask(titiler_uri(PRIVATE_SLUG)), DENY)

    def test_a_private_tile_is_served_to_the_instance_admin(self):
        self.login(self.superuser)
        self.assertEqual(self.ask(titiler_uri(PRIVATE_SLUG)), ALLOW)

    def test_an_internal_tile_is_refused_even_to_a_member(self):
        """``internal`` is in neither queryset, so it needs no rule of its own."""
        self.login(self.member)
        self.assertEqual(self.ask(titiler_uri(INTERNAL_SLUG)), DENY)

    def test_an_internal_tile_is_refused_to_the_instance_admin(self):
        self.login(self.superuser)
        self.assertEqual(self.ask(titiler_uri(INTERNAL_SLUG)), DENY)

    def test_a_tile_of_a_collection_that_does_not_exist_is_refused(self):
        self.assertEqual(self.ask(titiler_uri("no-such-collection")), DENY)

    def test_a_deactivated_collections_tile_is_refused(self):
        Collection.objects.filter(catalog__organisation=self.kenya, slug=PUBLIC_SLUG).update(is_active=False)
        self.assertEqual(self.ask(titiler_uri(PUBLIC_SLUG)), DENY)

    def test_a_uri_the_grammar_does_not_recognise_is_refused(self):
        self.assertEqual(self.ask("/titiler/openapi.json"), DENY)

    def test_an_address_with_dot_segments_is_refused(self):
        uri = f"/titiler/kenya/forecast/{PUBLIC_SLUG}/x/../../{PRIVATE_SLUG}/{PRIVATE_SLUG}/point/37,0"
        self.assertEqual(self.ask(uri), DENY)

    def test_a_missing_original_uri_is_refused(self):
        self.assertEqual(self.client.get(reverse("tile_auth")).status_code, DENY)


class MartinZonalStatsTilesTests(TileGatewayTestCase):
    """The choropleth derived from a collection is gated as the collection is.

    ``georiva_boundary_stats`` reads statistics rows joined all the way back to
    the collection and filters on nothing about its visibility, so an ungated
    Martin is a second reading of the same private data — coarser, but the
    numbers are the numbers.
    """

    def test_a_public_choropleth_is_served_anonymously(self):
        self.assertEqual(self.ask(martin_uri(PUBLIC_SLUG)), ALLOW)

    def test_a_private_choropleth_is_refused_anonymously(self):
        self.assertEqual(self.ask(martin_uri(PRIVATE_SLUG)), DENY)

    def test_a_private_choropleth_is_served_to_a_member(self):
        self.login(self.member)
        self.assertEqual(self.ask(martin_uri(PRIVATE_SLUG)), ALLOW)

    def test_a_private_choropleth_is_refused_to_another_organisations_member(self):
        self.login(self.outsider)
        self.assertEqual(self.ask(martin_uri(PRIVATE_SLUG)), DENY)

    def test_an_internal_choropleth_is_refused_even_to_a_member(self):
        self.login(self.member)
        self.assertEqual(self.ask(martin_uri(INTERNAL_SLUG)), DENY)

    def test_martins_source_listing_is_refused(self):
        self.assertEqual(self.ask("/martin/catalog"), DENY)


class TheHostNamesTheOrganisationTests(TileGatewayTestCase):
    """The path segment is checked against the Host, because here there is one.

    ADR 0013 put the organisation in the path precisely where nothing could
    check it. This subrequest carries the browser's own Host, so the exception's
    stated reason does not hold and the ordinary rule applies: the Host is the
    authority and the segment may only agree with it.
    """

    def test_a_segment_naming_another_organisation_is_refused(self):
        self.login(self.member)
        self.assertEqual(
            self.ask(titiler_uri(PUBLIC_SLUG, org="uganda")),
            DENY,
        )

    def test_a_member_cannot_reach_their_own_private_tile_from_the_wrong_host(self):
        self.login(self.member)
        self.client.defaults["HTTP_HOST"] = "uganda.georiva.test"
        self.assertEqual(self.ask(titiler_uri(PRIVATE_SLUG, org="kenya")), DENY)

    def test_the_same_slug_on_another_host_serves_that_hosts_collection(self):
        """Slugs collide across organisations (#267); the host decides whose."""
        self.client.defaults["HTTP_HOST"] = "uganda.georiva.test"
        self.assertEqual(
            self.ask(titiler_uri(PUBLIC_SLUG, org="uganda")),
            ALLOW,
        )

    def test_a_host_belonging_to_no_organisation_is_refused(self):
        """And refused in a language nginx understands, rather than 404ing.

        ``auth_request`` fails the tile with a 500 on any status but 2xx/401/403,
        so the middleware lets this path through its unknown-host 404 and the
        view denies it here instead.
        """
        self.client.defaults["HTTP_HOST"] = "nobody.georiva.test"
        self.assertEqual(self.ask(titiler_uri(PUBLIC_SLUG)), DENY)


class ApiKeysReachPrivateTilesTests(TileGatewayTestCase):
    """The transport ADR 0014 built for clients that can only take a URL.

    QGIS and every web map library are handed a tile template and nothing else,
    so ``?api_key=`` is how a private raster reaches them. Nginx forwards the
    parameter onto the subrequest for exactly this.
    """

    def ask_with_key(self, uri, secret):
        return self.client.get(
            reverse("tile_auth"),
            {"api_key": secret},
            HTTP_X_ORIGINAL_URI=uri,
        ).status_code

    def test_a_members_key_reaches_a_private_tile(self):
        self.assertEqual(
            self.ask_with_key(titiler_uri(PRIVATE_SLUG), self.member_key),
            ALLOW,
        )

    def test_a_members_key_reaches_a_private_choropleth(self):
        self.assertEqual(
            self.ask_with_key(martin_uri(PRIVATE_SLUG), self.member_key),
            ALLOW,
        )

    def test_another_organisations_key_does_not(self):
        """The key carries identity and no organisation; the host decides the rest."""
        self.assertEqual(
            self.ask_with_key(titiler_uri(PRIVATE_SLUG), self.outsider_key),
            DENY,
        )

    def test_a_members_key_still_does_not_reach_an_internal_tile(self):
        self.assertEqual(
            self.ask_with_key(titiler_uri(INTERNAL_SLUG), self.member_key),
            DENY,
        )

    def test_a_bearer_header_reaches_a_private_tile_too(self):
        self.assertEqual(
            self.ask(
                titiler_uri(PRIVATE_SLUG),
                HTTP_AUTHORIZATION=f"Bearer {self.member_key}",
            ),
            ALLOW,
        )

    def test_an_x_api_key_header_reaches_a_private_tile_too(self):
        self.assertEqual(self.ask(titiler_uri(PRIVATE_SLUG), HTTP_X_API_KEY=self.member_key), ALLOW)
        self.assertEqual(self.ask(titiler_uri(PRIVATE_SLUG), HTTP_X_API_KEY=self.outsider_key), DENY)

    def test_a_broken_key_is_unauthorised_rather_than_absent(self):
        """The one denial nginx passes through unchanged.

        This answer is the same whether the collection exists or not, so it
        gives nothing away — and it is what tells a scripting user their
        credential expired instead of leaving them hunting a vanished dataset
        (ADR 0014). Nginx maps 403 to 404 and leaves 401 alone for that reason.
        """
        self.assertEqual(
            self.ask_with_key(titiler_uri(PUBLIC_SLUG), "grv_not-a-real-key"),
            401,
        )


class WmtsGatewayTests(TileGatewayTestCase):
    """The WMTS grammar through the gate: same tiers, same audiences (#355).

    A KVP GetTile is the same tile as the path-addressed one, reached through a
    different spelling — so every answer below must match the Titiler tests
    above tier for tier. GetCapabilities is the one genuinely new shape: it
    addresses the organisation rather than a collection, and the gate's whole
    job for it is the org+host agreement, with per-layer filtering left to
    Django's ``visible_to``.
    """

    def test_a_public_gettile_is_served_anonymously(self):
        self.assertEqual(self.ask(wmts_uri(PUBLIC_SLUG)), ALLOW)

    def test_a_private_gettile_is_refused_anonymously(self):
        self.assertEqual(self.ask(wmts_uri(PRIVATE_SLUG)), DENY)

    def test_a_private_gettile_is_served_to_a_member(self):
        self.login(self.member)
        self.assertEqual(self.ask(wmts_uri(PRIVATE_SLUG)), ALLOW)

    def test_a_private_gettile_is_refused_to_another_organisations_member(self):
        self.login(self.outsider)
        self.assertEqual(self.ask(wmts_uri(PRIVATE_SLUG)), DENY)

    def test_an_internal_gettile_is_refused_even_to_a_member(self):
        self.login(self.member)
        self.assertEqual(self.ask(wmts_uri(INTERNAL_SLUG)), DENY)

    def test_a_private_getfeatureinfo_is_gated_like_its_tile(self):
        self.assertEqual(
            self.ask(wmts_uri(PRIVATE_SLUG, request="GetFeatureInfo")),
            DENY,
        )
        self.login(self.member)
        self.assertEqual(
            self.ask(wmts_uri(PRIVATE_SLUG, request="GetFeatureInfo")),
            ALLOW,
        )

    def test_a_members_key_reaches_a_private_gettile(self):
        self.assertEqual(
            self.client.get(
                reverse("tile_auth"),
                {"api_key": self.member_key},
                HTTP_X_ORIGINAL_URI=wmts_uri(PRIVATE_SLUG),
            ).status_code,
            ALLOW,
        )

    def test_getcapabilities_is_served_anonymously_on_the_orgs_own_host(self):
        """Allowed without asking who is calling: the document itself filters
        per layer inside Django, so the gate holds nothing back here."""
        self.assertEqual(self.ask(wmts_capabilities_uri()), ALLOW)

    def test_getcapabilities_for_another_organisation_is_refused(self):
        self.assertEqual(self.ask(wmts_capabilities_uri(org="uganda")), DENY)

    def test_getcapabilities_on_a_host_belonging_to_no_organisation_is_refused(self):
        self.client.defaults["HTTP_HOST"] = "nobody.georiva.test"
        self.assertEqual(self.ask(wmts_capabilities_uri()), DENY)

    def test_a_gettile_naming_another_organisation_in_the_path_is_refused(self):
        """The LAYER may spell Kenya's collection; the path segment loses to
        the Host all the same."""
        self.assertEqual(self.ask(wmts_uri(PUBLIC_SLUG, org="uganda")), DENY)

    def test_a_layer_borrowed_from_another_organisation_reads_this_hosts_rows(self):
        """Uganda's private slug under Kenya's org resolves against Kenya's
        catalog — the triple decides, and the triple is host-checked."""
        self.login(self.member)
        self.assertEqual(self.ask(wmts_uri(PRIVATE_SLUG)), ALLOW)
        self.login(self.outsider)
        self.assertEqual(self.ask(wmts_uri(PRIVATE_SLUG)), DENY)

    def test_a_malformed_layer_is_refused(self):
        self.assertEqual(
            self.ask(f"/titiler/kenya/wmts?REQUEST=GetTile&LAYER={PUBLIC_SLUG}"),
            DENY,
        )

    def test_a_repeated_layer_is_refused_even_when_both_are_public(self):
        self.assertEqual(
            self.ask(
                "/titiler/kenya/wmts?REQUEST=GetTile"
                f"&LAYER=forecast:{PUBLIC_SLUG}:{PUBLIC_SLUG}"
                f"&LAYER=forecast:{PUBLIC_SLUG}:{PUBLIC_SLUG}"
            ),
            DENY,
        )

    def test_a_gettile_for_a_collection_that_does_not_exist_is_refused(self):
        self.assertEqual(self.ask(wmts_uri("no-such-collection")), DENY)


class ThePublicFastPathTests(TileGatewayTestCase):
    """One indexed query for the tile that most requests are.

    This plane answers per tile rather than per page, so the common case must
    not pay for the uncommon one: the public queryset is asked first and settles
    the answer on its own, and only a miss goes on to ask who is calling.

    Counted against the collection table rather than in total, because the
    request also carries the middleware's own host resolution and this is a
    claim about the gate's work, not the stack's.
    """

    def queries_against(self, table, uri, **extra):
        with CaptureQueriesContext(connection) as captured:
            self.ask(uri, **extra)
        return [q["sql"] for q in captured.captured_queries if table in q["sql"]]

    def collection_queries(self, uri, **extra):
        return self.queries_against(Collection._meta.db_table, uri, **extra)

    def membership_queries(self, uri, **extra):
        return self.queries_against(OrganisationMembership._meta.db_table, uri, **extra)

    def test_a_public_tile_is_settled_by_a_single_collection_query(self):
        self.assertEqual(len(self.collection_queries(titiler_uri(PUBLIC_SLUG))), 1)

    def test_that_query_narrows_on_the_indexed_columns(self):
        """org, catalog slug and collection slug — not a scan the tier filters."""
        sql = self.collection_queries(titiler_uri(PUBLIC_SLUG))[0]
        self.assertIn("organisation_id", sql)
        self.assertIn("slug", sql)

    def test_a_public_tile_reads_no_membership_row_at_all(self):
        self.assertEqual(self.membership_queries(titiler_uri(PUBLIC_SLUG)), [])

    def test_a_private_tile_pays_for_the_second_look(self):
        """The miss is the cost of the tier, and it falls only on the tier."""
        self.assertEqual(
            len(
                self.collection_queries(
                    titiler_uri(PRIVATE_SLUG),
                    HTTP_AUTHORIZATION=f"Bearer {self.member_key}",
                )
            ),
            2,
        )
