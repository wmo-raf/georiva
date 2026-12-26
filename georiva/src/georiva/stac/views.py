"""
GeoRiva STAC API Views

Hierarchical structure:
- GET /stac/                                                              → Root Catalog
- GET /stac/collections/                                                  → List Catalogs (as Collections)
- GET /stac/collections/{catalog}/                                        → Catalog detail (as Collection)
- GET /stac/collections/{catalog}/{collection}/{variable}                 → Variable as Collection
- GET /stac/collections/{catalog}/{collection}/{variable}/items           → List Items (filtered to variable)
- GET /stac/collections/{catalog}/{collection}/{variable}/items/{id}      → Item detail (filtered to variable)
- GET/POST /stac/search                                                   → Cross-collection search

STAC Collection = (Catalog, Collection, Variable)
STAC Collection ID = {catalog.slug}/{collection.slug}/{variable.slug} (ADR 0072)
URL pattern: /collections/{catalog.slug}/{collection.slug}/{variable.slug}

The collection slug is required in the URL because multiple GeoRiva collections within
the same catalog can contain variables with identical slugs (e.g. 'precip' in both
chirps-monthly and chirps-dekadal).

Every root here is one organisation's whole STAC service, and which organisation
is decided by the hostname the request arrived on — never by a path segment and
never by a query parameter. That is why no id names it (#271): `forecast` means
Kenya's forecast catalog on Kenya's host and Uganda's on Uganda's, the two roots
never meet, and a client that only ever talks to one host cannot tell this
instance from a single-tenant one.

The three ``_org_*`` helpers below are the only entry points to tenant rows in
this module. Reaching a Catalog, Variable or Item any other way is how a slug
that exists in two organisations starts answering with the wrong one's data.

Implements STAC API v1.0.0
"""

from collections import defaultdict

from django.db.models import Exists, F, OuterRef, Subquery
from rest_framework import status
from rest_framework.parsers import JSONParser
from rest_framework.renderers import JSONRenderer
from rest_framework.request import Request
from rest_framework.response import Response
from rest_framework.views import APIView

from georiva.accounts.authentication import ApiKeyAuthentication, ReadOnlySessionAuthentication
from georiva.core import retention
from georiva.core.models import Asset, Catalog, Collection, Item, Variable
from georiva.core.utils import get_full_url_by_request
from georiva.organisations.access import (
    get_org_object_or_404,
    require_active_org,
    scoped_queryset,
)
from georiva.stac.ids import parse_stac_item_id, stac_collection_id

from .filters import items_asked_for, read_ids, read_parameters
from .paging import ITEM_KEY, PageKey, paginate, read_limit
from .renderers import GeoJSONRenderer, STACJSONRenderer
from .serializers import (
    STACCatalogAsCollectionSerializer,
    STACCatalogListSerializer,
    STACItemCollectionSerializer,
    STACItemSerializer,
    STACRootCatalogSerializer,
    STACVariableCollectionListSerializer,
    STACVariableCollectionSerializer,
)

# =============================================================================
# Helpers
# =============================================================================


def _org_catalogs(request: Request):
    """The active catalogs of the organisation this host serves."""
    return scoped_queryset(request, Catalog.objects.filter(is_active=True))


def _org_variables(request: Request):
    """This organisation's variables in collections it will serve this caller."""
    return scoped_queryset(
        request,
        Variable.objects.filter(
            is_active=True,
            collection__in=Collection.objects.visible_to(request),
        ),
    )


def _org_items(request: Request):
    """This organisation's items in collections it will serve this caller."""
    return scoped_queryset(
        request,
        Item.objects.filter(collection__in=Collection.objects.visible_to(request)),
    )


def _holds(variable) -> Exists:
    """Whether an Item holds ``variable``, in any format. Another of its collection may lack it: a run's total has no
    step 0 (#896)."""
    return Exists(Asset.objects.filter(item=OuterRef("pk"), variable=variable))


def _with_all_served(variables):
    """``variables`` with all that their Items' documents say of them, read in the same few queries for any number."""
    return variables.select_related("collection__catalog__organisation", "unit", "source_unit").prefetch_related(
        # The Render extension enumerates the styles; a vector's Download access asks its siblings.
        "styles",
        "collection__variables",
    )


def _with_times(variables):
    """``variables``, each with the ``first_time`` and ``last_time`` of the Items that hold it."""
    held = Item.objects.filter(_holds(OuterRef(OuterRef("pk"))), collection=OuterRef("collection")).values("time")
    return variables.annotate(
        first_time=Subquery(held.order_by("time")[:1]), last_time=Subquery(held.order_by("-time")[:1])
    )


def _resolve_variable(
    request: Request, catalog_slug: str, collection_slug: str, variable_slug: str, *, with_times: bool = False
) -> Variable:
    """Resolve a Variable from its full three-part address, within this org."""
    variables = _with_all_served(_org_variables(request))
    return get_org_object_or_404(
        request,
        (_with_times(variables) if with_times else variables).filter(
            collection__slug=collection_slug,
            collection__catalog__slug=catalog_slug,
        ),
        slug=variable_slug,
    )


# =============================================================================
# Base Views
# =============================================================================


class STACAPIView(APIView):
    """Base view for STAC catalog/collection endpoints."""

    renderer_classes = [STACJSONRenderer, JSONRenderer]
    parser_classes = [JSONParser]


class STACGeoAPIView(APIView):
    """Base view for STAC item endpoints (GeoJSON)."""

    renderer_classes = [GeoJSONRenderer, STACJSONRenderer, JSONRenderer]
    parser_classes = [JSONParser]


# =============================================================================
# Root & Conformance
# =============================================================================


class STACLandingPageView(STACAPIView):
    """
    STAC API Landing Page (Root Catalog)

    GET /stac/

    The root is the organisation serving this host, named after it: two hosts
    are two independent catalogs, not two views of one.
    """

    def get(self, request: Request) -> Response:
        organisation = require_active_org(request)
        catalogs = _org_catalogs(request).prefetch_related("collections")

        data = STACRootCatalogSerializer(
            {
                "id": organisation.slug,
                "title": f"{organisation.name} STAC API",
                "description": (
                    organisation.description or f"Geospatial data catalog published by {organisation.name}."
                ),
                "catalogs": catalogs,
            },
            context={"request": request},
        ).data

        return Response(data)


class STACConformanceView(STACAPIView):
    """
    STAC API Conformance Declaration

    GET /stac/conformance/
    """

    def get(self, request: Request) -> Response:
        return Response(
            {
                "conformsTo": [
                    "https://api.stacspec.org/v1.0.0/core",
                    "https://api.stacspec.org/v1.0.0/collections",
                    "https://api.stacspec.org/v1.0.0/ogcapi-features",
                    "https://api.stacspec.org/v1.0.0/item-search",
                    "http://www.opengis.net/spec/ogcapi-features-1/1.0/conf/core",
                    "http://www.opengis.net/spec/ogcapi-features-1/1.0/conf/geojson",
                ]
            }
        )


# =============================================================================
# Catalog Views
# =============================================================================


class STACCatalogListView(STACAPIView):
    """
    List all Catalogs as top-level STAC Collections.

    GET /stac/collections/
    """

    def get(self, request: Request) -> Response:
        catalogs = _org_catalogs(request).prefetch_related(
            "collections",
            "collections__variables",
        )

        data = STACCatalogListSerializer({"catalogs": catalogs}, context={"request": request}).data

        return Response(data)


class STACCatalogDetailView(STACAPIView):
    """
    Get a single Catalog as a STAC Collection.

    GET /stac/collections/{catalog_slug}

    Child links point to per-variable collections.
    """

    def get(self, request: Request, catalog_slug: str) -> Response:
        catalog = get_org_object_or_404(
            request,
            Catalog.objects.filter(is_active=True).prefetch_related(
                "collections",
                "collections__variables",
            ),
            slug=catalog_slug,
        )

        data = STACCatalogAsCollectionSerializer(catalog, context={"request": request}).data

        return Response(data)


# =============================================================================
# Variable Collection Views
# =============================================================================


class STACCollectionListView(STACAPIView):
    """
    List variable collections within a Catalog.

    GET /stac/collections/{catalog_slug}/collections/

    Returns one STAC Collection per active variable.
    """

    def get(self, request: Request, catalog_slug: str) -> Response:
        catalog = get_org_object_or_404(
            request,
            Catalog.objects.filter(is_active=True),
            slug=catalog_slug,
        )

        variables = (
            _with_times(_with_all_served(_org_variables(request)))
            .filter(
                collection__catalog=catalog,
            )
            .order_by("collection__sort_order", "collection__slug", *Variable.display_order())
        )

        data = STACVariableCollectionListSerializer(
            {
                "catalog": catalog,
                "variables": variables,
            },
            context={"request": request},
        ).data

        return Response(data)


class STACCollectionDetailView(STACAPIView):
    """
    Get a variable as a STAC Collection.

    GET /stac/collections/{catalog_slug}/{collection_slug}/{variable_slug}
    """

    def get(
        self,
        request: Request,
        catalog_slug: str,
        collection_slug: str,
        variable_slug: str,
    ) -> Response:
        variable = _resolve_variable(request, catalog_slug, collection_slug, variable_slug, with_times=True)

        data = STACVariableCollectionSerializer(variable, context={"request": request}).data

        return Response(data)


# =============================================================================
# Item Views
# =============================================================================


class STACItemsView(STACGeoAPIView):
    """
    List Items in a variable collection.

    GET /stac/collections/{catalog_slug}/{collection_slug}/{variable_slug}/items

    Items are from the variable's parent Collection, with assets
    filtered to only this variable.

    Query Parameters:
        - limit: Max items to return (default 100, max 1000)
        - ids: Item IDs, separated by commas
        - datetime: Temporal filter (single datetime or range); a day with no time is the whole of that day, in UTC
        - bbox: Bounding box filter [west,south,east,north]; west past east crosses 180 degrees
        - intersects: GeoJSON Point or Polygon, matched by its bounding box
        - token: Which page, as the `next` link gives it

    One left blank is not asked. One that cannot be read is a 400 naming it, and so are `filter` and `query`, which
    are not supported.
    """

    def get(
        self,
        request: Request,
        catalog_slug: str,
        collection_slug: str,
        variable_slug: str,
    ) -> Response:
        variable = _resolve_variable(request, catalog_slug, collection_slug, variable_slug)
        collection = variable.collection

        parameters = read_parameters(request)
        limit = read_limit(parameters.get("limit"))

        queryset = (
            Item.objects.filter(items_asked_for(parameters), _holds(variable), collection=collection)
            .select_related(
                # Thumbnail hrefs are Titiler URLs, which open with the owning
                # organisation — read off each item rather than the request.
                "collection__catalog__organisation"
            )
            .prefetch_related("assets", "assets__variable")
        )

        # Past items retention will delete are hidden unless the caller opts in
        if retention.prunes_past(collection):
            include_past = request.query_params.get("include_past", "false").lower() == "true"
            if not include_past:
                from django.utils import timezone

                queryset = queryset.filter(time__gte=timezone.now())

        page = paginate(queryset, limit=limit, token=parameters.get("token"))

        data = STACItemCollectionSerializer(
            {
                "features": [(item, variable) for item in page.rows],
                "variable": variable,
                "total_count": page.matched,
                "limit": limit,
                "next_token": page.next_token,
            },
            context={"request": request},
        ).data

        return Response(data)


class STACItemDetailView(STACGeoAPIView):
    """
    Get a specific STAC Item.

    GET /stac/collections/{catalog_slug}/{collection_slug}/{variable_slug}/items/{item_id}

    Assets are filtered to the specified variable only. An item is served for as
    long as it exists: one the listing hides for its age too (#1082).

    Item ID format:
        - Non-forecast: {YYYYMMDDTHHMMSSz}
        - Forecast: {ref_time}_{valid_time}
    """

    def get(
        self,
        request: Request,
        catalog_slug: str,
        collection_slug: str,
        variable_slug: str,
        item_id: str,
    ) -> Response:
        variable = _resolve_variable(request, catalog_slug, collection_slug, variable_slug)
        collection = variable.collection

        item = self._find_item(collection, item_id)

        if not item:
            return Response(
                {
                    "code": "NotFound",
                    "description": (f"Item '{item_id}' not found in collection '{variable_slug}'"),
                },
                status=status.HTTP_404_NOT_FOUND,
            )

        data = STACItemSerializer(
            item,
            context={"request": request, "variable": variable},
        ).data

        return Response(data)

    def _find_item(self, collection: Collection, item_id: str) -> Item | None:
        try:
            ref_time, valid_time = parse_stac_item_id(item_id)
        except ValueError:
            return None

        run = {"reference_time__isnull": True} if ref_time is None else {"reference_time": ref_time}
        items = Item.objects.filter(collection=collection, time=valid_time, **run)
        return items.prefetch_related("assets", "assets__variable").first()


# =============================================================================
# Search
# =============================================================================


#: A search has a row for each Variable of an Item.
FEATURE_KEY: PageKey = (*ITEM_KEY, ("variable_pk", int))


class STACSearchView(STACGeoAPIView):
    """
    STAC Item Search

    GET/POST /stac/search

    Cross-collection search. An Item is a Feature of each STAC Collection it is in: one for every variable searched
    that it holds, each with that variable's assets and links, and each counted (#1082).

    Filters:
        - collections: List of collection IDs ({catalog}/{collection}/{variable}, or a catalog's: all its variables)
        - ids: List of item IDs
        - bbox: Bounding box [west, south, east, north]; west past east crosses 180 degrees
        - datetime: Temporal filter; a day with no time is the whole of that day, in UTC
        - limit: Max results (default 100)
        - intersects: GeoJSON Point or Polygon, matched by its bounding box
        - token: Which page, as the `next` link gives it

    A GET separates the ids of a list by commas and writes `intersects` as JSON. A filter left blank is not asked. One
    that cannot be read is a 400 naming it, and so are `filter` and `query`, which are not supported; ids that name
    nothing find nothing.
    """

    # The POST only reads, and a signed-in STAC Browser sends it without a CSRF token (#998).
    authentication_classes = [ApiKeyAuthentication, ReadOnlySessionAuthentication]

    def get(self, request: Request) -> Response:
        return self._search(request)

    def post(self, request: Request) -> Response:
        return self._search(request)

    def _search(self, request: Request) -> Response:
        parameters = read_parameters(request)
        limit = read_limit(parameters.get("limit"))

        searched = self._variables_searched(request, read_ids(parameters, "collections"))
        items = _org_items(request).filter(items_asked_for(parameters))
        queryset = (
            items.annotate(variable_pk=F("collection__variables__pk"))
            .filter(_holds(OuterRef("variable_pk")), variable_pk__in=searched)
            .select_related(
                # ``organisation`` for the thumbnail hrefs: every Titiler URL opens
                # with the owning org, read off the item itself.
                "collection",
                "collection__catalog__organisation",
            )
            .prefetch_related("assets", "assets__variable")
        )

        # The Items with a Feature, each once.
        items = items.filter(
            Exists(
                Asset.objects.filter(
                    item=OuterRef("pk"), variable__in=searched, variable__collection=OuterRef("collection")
                )
            ),
            collection__in=Variable.objects.filter(pk__in=searched).values("collection"),
        )
        page = paginate(queryset, limit=limit, token=parameters.get("token"), key=FEATURE_KEY, items=items)
        variables = _with_all_served(_org_variables(request)).in_bulk({row.variable_pk for row in page.rows})

        data = STACItemCollectionSerializer(
            {
                # One switched off since the page was read is left out.
                "features": [(row, variables[row.variable_pk]) for row in page.rows if row.variable_pk in variables],
                "total_count": page.matched,
                "limit": limit,
                "next_token": page.next_token,
            },
            context={"request": request},
        ).data

        return Response(data)

    def _variables_searched(self, request: Request, collection_ids: list[str]) -> list[int]:
        """The variables the ids of a search's `collections` name, all this caller may see when there are none.

        An id is read as the first of these that names something:

        - {catalog}/{collection}/{variable}: what the API gives a variable
        - {collection}/{variable}: what it gave one before, naming one in each catalog that has it (ADR 0072)
        - {catalog}/{variable}: older still
        - {catalog}: what `/collections/` gives a catalog, naming all its variables
        - {variable}: every variable with that slug

        All are looked up among ``_org_variables``, so an id naming another
        organisation's collection, or one this caller may not see, finds
        nothing rather than widening the search.
        """
        full, two_part, legacy, by_slug = (defaultdict(set) for _ in range(4))
        # Every catalog `/collections/` lists, those with nothing to show this caller among them.
        listed = _org_catalogs(request).values_list("slug", flat=True)
        catalogs = defaultdict(set, {slug: set() for slug in listed})
        named = set()
        rows = _org_variables(request).values_list("pk", "collection__catalog__slug", "collection__slug", "slug")
        for pk, catalog, collection, variable in rows:
            named.add(pk)
            full[f"{catalog}/{collection}/{variable}"].add(pk)
            two_part[f"{collection}/{variable}"].add(pk)
            legacy[f"{catalog}/{variable}"].add(pk)
            catalogs[catalog].add(pk)
            by_slug[variable].add(pk)
        if collection_ids:
            readings = (full, two_part, legacy, catalogs, by_slug)
            found = (next((reading[one] for reading in readings if one in reading), ()) for one in collection_ids)
            named = set().union(*found)
        return sorted(named)


# =============================================================================
# Queryables
# =============================================================================


class STACQueryablesView(STACAPIView):
    """
    What the items say of themselves, as a JSON Schema.

    The search takes neither `filter` nor `query`, so nothing here can be filtered on (#1082).

    GET /stac/queryables
    GET /stac/collections/{catalog_slug}/queryables
    GET /stac/collections/{catalog_slug}/{collection_slug}/{variable_slug}/queryables
    """

    def get(
        self,
        request: Request,
        catalog_slug: str = None,
        collection_slug: str = None,
        variable_slug: str = None,
    ) -> Response:
        base_url = get_full_url_by_request(request, request.get_full_path())

        queryables = {
            "$schema": "https://json-schema.org/draft/2019-09/schema",
            "$id": base_url,
            "type": "object",
            "title": "GeoRiva item properties",
            "description": (
                "What the items say of themselves. `filter` and `query` are not supported: search by `collections`, "
                "`ids`, `datetime`, `bbox` and `intersects`."
            ),
            "properties": {
                "id": {
                    "title": "Item ID",
                    "type": "string",
                },
                "datetime": {
                    "title": "Datetime",
                    "type": "string",
                    "format": "date-time",
                },
                "bbox": {
                    "title": "Bounding Box",
                    "type": "array",
                    "items": {"type": "number"},
                    "minItems": 4,
                    "maxItems": 4,
                },
                "collection": {
                    "title": "Collection ID",
                    "type": "string",
                },
            },
            "additionalProperties": True,
        }

        # Catalog-level: list available variable collections
        if catalog_slug and not variable_slug:
            catalog = get_org_object_or_404(
                request,
                Catalog.objects.filter(is_active=True),
                slug=catalog_slug,
            )
            variables = _org_variables(request).filter(collection__catalog=catalog)
            variables = variables.select_related("collection__catalog")
            queryables["properties"]["collection"]["enum"] = [stac_collection_id(variable) for variable in variables]

        # Variable-level: add forecast queryables if applicable
        if catalog_slug and collection_slug and variable_slug:
            variable = _resolve_variable(request, catalog_slug, collection_slug, variable_slug)
            collection = variable.collection

            # Variable info
            queryables["properties"]["georiva:variable"] = {
                "title": variable.name,
                "type": "string",
                "const": variable.slug,
            }
            if variable.units:
                queryables["properties"]["georiva:units"] = {
                    "title": "Units",
                    "type": "string",
                    "const": variable.units,
                }

            # Forecast queryables
            has_forecasts = collection.items.filter(reference_time__isnull=False).exists()

            if has_forecasts:
                queryables["properties"]["forecast:reference_datetime"] = {
                    "title": "Forecast Reference Time",
                    "type": "string",
                    "format": "date-time",
                }
                queryables["properties"]["forecast:horizon"] = {
                    "title": "Forecast Horizon",
                    "type": "string",
                    "description": "ISO 8601 duration (e.g., PT6H, PT30M, PT1H30M)",
                }

        return Response(queryables)
