"""The display address of Shapes (ADR 0067).

A GeoJSON asset kept in our bucket — a product's areas — is drawn by the page
itself, as no tile server draws it. The page fetches it here. This is display,
as a Titiler tile is: it answers anyone who can see the collection, whatever its
Download access, and is logged as no download. Taking the file stays the Download
gate's (ADR 0057).

A page that already knows its run, as a forecast app does, asks which Shapes that
run has: ``GET /api/display/{catalog}/{collection}/?reference_time=…``. The runs
route (``/api/runs/``) cannot say: it lists the runs a collection's files opened, and
a product's output has none, only Items that name the run they were made from.
"""

from django.http import Http404, HttpResponse
from django.utils.cache import patch_cache_control
from django.views.decorators.http import require_GET
from drf_spectacular.utils import OpenApiParameter, extend_schema
from rest_framework import serializers
from rest_framework.renderers import JSONRenderer
from rest_framework.response import Response
from rest_framework.views import APIView

from georiva.core.models import Asset, Collection
from georiva.core.storage.asset_location import shapes_q
from georiva.core.storage.manager import storage
from georiva.core.utils import parse_time
from georiva.organisations.access import get_org_object_or_404
from georiva.processing.products import level_styles

from .access import display_path
from .addressing import addressed_asset

#: How long a browser may keep a document: an output is rewritten when its product runs again.
MAX_AGE_SECONDS = 300


@require_GET
def shapes(request, catalog_slug, collection_slug, item_id, asset_key):
    """``GET /api/display/{catalog}/{collection}/{item}/{asset}/``: the document, as it was written."""
    asset = addressed_asset(request, catalog_slug, collection_slug, item_id, asset_key)
    if not asset.is_shapes:
        raise Http404("No such asset.")
    with storage.assets.open(asset.href) as document:
        response = HttpResponse(document.read(), content_type="application/geo+json")
    # A private collection's answer depends on who asks: no shared cache may keep it.
    public = asset.variable.collection.visibility == Collection.Visibility.PUBLIC
    patch_cache_control(response, max_age=MAX_AGE_SECONDS, **({"public": True} if public else {"private": True}))
    return response


class _ShapesSerializer(serializers.Serializer):
    """One Shapes document, for the OpenAPI description; :func:`_described` writes it."""

    variable = serializers.CharField()
    time = serializers.DateTimeField(help_text="The item's valid time: a window's end.")
    window = serializers.ListField(
        child=serializers.DateTimeField(),
        allow_null=True,
        help_text="`[start, end]` of the forecast window it covers; null when it covers none.",
    )
    url = serializers.CharField(help_text="Where to fetch the GeoJSON from, to draw it.")
    areas = serializers.DictField(
        allow_null=True,
        help_text=(
            "What it holds: `direction`, `units` and, per level, `level`, `polygons`, `empty`, and how it is shown: "
            "its `color` (`#RRGGBB`) and its `name`, or an empty one."
        ),
    )


class _RunShapesSerializer(serializers.Serializer):
    catalog = serializers.CharField()
    collection = serializers.CharField()
    reference_time = serializers.DateTimeField()
    shapes = _ShapesSerializer(many=True)


def _areas(asset, styles) -> dict | None:
    """What ``asset`` holds, each level with how its product shows it now (``products.level_styles``)."""
    areas = (asset.extra_fields or {}).get("areas")
    if not areas or not areas.get("levels"):
        return areas
    shown = level_styles.shown(styles, [level["level"] for level in areas["levels"]])
    return {**areas, "levels": [{**level, **style} for level, style in zip(areas["levels"], shown, strict=True)]}


def _described(asset, styles) -> dict:
    return {
        "variable": asset.variable.slug,
        "time": asset.item.time.isoformat(),
        "window": (asset.item.properties or {}).get("georiva:window"),
        "url": display_path(asset),
        "areas": _areas(asset, styles),
    }


class RunShapesView(APIView):
    """``GET /api/display/{catalog}/{collection}/?reference_time=…``: a forecast run's Shapes, oldest first."""

    renderer_classes = [JSONRenderer]

    @extend_schema(
        parameters=[
            OpenApiParameter("reference_time", str, required=True, description="The run, ISO 8601."),
            OpenApiParameter("variable", str, description="A variable's slug: list its Shapes only."),
        ],
        responses={200: _RunShapesSerializer},
    )
    def get(self, request, catalog_slug, collection_slug):
        collection = get_org_object_or_404(
            request,
            Collection.objects.visible_to(request),
            catalog__slug=catalog_slug,
            slug=collection_slug,
        )
        asked = request.query_params.get("reference_time") or ""
        reference_time = parse_time(asked) if asked else None
        if reference_time is None:
            problem = f"Unparseable reference_time: {asked}." if asked else "Name a run with reference_time."
            return Response({"detail": f"{problem} Expected ISO 8601."}, status=400)

        assets = Asset.objects.filter(
            shapes_q(), item__collection=collection, item__reference_time=reference_time, variable__is_active=True
        )
        variable = (request.query_params.get("variable") or "").strip()
        if variable:
            if not collection.variables.filter(slug=variable, is_active=True).exists():
                return Response(
                    {"detail": f"Unknown variable: {variable}. Not an active variable of {collection_slug}."},
                    status=400,
                )
            assets = assets.filter(variable__slug=variable)
        assets = assets.select_related("item", "variable__collection__catalog").order_by("item__time", "variable__slug")
        styles = level_styles.of_collection(collection)
        response = Response(
            {
                "catalog": catalog_slug,
                "collection": collection_slug,
                "reference_time": reference_time.isoformat(),
                "shapes": [_described(asset, styles) for asset in assets],
            }
        )
        # The URL carries no audience (ADR 0029), and a run's days arrive one by one.
        response["Cache-Control"] = "no-store"
        return response
