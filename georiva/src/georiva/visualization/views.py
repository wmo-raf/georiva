from django.http import Http404, HttpResponse
from django.shortcuts import render
from django.urls import reverse, reverse_lazy
from django.utils.translation import gettext as _

from georiva.core.grids import grid_labels
from georiva.core.machine_plane import titiler_encoded_preview_url
from georiva.core.machine_plane.render_contract import render_contract
from georiva.core.models import Item
from georiva.core.unit_utils import shown_unit
from georiva.organisations.access import get_org_object_or_404
from georiva.processing.lineage import item_lineage
from georiva.processing.products import level_styles


def map_bounds(bounds) -> list[float] | None:
    """``bounds`` within longitude and latitude, for the map to be placed by: an Item recorded with a global
    grid's cell edges lies half a cell past the poles, and MapLibre refuses a latitude beyond 90."""
    from georiva.geoprocessing.placement import wgs84_extent

    return wgs84_extent(bounds) if bounds else None


def item_preview(request, item_id):
    item = get_org_object_or_404(request, Item, pk=item_id)

    breadcrumbs_items = [
        {"url": reverse_lazy("wagtailadmin_home"), "label": _("Home")},
        {"url": reverse("wagtailsnippets_georivacore_item:list"), "label": _("Items")},
        {"url": None, "label": f"{item.collection.name} · {item.time_label}"},
    ]

    assets = item.assets.select_related("variable__unit")

    # The map texture is derived on demand by Titiler at the variable's
    # current render range (ADR 0021) — no stored visual asset — from the COG,
    # or from the Upstream store a Store asset names (ADR 0044 §9).
    for asset in assets:
        # Its raster covers no more than its own grid, whatever else the item holds.
        asset.map_bounds = map_bounds(asset.extent)
        # Titiler draws nothing for a variable switched off (#1080).
        drawn = asset.is_drawable and asset.variable.is_active
        asset.texture_url = titiler_encoded_preview_url(item, asset.variable, asset) if drawn else ""
        # Areas a product drew are drawn by MapLibre from the document (ADR 0066 §18): no tile server serves them.
        asset.geojson_url = (
            reverse("item_preview_geojson", args=[item.pk, asset.pk]) if asset.format == asset.Format.GEOJSON else ""
        )
        asset.render_contract = render_contract(asset.variable)
        # Statistics are stored in the source unit and shown served (ADR 0046 §15).
        variable = asset.variable
        # As a legend prints it: nothing for a quantity with no unit (an SPI).
        asset.served_unit = shown_unit(variable.unit.symbol)
        asset.served_stats = {
            "min": variable.served(asset.stats_min),
            "max": variable.served(asset.stats_max),
            "mean": variable.served(asset.stats_mean),
            "std": variable.served_spread(asset.stats_std),
        }

    context = {
        "breadcrumbs_items": breadcrumbs_items,
        "header_title": f"Item Preview - {item}",
        "item": item,
        "map_bounds": map_bounds(item.bounds),
        "assets": assets,
        "grids": grid_labels(item, assets),
        # The product that made it, what it was made from and what was made from it (ADR 0066 §23).
        "lineage": item_lineage(item),
        # How the product says to show each level of its areas (ADR 0067).
        "shapes_levels": level_styles.chosen(level_styles.of_collection(item.collection)),
    }

    return render(request, "visualization/item_preview.html", context)


def item_preview_geojson(request, item_id, asset_id):
    """A GeoJSON asset's document, for the item preview to draw: read from our bucket, as it was written."""
    item = get_org_object_or_404(request, Item, pk=item_id)
    asset = item.assets.filter(pk=asset_id, format="geojson").first()
    if asset is None or asset.location.is_remote:
        raise Http404
    from georiva.core.storage import storage

    with storage.assets.open(asset.href) as document:
        return HttpResponse(document.read(), content_type="application/geo+json")
