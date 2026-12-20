"""An asset named the way STAC names it, as the caller may see it.

The Download gate (ADR 0057) and the display address of Shapes (ADR 0067) both
take ``catalog / collection / STAC item id / STAC asset key`` and answer only
for a collection the caller can see. Neither confirms that something it will
not show is there: whatever is missing or hidden is the same 404.
"""

from django.http import Http404

from georiva.core.models import Asset, Collection
from georiva.organisations.access import scoped_queryset
from georiva.stac.ids import parse_stac_item_id
from georiva.stac.serializers import data_asset_key


def addressed_asset(request, catalog_slug, collection_slug, item_id, asset_key):
    """The addressed asset in our bucket, if ``request`` can see its collection; else 404."""
    collection = (
        scoped_queryset(request, Collection.objects.visible_to(request))
        .filter(catalog__slug=catalog_slug, slug=collection_slug)
        .select_related("catalog__organisation")
        .first()
    )
    if collection is None:
        raise Http404("No such collection.")
    try:
        reference_time, valid_time = parse_stac_item_id(item_id)
    except ValueError as error:
        raise Http404("No such item.") from error
    run = {"reference_time__isnull": True} if reference_time is None else {"reference_time": reference_time}
    assets = Asset.objects.filter(
        item__collection=collection, item__time=valid_time, **{f"item__{k}": v for k, v in run.items()}
    ).select_related("item", "variable__collection__catalog__organisation")
    for asset in assets:
        if data_asset_key(asset.variable, asset.format) == asset_key and not asset.location.is_remote:
            return asset
    raise Http404("No such asset.")
