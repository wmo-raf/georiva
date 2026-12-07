"""The Timeseries panel on a Collection's admin page (ADR 0058).

Whether the Collection's Timeseries store is keeping up: its route, build
state, the newest run committed, how many runs it holds, its size, chunk shape,
last commit and last error. A Collection on Direct gets a one-line notice.

The page around it is already scoped to the requesting organisation; the panel
is shown to that organisation's admins only.
"""

from django import template

from georiva.organisations.access import is_org_admin

register = template.Library()


@register.inclusion_tag("timeseries_store/collection_panel.html", takes_context=True)
def timeseries_store_panel(context, collection):
    request = context.get("request")
    if request is None or not is_org_admin(request):
        return {"shown": False}

    from georiva.core.models import Collection

    from ..models import TimeseriesStore

    full_zarr = collection.timeseries_route == Collection.TimeseriesRoute.FULL_ZARR
    store = TimeseriesStore.objects.filter(collection=collection).first() if full_zarr else None
    committed = store.committed() if store else {}
    return {
        "shown": True,
        "collection": collection,
        "full_zarr": full_zarr,
        "store": store,
        "committed_until": max(committed) if committed else None,
        "committed_count": len(committed),
        "chunk_shape": " × ".join(str(n) for n in store.chunk_shape) if store and store.chunk_shape else "",
    }
