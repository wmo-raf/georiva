"""The Timeseries panel on a Collection's admin page (ADR 0058).

Whether the Collection's Timeseries store is keeping up: its route, build
state, how far it covers (the newest run committed, or for a store by period
the end of the newest period committed), how many runs or periods it holds, its
size, chunk shape, last commit and last error. A Collection on Direct gets a
one-line notice — or, if it still keeps a store it no longer uses, that store's
size and a link to delete it.

The page around it is already scoped to the requesting organisation; the panel
is shown to that organisation's admins only.
"""

from django import template
from django.utils.translation import gettext_lazy as _

from georiva.organisations.access import is_org_admin

register = template.Library()

#: How the count of committed periods is named, by the store's period.
PERIOD_COUNT_LABELS = {
    "year": _("Years committed"),
    "month": _("Months committed"),
    "day": _("Days committed"),
}


@register.inclusion_tag("timeseries_store/collection_panel.html", takes_context=True)
def timeseries_store_panel(context, collection):
    request = context.get("request")
    if request is None or not is_org_admin(request):
        return {"shown": False}

    from georiva.core.views.collection_settings import collection_settings

    from ..layout import period_end
    from ..models import TimeseriesStore
    from ..periods import keeps_periods
    from ..refusals import left_out
    from ..views import discard_url, may_discard
    from ..writer import blocked_reason

    full_zarr = collection.keeps_timeseries_store
    store = TimeseriesStore.objects.filter(collection=collection).first()
    context = {
        "shown": True,
        "collection": collection,
        "full_zarr": full_zarr,
        "store": store if full_zarr else None,
        # The Timeseries tab changes what this panel shows: offered to whoever it would let in (ADR 0059).
        "settings_url": collection_settings.tab_links(collection, request.user).get("timeseries"),
    }
    if not full_zarr:
        context["kept_store"] = store
        context["discard_url"] = discard_url(collection) if store and may_discard(request.user) else None
        return context
    if store is None:
        context["by_period"] = keeps_periods(collection)
        context["blocked_because"] = blocked_reason(collection)
        return context
    if store.refused:
        context["left_out"] = left_out(store)

    chunk_shape = " × ".join(str(n) for n in store.chunk_shape) if store.chunk_shape else ""
    if store.period:
        starts = store.committed_period_starts()
        context.update(
            by_period=True,
            committed_until=period_end(max(starts), store.period) if starts else None,
            committed_count=len(starts),
            committed_label=PERIOD_COUNT_LABELS.get(store.period, _("Periods committed")),
            chunk_shape=chunk_shape,
            chunk_dims=_("time × rows × columns"),
        )
    else:
        committed = store.committed()
        context.update(
            by_period=False,
            committed_until=max(committed) if committed else None,
            committed_count=len(committed),
            committed_label=_("Runs committed"),
            chunk_shape=chunk_shape,
            chunk_dims=_("runs × steps × rows × columns"),
        )
    return context
