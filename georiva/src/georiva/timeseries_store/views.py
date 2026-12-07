"""Deleting a Collection's Timeseries store, once the admin has confirmed it (ADR 0058).

Switching a Collection back to Direct keeps its store, unused, until an admin
confirms deleting it here; the Collection's edit view sends them here after a
save that switched the route. A store still in use — its Collection on Full
Zarr — is never deleted.
"""

from django.contrib import messages
from django.core.exceptions import PermissionDenied
from django.shortcuts import redirect, render
from django.urls import reverse
from django.utils.translation import gettext as _
from django.utils.translation import gettext_lazy

from georiva.core.models import Collection
from georiva.organisations.access import get_org_object_or_404

from .models import TimeseriesStore


def discard_url(collection) -> str | None:
    """Where an admin confirms deleting ``collection``'s store, when it keeps one it no longer uses."""
    if collection.keeps_timeseries_store or not TimeseriesStore.objects.filter(collection=collection).exists():
        return None
    return reverse("timeseries_store_discard", args=[collection.pk])


def may_discard(user) -> bool:
    """Whether ``user`` may delete a store: the answer the Collection's Settings tabs give (ADR 0059 §5),
    asked by this address and by every link to it."""
    from georiva.core.views.collection_settings import collection_settings

    return collection_settings.may_change(user)


def discard_store(request, collection_pk):
    collection = get_org_object_or_404(request, Collection.objects.select_related("catalog"), pk=collection_pk)
    if not may_discard(request.user):
        raise PermissionDenied
    # The question is asked from the Collection's Timeseries tab; either answer returns to its page.
    collection_url = reverse("collection_items_list", args=[collection.pk])
    store = TimeseriesStore.objects.filter(collection=collection).first()
    if store is None:
        messages.info(request, _("%(collection)s keeps no timeseries store.") % {"collection": collection.name})
        return redirect(collection_url)
    if collection.keeps_timeseries_store:
        messages.error(
            request,
            _("%(collection)s reads its timeseries from this store: switch it to Direct before deleting it.")
            % {"collection": collection.name},
        )
        return redirect(collection_url)

    if request.method == "POST":
        store.discard()
        messages.success(
            request, _("Deleted the timeseries store of %(collection)s.") % {"collection": collection.name}
        )
        return redirect(collection_url)

    return render(
        request,
        "georivatimeseriesstore/discard_confirm.html",
        {
            "collection": collection,
            "store": store,
            "collection_url": collection_url,
            "header_title": _("Delete the timeseries store of %(collection)s") % {"collection": collection.name},
            "header_icon": "warning",
            "breadcrumbs_items": [
                {"url": reverse("wagtailadmin_home"), "label": gettext_lazy("Home")},
                {"url": reverse("catalog:index"), "label": gettext_lazy("Catalogs")},
                {"url": collection_url, "label": collection.name},
                {"url": None, "label": gettext_lazy("Delete timeseries store")},
            ],
        },
    )
