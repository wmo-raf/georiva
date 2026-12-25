"""The admin's one way to delete items (ADR 0053).

A confirmation page that says what the delete will do, from a selection on the
collection items page or a whole model run. Selected rows are deleted in the
request; a whole run goes to ``delete_run_items`` on ``georiva-default``.
The snippet's own delete view and bulk delete send people here.
"""

from __future__ import annotations

from datetime import UTC, datetime
from urllib.parse import urlencode

from django.core.exceptions import PermissionDenied
from django.shortcuts import redirect, render
from django.urls import reverse
from django.utils.translation import gettext_lazy as _
from django.utils.translation import ngettext
from wagtail.admin import messages
from wagtail.permission_policies import ModelPermissionPolicy
from wagtail.snippets.views.snippets import DeleteView as SnippetDeleteView

from georiva.core import item_deletion
from georiva.core.models import Collection, Item
from georiva.organisations.access import get_org_object_or_404

from .admin import get_collection_items_url

#: The most items one request deletes: a page holds 25, and a hand-made URL is
#: no way around the task a whole run goes through.
MAX_SELECTED = 100

#: How each origin brings its items back, as the confirmation page says it.
ORIGIN_TEXT = {
    item_deletion.DERIVED: (_("Derived"), _("Recomputed from its inputs straight away.")),
    item_deletion.HARVESTED: (
        _("Harvested"),
        _("Indexed again at the next harvest, while still within the feed's window."),
    ),
    item_deletion.SOURCES: (
        _("Fetched by a data feed"),
        _("Ingested again from its source file at the next Sweep."),
    ),
    item_deletion.UPLOADED: (
        _("Uploaded or pushed"),
        _("Comes back when its file is uploaded again."),
    ),
    item_deletion.OTHER: (_("Other"), _("Nothing brings these back on its own.")),
}


def may_delete_items(user) -> bool:
    return ModelPermissionPolicy(Item).user_has_permission(user, "delete")


def item_delete_url(collection_pk, *, item_ids=(), reference_time=None, var="") -> str:
    """The confirmation page for some of a collection's items, or one of its model runs."""
    params = [("id", pk) for pk in item_ids]
    if reference_time is not None:
        params.append(("run", reference_time.isoformat()))
    if var:
        params.append(("var", var))
    return f"{reverse('collection_items_delete', args=[collection_pk])}?{urlencode(params)}"


def _parse_run(value) -> datetime | None:
    if not value:
        return None
    try:
        return datetime.fromisoformat(value)
    except ValueError:
        return None


def collection_items_delete(request, collection_pk):
    collection = get_org_object_or_404(request, Collection.objects.select_related("catalog"), pk=collection_pk)
    if not may_delete_items(request.user):
        raise PermissionDenied

    source = request.POST if request.method == "POST" else request.GET
    var = source.get("var", "")
    items_url = get_collection_items_url(collection) + (f"?{urlencode({'var': var})}" if var else "")
    reference_time = _parse_run(source.get("run"))
    item_ids = [int(value) for value in source.getlist("id") if value.isdigit()]

    if reference_time is None and not item_ids:
        messages.error(request, _("Select the items to delete first."))
        return redirect(items_url)
    if reference_time is None and len(item_ids) > MAX_SELECTED:
        messages.error(request, _("Delete at most %(max)d items at once.") % {"max": MAX_SELECTED})
        return redirect(items_url)

    items = item_deletion.items_of(collection, item_ids=item_ids, reference_time=reference_time)

    if request.method == "POST":
        if reference_time is not None:
            from georiva.core.tasks import delete_run_items

            delete_run_items.delay(collection.pk, reference_time.isoformat(), request.user.pk)
            messages.success(
                request,
                _("Deleting the %(run)s UTC run. Its items disappear once the task has finished.")
                % {"run": reference_time.astimezone(UTC).strftime("%Y-%m-%d %H:%M")},
            )
        else:
            count = item_deletion.delete(collection, items, user=request.user)
            messages.success(
                request,
                ngettext("Deleted %(count)d item.", "Deleted %(count)d items.", count) % {"count": count},
            )
        return redirect(items_url)

    plan = item_deletion.plan(collection, items)
    if not plan.item_count:
        messages.error(request, _("Those items are no longer there."))
        return redirect(items_url)

    active_variable = collection.variables.filter(slug=var).first() if var else None
    return render(
        request,
        "core/collection_items_delete.html",
        {
            "breadcrumbs_items": [
                {"url": reverse("wagtailadmin_home"), "label": _("Home")},
                {"url": reverse("catalog:index"), "label": _("Catalogs")},
                {"url": items_url, "label": collection.name},
                {"url": None, "label": _("Delete items")},
            ],
            "header_title": _("Delete items — %s") % collection.name,
            "header_icon": "bin",
            "collection": collection,
            "plan": plan,
            "origin_rows": [(*ORIGIN_TEXT[origin], count) for origin, count in plan.origin_rows],
            "recomputed": sorted(plan.recomputed.items()),
            "reference_time": reference_time,
            "item_ids": plan.item_ids if reference_time is None else [],
            "var": var,
            "active_variable": active_variable,
            "items_url": items_url,
        },
    )


class ItemDeleteView(SnippetDeleteView):
    """The Item snippet's delete, sent to the one delete that does the rest (ADR 0053 §2)."""

    def get(self, request, *args, **kwargs):
        return redirect(item_delete_url(self.object.collection_id, item_ids=[self.object.pk]))

    post = get
