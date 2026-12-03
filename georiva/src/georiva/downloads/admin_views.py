"""The Data access page: where an organisation decides who takes its files (ADR 0057 §9).

One page, several tabs, each its own URL under ``data-access/``. :data:`TABS`
names them in order; a later tab (Data users, Groups, All grants, Download log)
adds its entry there and a view rendering ``downloads/data_access/base.html``.

Every member opens it; only an org admin (or the instance admin) changes
anything on it. Every view resolves nodes through :class:`DatasetTree`, which
holds only the organisation serving the request, so another organisation's node
is simply not found.
"""

from __future__ import annotations

from dataclasses import dataclass

from django.http import Http404, JsonResponse
from django.middleware.csrf import get_token
from django.shortcuts import render
from django.template.loader import render_to_string
from django.urls import reverse
from django.utils.translation import gettext as _
from django.utils.translation import gettext_lazy
from django.views.decorators.http import require_GET, require_POST

from georiva.core.models import DownloadAccess
from georiva.organisations.access import is_org_admin, require_active_org, require_org_member

from .access import effective_download_access
from .datasets import (
    CATALOG,
    COLLECTION,
    INHERIT,
    VARIABLE,
    DatasetTree,
    InvalidChange,
    choices_for,
    grants_reaching,
    kind_of,
    ref_of,
)


@dataclass(frozen=True)
class Tab:
    key: str
    label: str
    url_name: str


TABS = [
    Tab("datasets", gettext_lazy("Datasets"), "data_access"),
]

SETTING_LABELS = {
    INHERIT: gettext_lazy("Inherit"),
    DownloadAccess.OPEN.value: DownloadAccess.OPEN.label,
    DownloadAccess.RESTRICTED.value: DownloadAccess.RESTRICTED.label,
}
KIND_LABELS = {
    CATALOG: gettext_lazy("catalog"),
    COLLECTION: gettext_lazy("collection"),
    VARIABLE: gettext_lazy("variable"),
}


def tab_context(request, active: str, label: str) -> dict:
    """What every tab's template needs: the breadcrumb trail, the tab strip, the role."""
    organisation = require_active_org(request)
    return {
        "breadcrumbs_items": [
            {"url": reverse("wagtailadmin_home"), "label": _("Home")},
            {"url": reverse("data_access"), "label": _("Data access")},
            {"url": None, "label": label},
        ],
        "header_title": _("Data access — %s") % label,
        "header_icon": "lock",
        "organisation": organisation,
        "tabs": [{"label": tab.label, "url": reverse(tab.url_name), "active": tab.key == active} for tab in TABS],
        "can_change": is_org_admin(request),
    }


# -- Datasets tab ------------------------------------------------------------


@require_GET
def datasets(request):
    require_org_member(request)
    context = tab_context(request, "datasets", _("Datasets"))
    context["data_access_config"] = {
        "nodesUrl": reverse("data_access_nodes"),
        "setUrl": reverse("data_access_set"),
        "canChange": context["can_change"],
        "csrfToken": get_token(request),
        "settingLabels": {key: str(label) for key, label in SETTING_LABELS.items()},
        "text": {
            "selected": _("%(count)s selected"),
            "inherits": _("inherits"),
            "restricted": _("Restricted"),
            "failed": _("That change could not be saved."),
        },
    }
    return render(request, "downloads/data_access/datasets.html", context)


def node_json(tree: DatasetTree, node, *, with_path: bool = False) -> dict:
    """A node as the tree draws it: its own setting and its effective lock."""
    effective = effective_download_access(node)
    kind = kind_of(node)
    data = {
        "ref": ref_of(node),
        "kind": kind,
        "name": node.name,
        "own": node.download_access or None,
        "effective": effective.setting.value,
        "restricted": effective.is_restricted,
        "source": ref_of(effective.source) if effective.source is not None else None,
        "detail_url": reverse(f"data_access_{kind}", args=[node.pk]),
        "children_url": None,
        "choices": list(choices_for(node)),
    }
    if kind != VARIABLE and tree.children(node):
        data["children_url"] = reverse(f"data_access_{kind}_children", args=[node.pk])
    if with_path:
        data["path"] = [ancestor.name for ancestor in tree.ancestors(node)]
    return data


@require_GET
def dataset_nodes(request):
    """The tree's top level (its catalogs), or a flat list of matches when searching or filtering."""
    require_org_member(request)
    tree = DatasetTree.for_request(request)
    query = request.GET.get("q", "")
    restricted_only = request.GET.get("restricted") in ("1", "true", "on")
    if query.strip() or restricted_only:
        nodes = tree.search(query, restricted_only=restricted_only)
        return JsonResponse({"nodes": [node_json(tree, n, with_path=True) for n in nodes], "flat": True})
    return JsonResponse({"nodes": [node_json(tree, n) for n in tree.catalogs], "flat": False})


def _children(request, kind, pk):
    require_org_member(request)
    tree = DatasetTree.for_request(request)
    node = tree.node(kind, pk)
    if node is None:
        raise Http404("No such node in this organisation.")
    return JsonResponse({"nodes": [node_json(tree, child) for child in tree.children(node)]})


@require_GET
def catalog_children(request, catalog_pk):
    return _children(request, CATALOG, catalog_pk)


@require_GET
def collection_children(request, collection_pk):
    return _children(request, COLLECTION, collection_pk)


def _detail(request, kind, pk):
    """The detail pane for one node: its setting control, effective setting and file count."""
    require_org_member(request)
    tree = DatasetTree.for_request(request)
    node = tree.node(kind, pk)
    if node is None:
        raise Http404("No such node in this organisation.")
    effective = effective_download_access(node)
    source = effective.source
    return render(
        request,
        "downloads/data_access/_node_detail.html",
        {
            "node": node,
            "ref": ref_of(node),
            "kind_label": KIND_LABELS[kind],
            "path": tree.ancestors(node),
            "own": node.download_access or INHERIT,
            "choices": [(choice, SETTING_LABELS[choice]) for choice in choices_for(node)],
            "effective": effective,
            "source_is_self": source is node,
            "source": source,
            "source_kind_label": KIND_LABELS[kind_of(source)] if source is not None else "",
            "file_count": tree.file_count(node),
            "grants": grants_reaching(node),
            "can_change": is_org_admin(request),
        },
    )


@require_GET
def catalog_detail(request, catalog_pk):
    return _detail(request, CATALOG, catalog_pk)


@require_GET
def collection_detail(request, collection_pk):
    return _detail(request, COLLECTION, collection_pk)


@require_GET
def variable_detail(request, variable_pk):
    return _detail(request, VARIABLE, variable_pk)


@require_POST
def set_access(request):
    """Set one node, or several, to Open, Restricted or Inherit.

    Nothing becomes Restricted unconfirmed: when the change would newly restrict
    anything and the post does not carry ``confirmed``, nothing is saved and the
    answer is a 409 carrying the confirmation to show (file counts, the links
    that stop working, the grants already in place).
    """
    if not is_org_admin(request):
        # Answered here rather than raised: the admin turns a raised
        # PermissionDenied into a redirect, which a script cannot tell from success.
        return JsonResponse({"error": _("Only organisation admins can change download access.")}, status=403)
    tree = DatasetTree.for_request(request)
    try:
        change = tree.propose(request.POST.getlist("nodes"), request.POST.get("setting", ""))
    except LookupError:
        raise Http404("No such node in this organisation.") from None
    except InvalidChange as e:
        return JsonResponse({"error": str(e)}, status=400)

    if change.restricts_anything and request.POST.get("confirmed") != "1":
        html = render_to_string(
            "downloads/data_access/_confirm_restrict.html",
            {
                "rows": [{**row, "kind_label": KIND_LABELS[row["kind"]]} for row in change.summary()],
                "setting_label": SETTING_LABELS[change.setting],
            },
            request=request,
        )
        return JsonResponse({"confirm": html}, status=409)

    changed = change.save()
    return JsonResponse({"changed": changed, "nodes": [node_json(tree, node) for node in change.nodes]})
