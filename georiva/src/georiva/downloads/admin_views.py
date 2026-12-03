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
from datetime import date
from urllib.parse import urlencode

from django.contrib.auth import get_user_model
from django.core.paginator import Paginator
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
from georiva.organisations.ownership import scope_rows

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
from .models import RECENT_DAYS, DownloadLog, recent_downloads


@dataclass(frozen=True)
class Tab:
    key: str
    label: str
    url_name: str


TABS = [
    Tab("datasets", gettext_lazy("Datasets"), "data_access"),
    Tab("log", gettext_lazy("Download log"), "data_access_log"),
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


def _initial_node(request) -> dict | None:
    """The node ``?node=<kind>:<pk>`` names, to select on load: the Access tab's link lands here.

    ``path`` lists the refs to expand to reach it. A ref this organisation has no
    node for selects nothing.
    """
    ref = request.GET.get("node")
    if not ref:
        return None
    tree = DatasetTree.for_request(request)
    node = tree.get(ref)
    if node is None:
        return None
    return {
        "ref": ref_of(node),
        "detailUrl": reverse(f"data_access_{kind_of(node)}", args=[node.pk]),
        "path": [ref_of(ancestor) for ancestor in tree.ancestors(node)],
    }


@require_GET
def datasets(request):
    require_org_member(request)
    context = tab_context(request, "datasets", _("Datasets"))
    context["data_access_config"] = {
        "initialNode": _initial_node(request),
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
            "recent_downloads": recent_downloads(node),
            "recent_days": RECENT_DAYS,
            "log_url": log_url_for(node),
            "can_change": is_org_admin(request),
        },
    )


def log_url_for(node) -> str:
    """The Download log tab, narrowed to ``node``'s collection when it has one."""
    collection = node.collection if kind_of(node) == VARIABLE else node
    if kind_of(collection) != COLLECTION:
        return reverse("data_access_log")
    return f"{reverse('data_access_log')}?{urlencode({'collection': f'{collection.catalog.slug}/{collection.slug}'})}"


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


# -- Download log tab --------------------------------------------------------

LOG_PAGE_SIZE = 50


def _date_param(value: str) -> date | None:
    try:
        return date.fromisoformat(value)
    except ValueError:
        return None


@require_GET
def download_log(request):
    """Every download this organisation's gate let through, newest first (ADR 0057 §5).

    Filters, each optional and each ignored when malformed: ``collection``
    (``<catalog slug>/<collection slug>``), ``user`` (a user's pk), and ``from`` /
    ``to`` (dates, inclusive). Rows are filtered on their own slugs, so a row is
    still found after the asset it names is deleted.
    """
    require_org_member(request)
    context = tab_context(request, "log", _("Download log"))
    log = scope_rows(request, DownloadLog.objects.all())

    collection_choices = [
        (f"{catalog}/{collection}", f"{catalog} / {collection}")
        for catalog, collection in log.order_by("catalog_slug", "collection_slug")
        .values_list("catalog_slug", "collection_slug")
        .distinct()
    ]
    user_choices = [
        (user.pk, user.get_username())
        for user in get_user_model().objects.filter(pk__in=log.values("user")).order_by("username")
    ]

    rows = log.select_related("user", "api_key")
    filters = {
        "collection": request.GET.get("collection", ""),
        "user": request.GET.get("user", ""),
        "from": request.GET.get("from", ""),
        "to": request.GET.get("to", ""),
    }
    if "/" in filters["collection"]:
        rows = rows.in_collection(*filters["collection"].split("/", 1))
    if filters["user"].isdigit():
        rows = rows.filter(user_id=int(filters["user"]))
    if start := _date_param(filters["from"]):
        rows = rows.on_or_after(start)
    if end := _date_param(filters["to"]):
        rows = rows.on_or_before(end)

    page = Paginator(rows, LOG_PAGE_SIZE).get_page(request.GET.get("page"))
    query = request.GET.copy()
    query.pop("page", None)
    context.update(
        {
            "rows": page.object_list,
            "page_obj": page,
            "filter_query": query.urlencode(),
            "filters": filters,
            "collection_choices": collection_choices,
            "user_choices": user_choices,
        }
    )
    return render(request, "downloads/data_access/log.html", context)
