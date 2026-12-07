from collections import defaultdict

from django.core.paginator import InvalidPage
from django.db.models import Case, Count, F, OuterRef, Subquery, When
from django.shortcuts import render
from django.urls import reverse
from django.utils.translation import gettext_lazy as _
from wagtail.admin.paginator import WagtailPaginator
from wagtail.admin.ui.tables import BooleanColumn, ButtonsColumnMixin, Table, TitleColumn
from wagtail.admin.views.generic import IndexView
from wagtail.admin.widgets import Button, ButtonWithDropdown

from georiva.core.models import Catalog, Collection, Item, Variable
from georiva.events.history import AdminLog, build_history
from georiva.organisations.access import get_org_object_or_404, org_role

from .tables import LinkColumnWithIcon


def get_collection_items_url(collection):
    return reverse("collection_items_list", args=[collection.pk])


def get_collection_styling_url(collection):
    return reverse("collection_styling", args=[collection.pk])


def _build_collection_columns(collection_viewset, perms):
    """Columns for the per-catalog collections table rendered inside each
    accordion panel. Affordances the user cannot use are not rendered —
    ``perms`` carries the booleans computed from the viewset permission
    policies (the same objects that enforce server-side)."""

    class CollectionButtonsColumn(ButtonsColumnMixin, TitleColumn):
        def get_buttons(self, instance, parent_context):
            more_buttons = []
            if perms["can_change_collection"]:
                edit_url = reverse(collection_viewset.get_url_name("edit"), kwargs={"pk": instance.pk})
                more_buttons.append(
                    Button(
                        _("Edit"),
                        url=edit_url,
                        icon_name="edit",
                        attrs={"aria-label": _("Edit '%(title)s'") % {"title": str(instance)}},
                        priority=10,
                    )
                )
            if perms["can_delete_collection"]:
                delete_url = reverse(collection_viewset.get_url_name("delete"), kwargs={"pk": instance.pk})
                more_buttons.append(
                    Button(
                        _("Delete"),
                        url=delete_url,
                        icon_name="bin",
                        attrs={"aria-label": _("Delete '%(title)s'") % {"title": str(instance)}},
                        priority=20,
                    )
                )

            if not more_buttons:
                return []

            return [
                ButtonWithDropdown(
                    buttons=more_buttons,
                    icon_name="dots-horizontal",
                    attrs={
                        "aria-label": _("More options for '%(title)s'") % {"title": str(instance)},
                    },
                )
            ]

    def get_url(instance):
        # View-only users get a useful destination instead of the gated edit form.
        if perms["can_change_collection"]:
            return reverse(collection_viewset.get_url_name("edit"), kwargs={"pk": instance.pk})
        return get_collection_items_url(instance)

    return [
        CollectionButtonsColumn("name", label=_("Collection"), get_url=get_url),
        BooleanColumn("is_active", label=_("Active")),
        LinkColumnWithIcon("Items", label=_("Items"), icon_name="view", get_url=get_collection_items_url),
        LinkColumnWithIcon("Styling", label=_("Styling"), icon_name="palette", get_url=get_collection_styling_url),
    ]


class CatalogIndexView(IndexView):
    """Catalog listing rendered as an accordion of catalog panels, each
    containing its collections. Built on Wagtail's generic IndexView so the
    admin header search (AJAX results swap) and server-side pagination work
    out of the box. Search matches catalog names and collection names — see
    Catalog.search_fields."""

    model = Catalog
    paginate_by = 20
    page_title = _("Catalogs")

    def _build_catalog_panels(self, catalogs):
        """For the catalogs on the current page, build the render context for
        each accordion panel. Issues at most two queries (the page of catalogs
        plus one batched query for all their collections) regardless of how
        many catalogs are on the page — no N+1."""
        # Local import to avoid a circular import (viewsets imports this view).
        from .catalog_settings import catalog_settings
        from .viewsets import CatalogViewSet, CollectionViewSet

        catalog_viewset = CatalogViewSet()
        collection_viewset = CollectionViewSet()

        # Computed once per request from the same permission policies that
        # enforce server-side, so visibility and enforcement cannot drift.
        user = self.request.user
        catalog_policy = catalog_viewset.permission_policy
        collection_policy = collection_viewset.permission_policy
        perms = {
            "can_change_catalog": catalog_policy.user_has_permission(user, "change"),
            "can_delete_catalog": catalog_policy.user_has_permission(user, "delete"),
            "can_add_collection": collection_policy.user_has_permission(user, "add"),
            "can_change_collection": collection_policy.user_has_permission(user, "change"),
            "can_delete_collection": collection_policy.user_has_permission(user, "delete"),
        }

        columns = _build_collection_columns(collection_viewset, perms)
        # A Catalog's Settings (ADR 0059): the link is gated by the answer its address gives.
        may_change_settings = catalog_settings.may_change(user)
        add_collection_url = reverse(collection_viewset.get_url_name("add")) if perms["can_add_collection"] else None

        ids = [c.pk for c in catalogs]
        cols_by_cat = defaultdict(list)
        if ids:
            # select_related("catalog") because Collection.__str__ (used in the
            # row buttons' aria-labels) dereferences self.catalog — without it
            # rendering the tables would trigger one query per collection.
            collections = Collection.objects.filter(catalog_id__in=ids).select_related("catalog").order_by("name")
            for col in collections:
                cols_by_cat[col.catalog_id].append(col)

        panels = []
        for catalog in catalogs:
            collections = cols_by_cat.get(catalog.pk, [])
            active_count = sum(1 for c in collections if c.is_active)
            panels.append(
                {
                    "catalog": catalog,
                    "settings_url": catalog_settings.settings_url(catalog) if may_change_settings else None,
                    "edit_url": (
                        reverse(catalog_viewset.get_url_name("edit"), kwargs={"pk": catalog.pk})
                        if perms["can_change_catalog"]
                        else None
                    ),
                    "delete_url": (
                        reverse(catalog_viewset.get_url_name("delete"), kwargs={"pk": catalog.pk})
                        if perms["can_delete_catalog"]
                        else None
                    ),
                    "add_collection_url": add_collection_url,
                    "collection_count": len(collections),
                    "active_count": active_count,
                    "has_collections": bool(collections),
                    "collections_table": Table(columns, collections),
                }
            )
        return panels

    def get_context_data(self, *args, **kwargs):
        context = super().get_context_data(*args, **kwargs)
        context["catalog_panels"] = self._build_catalog_panels(list(context["object_list"]))
        return context


def collection_items_list(request, collection_pk):
    collection = get_org_object_or_404(
        request,
        Collection.objects.select_related("catalog", "catalog__boundary"),
        pk=collection_pk,
    )

    # ------------------------------------------------------------------
    # Variables
    # ------------------------------------------------------------------
    # Every Variable for the Variables table, inactive last; the active ones for the Items tabs.
    all_variables = sorted(
        collection.variables.select_related("unit").prefetch_related("styles").order_by(*Variable.display_order()),
        key=lambda variable: not variable.is_active,
    )
    variable_list = [variable for variable in all_variables if variable.is_active]

    # ------------------------------------------------------------------
    # Active variable tab
    # ------------------------------------------------------------------
    active_var_slug = request.GET.get("var", "")
    active_variable = None
    if active_var_slug:
        active_variable = next((v for v in variable_list if v.slug == active_var_slug), None)
        # Unrecognised slug — fall back to "All"
        if not active_variable:
            active_var_slug = ""

    # ------------------------------------------------------------------
    # Items queryset
    # Use a Subquery for asset_count rather than annotate(Count(...)).
    # annotate + COUNT triggered a GROUP BY that conflicted with the extra
    # fields (created, modified) while Item was a hypertable without a primary
    # key; kept as it is since Item became a plain table (ADR 0047).
    # ------------------------------------------------------------------
    from georiva.core.models import Asset

    asset_count_sq = (
        Asset.objects.filter(item=OuterRef("pk")).order_by().values("item").annotate(c=Count("pk")).values("c")
    )

    has_runs = collection.has_runs()
    if has_runs:
        # Newest run first, each run's valid times read forward; items of no run
        # come last, newest valid time first (the Case is null inside a run).
        ordering = (
            F("reference_time").desc(nulls_last=True),
            Case(When(reference_time__isnull=True, then=F("time"))).desc(nulls_last=True),
            "time",
        )
    else:
        ordering = ("-time",)
    items = Item.objects.filter(collection=collection).annotate(asset_count=Subquery(asset_count_sq))
    items = items.order_by(*ordering)

    if active_variable:
        # Only items that have at least one asset for this variable
        items = items.filter(assets__variable=active_variable).distinct()

    # ------------------------------------------------------------------
    # Pagination
    # ------------------------------------------------------------------
    try:
        page_num = int(request.GET.get("p", 1))
    except ValueError:
        page_num = 0

    paginator = WagtailPaginator(items, 25)

    try:
        page_obj = paginator.page(page_num)
    except InvalidPage:
        page_obj = paginator.page(1)

    elided_page_range = paginator.get_elided_page_range(page_obj.number)

    # ------------------------------------------------------------------
    # Attach ingestion_log to each item on this page.
    # Bulk lookup by source_file (convention: "{bucket}:{file_path}") so
    # every item — including GRIB/NetCDF items that are not the last one
    # written — gets the correct status badge.
    # ------------------------------------------------------------------
    from django.db.models import Value
    from django.db.models.functions import Concat

    from georiva.ingestion.models import FileIngestion

    source_files = {item.source_file for item in page_obj.object_list if item.source_file}
    fi_by_source_file = {}
    if source_files:
        for fi in (
            FileIngestion.objects.annotate(_sf=Concat(F("bucket"), Value(":"), F("file_path")))
            .filter(_sf__in=source_files)
            .order_by("-created_at")
        ):
            key = f"{fi.bucket}:{fi.file_path}"
            if key not in fi_by_source_file:
                fi_by_source_file[key] = fi

    for item in page_obj.object_list:
        item.ingestion_log = fi_by_source_file.get(item.source_file)

    # Deleting items (ADR 0053): one item, the checked rows, or the item's whole model run.
    from .item_deletion import item_delete_url, may_delete_items

    can_delete_items = may_delete_items(request.user)
    if can_delete_items:
        for item in page_obj.object_list:
            item.delete_url = item_delete_url(collection.pk, item_ids=[item.pk], var=active_var_slug)
            if item.reference_time is not None:
                item.delete_run_url = item_delete_url(
                    collection.pk, reference_time=item.reference_time, var=active_var_slug
                )

    # Download access is read here and set on the Data access page (ADR 0057 §9), which every member opens.
    from georiva.downloads.access import effective_download_access
    from georiva.downloads.summary import manage_url

    download_access = effective_download_access(collection)

    # ------------------------------------------------------------------
    # Context
    # ------------------------------------------------------------------
    from .collection_settings import collection_settings
    from .variable_settings import variable_settings

    # Each Variable, active or not, leads to its own Settings tabs for someone they would let in.
    if variable_settings.may_change(request.user):
        for variable in all_variables:
            variable.settings_url = variable_settings.settings_url(variable)

    context = {
        "breadcrumbs_items": _collection_breadcrumbs(collection),
        "collection": collection,
        # Shown only to someone the Settings tabs would let in (ADR 0059).
        "settings_url": (
            collection_settings.settings_url(collection) if collection_settings.may_change(request.user) else None
        ),
        "catalog": collection.catalog,
        "download_access": download_access,
        "download_access_inherited_from": download_access.source if download_access.source != collection else None,
        "data_access_url": manage_url(collection) if org_role(request) is not None else None,
        "variable_list": variable_list,
        "all_variables": all_variables,
        "active_var_slug": active_var_slug,
        "active_variable": active_variable,
        # Two items of different runs share a valid time; the data, not the forecast flag, says it has runs (#685).
        "has_runs": has_runs,
        "can_delete_items": can_delete_items,
        "page_obj": page_obj,
        "paginator": paginator,
        "elided_page_range": elided_page_range,
        "feeders": collection_feeders(collection),
        "history": build_history(
            request,
            _collection_history_sources(collection),
            all_url=reverse("collection_history", args=[collection.pk]),
        ),
    }

    return render(request, "core/collection_items.html", context)


def _collection_breadcrumbs(collection, *, leaf_url=None):
    return [
        {"url": reverse("wagtailadmin_home"), "label": _("Home")},
        {"url": reverse("catalog:index"), "label": _("Catalogs")},
        {"url": leaf_url, "label": collection.name},
    ]


def _collection_history_sources(collection):
    """Each time new data was published into the collection, each run it closed or
    reopened, and each save of one of its Settings tabs or of its Variables' (ADR 0059)."""
    from georiva.core.models import ProductPublished
    from georiva.ingestion.models import RunIngestionClosed, RunIngestionReopened

    return [
        (ProductPublished, {"collection": collection}),
        (RunIngestionClosed, {"run__collection": collection}),
        (RunIngestionReopened, {"run__collection": collection}),
        AdminLog([collection, *collection.variables.all()]),
    ]


def collection_history(request, collection_pk):
    """A collection's full history, paged (ADR 0030)."""
    from georiva.events.history import history_page

    collection = get_org_object_or_404(request, Collection.objects.select_related("catalog"), pk=collection_pk)
    return history_page(
        request,
        _collection_history_sources(collection),
        breadcrumbs=_collection_breadcrumbs(collection, leaf_url=get_collection_items_url(collection)),
        title=collection.name,
        icon="folder-open-inverse",
    )


def collection_feeders(collection) -> list[dict]:
    """What fills ``collection``, each with a link to its page: the pull and harvest
    feeds linked to it, the catalog's push feed when it reads files for this
    collection, and the derived products that write into it."""
    from georiva.harvest.models import HarvestFeed
    from georiva.ingestion.models import PushFeed

    feeders = []
    seen = set()
    for link in collection.feed_links.select_related("data_feed"):
        feed = link.data_feed
        if feed.pk in seen:
            continue
        seen.add(feed.pk)
        harvest = issubclass(feed.get_real_instance_class(), HarvestFeed)
        feeders.append(
            {
                "kind": _("Harvest feed") if harvest else _("Pull feed"),
                "name": feed.name,
                "url": reverse("data_feed_detail", kwargs={"pk": feed.pk}),
            }
        )

    push_feed = PushFeed.objects.filter(catalog=collection.catalog_id).first()
    if push_feed is not None and push_feed.variables().filter(collection=collection).exists():
        feeders.append(
            {"kind": _("Push feed"), "name": push_feed.name, "url": reverse("push_feed_page", args=[push_feed.pk])}
        )

    products = {output.product for output in collection.derived_product_outputs.select_related("product__data_feed")}
    for product in sorted(products, key=lambda product: product.pk):
        feeders.append(
            {
                "kind": _("Derived product"),
                "name": product.display_label,
                "url": reverse("derived_product_runs", kwargs={"product_pk": product.pk}),
            }
        )
    return feeders


def plugin_list(request):
    """Admin page listing all installed GeoRiva plugins and their metadata.

    A plugin that contributes a page (ADR 0039) is shown with the address this
    instance serves it from. That address is the operator's own choice, made in
    the environment, so this is the one screen that can answer "where did the
    app end up" without reading a log line or the settings.
    """
    from georiva.config.urls import reserved_segments

    from ..plugins import get_installed_plugins
    from ..web_apps import web_app_mounts

    # The same question the URL conf asked, so a mount it refused is not shown
    # here as an address somebody could visit.
    mounts = {mount.plugin: mount for mount in web_app_mounts(reserved_segments())}
    plugins = get_installed_plugins()
    for plugin in plugins:
        plugin["mount"] = mounts.get(plugin["module"])

    context = {
        "header_title": _("Installed Plugins"),
        "header_icon": "puzzle-piece",
        "breadcrumbs_items": [
            {"url": reverse("wagtailadmin_home"), "label": _("Home")},
            {"url": None, "label": _("Plugins")},
        ],
        "plugins": plugins,
    }
    return render(request, "core/plugin_list.html", context)


def add_data_select(request):
    """The Add Data front door: route to the setup wizard matching how the data arrives."""
    return render(
        request,
        "core/add_data.html",
        {
            # Rendered by the slim header via wagtailadmin/generic/base.html.
            "breadcrumbs_items": [
                {"url": reverse("wagtailadmin_home"), "label": _("Home")},
                {"url": None, "label": _("Add Data")},
            ],
            "header_title": _("Add Data"),
            "header_icon": "plus",
            "automated_url": reverse("data_feed_add_select"),
            "upload_url": reverse("upload_wizard_step1"),
            "harvest_url": reverse("harvest_wizard_step1"),
        },
    )
