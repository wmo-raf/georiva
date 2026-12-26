from django.core.paginator import InvalidPage
from django.db.models import Case, Count, F, OuterRef, Subquery, When
from django.shortcuts import render
from django.urls import reverse
from django.utils.functional import cached_property
from django.utils.translation import gettext_lazy as _
from wagtail.admin.paginator import WagtailPaginator
from wagtail.admin.views.generic import IndexView
from wagtail.admin.widgets.button import HeaderButton

from georiva.core import feed_permissions, raster_crs, retention
from georiva.core.models import Catalog, Collection, Item, Variable
from georiva.events.history import AdminLog, build_history
from georiva.organisations.access import get_org_object_or_404, org_role


def get_collection_items_url(collection):
    return reverse("collection_items_list", args=[collection.pk])


class CatalogIndexView(IndexView):
    """The Catalogs index: one tree of Catalog → Collection → Variable (ADR 0059 §2).

    The organisation's whole tree is rendered in one request, so there is no
    pagination and no header search: a filter box over the tree narrows it in
    the page. Built on Wagtail's generic IndexView for its header, breadcrumbs
    and permission check (any Catalog permission opens it); the tree itself is
    ``catalog_tree.py``'s.
    """

    model = Catalog
    paginate_by = None
    is_searchable = False
    page_title = _("Catalogs")

    @cached_property
    def header_buttons(self):
        # The one way to make a Catalog or a Collection (ADR 0059 §1), for whoever may add a feed.
        if not feed_permissions.may_add_any(self.request.user):
            return []
        return [HeaderButton(_("Add data"), url=reverse("add_data"), icon_name="plus")]

    def get_queryset(self):
        # The tree loads its own rows, all three levels through the tenancy dispatcher.
        return Catalog.objects.none()

    def get_context_data(self, *args, **kwargs):
        from .catalog_tree import catalog_tree

        context = super().get_context_data(*args, **kwargs)
        context["tree"] = catalog_tree(self.request)
        context["add_data_url"] = reverse("add_data") if feed_permissions.may_add_any(self.request.user) else None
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
        collection.variables.select_related("unit", "source_unit")
        .prefetch_related("styles")
        .order_by(*Variable.display_order()),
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

    # Download access is read here and set on the Download access page (ADR 0057 §9), which every member opens.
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

    # Each Variable's swatch is its legend and its way to Styling, and comes back here (as in the Catalogs tree).
    # The styling page asks no permission of its own, so neither does its swatch.
    from .catalog_tree import swatch_label

    for variable in all_variables:
        style = variable.default_style
        variable.swatch = (style.css_gradient() or None) if style else None
        variable.swatch_label = swatch_label(variable, style)
        variable.styling_url = variable_settings.tab_url(variable, "styling", next_url=request.get_full_path())

    # Where each Variable is shown in an App (ADR 0063, #959): every app, asked as this operator, the ones the
    # site hides included and marked, so a binding can be checked before visitors are offered it.
    from georiva.pages.home.portal_apps import variable_app_links

    app_links = variable_app_links(request, all_variables, include_hidden=True)
    for variable in all_variables:
        variable.app_links = app_links.get(variable.pk, [])

    # A derived product's Variable is made by it, not read from a source band; areas it draws have no range.
    from georiva.processing.products import draws_areas, producer_of

    product = producer_of(collection) if collection.derived_by else None
    if product is not None:
        made_by = {"name": product.name, "url": reverse("products_page", args=[product.pk])}
        areas = draws_areas(product)
        for variable in all_variables:
            variable.made_by_product = made_by
            variable.no_range = areas

    # Each fact with a tab leads to it: only for someone the tab would let in, only a tab this Collection has.
    settings_links = collection_settings.tab_links(collection, request.user)

    context = {
        "breadcrumbs_items": _collection_breadcrumbs(collection),
        "collection": collection,
        # Its feed's harvest carries its forecast settings out, not the cleanup (ADR 0042 §14).
        "is_harvested": retention.is_harvested(collection),
        "crs_labels": raster_crs.labels_of_collection(collection),
        # Shown only to someone the Settings tabs would let in (ADR 0059).
        "settings_url": collection_settings.settings_url(collection) if settings_links else None,
        "settings_links": settings_links,
        "catalog": collection.catalog,
        "download_access": download_access,
        "download_access_inherited_from": download_access.source if download_access.source != collection else None,
        "data_access_url": manage_url(collection) if org_role(request) is not None else None,
        "variable_list": variable_list,
        "all_variables": all_variables,
        "any_app_links": bool(app_links),
        "active_var_slug": active_var_slug,
        "active_variable": active_variable,
        # Two items of different runs share a valid time; the data, not the forecast flag, says it has runs (#685).
        "has_runs": has_runs,
        "can_delete_items": can_delete_items,
        "page_obj": page_obj,
        "paginator": paginator,
        "elided_page_range": elided_page_range,
        "feeders": collection_feeders(collection, product),
        # The products reading it and those suggested for its data (ADR 0066 §22).
        "derived_products": collection_products(request, collection),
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


def collection_products(request, collection) -> dict:
    """What the Derived products panel draws: the product making ``collection``, the products
    reading it, and those suggested for it (ADR 0066 §22, §23)."""
    from georiva.processing.views import suggested

    return {
        **suggested.context(request, [collection], collection.catalog.organisation),
        "derived_from": suggested.maker(request, collection),
    }


def collection_feeders(collection, product) -> list[dict]:
    """What fills ``collection``, each with a link to its page: the pull and harvest
    feeds linked to it, the catalog's push feed when it reads files for this
    collection, and ``product``, the derived product that writes into it (``producer_of``)."""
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

    if product is not None:
        feeders.append(
            {"kind": _("Derived product"), "name": product.name, "url": reverse("products_page", args=[product.pk])}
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
    """The Add Data front door: route to the setup wizard matching how the data arrives, for whoever
    may add that kind of feed."""
    from georiva.harvest.models import HarvestFeed
    from georiva.ingestion.models import PushFeed

    user = request.user
    feed_permissions.require(feed_permissions.may_add_any(user))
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
            "automated_url": reverse("data_feed_add_select") if feed_permissions.may_add_pull_feed(user) else None,
            "upload_url": reverse("upload_wizard_step1") if feed_permissions.may_add(user, PushFeed) else None,
            "harvest_url": reverse("harvest_wizard_step1") if feed_permissions.may_add(user, HarvestFeed) else None,
        },
    )
