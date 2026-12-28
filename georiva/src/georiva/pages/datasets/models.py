from datetime import MAXYEAR, MINYEAR, date

from django.core.paginator import Paginator
from django.core.validators import MinValueValidator
from django.db import models
from django.db.models import Exists, OuterRef
from django.shortcuts import render
from django.utils.dateparse import parse_date
from wagtail.admin.paginator import WagtailPaginator
from wagtail.admin.panels import FieldPanel, MultiFieldPanel
from wagtail.contrib.routable_page.models import RoutablePageMixin, path
from wagtail.models import Page

from georiva.analysis.zonal_stats.service import offered_levels
from georiva.core import raster_crs
from georiva.core.grids import grid_labels
from georiva.core.machine_plane import (
    MARTIN_PREFIX,
    martin_boundary_stats_url,
    org_slug_of,
    titiler_encoded_preview_url,
)
from georiva.core.models import Asset, Catalog, Collection, Item, Variable, visible_q
from georiva.core.storage.asset_location import showable_q, store_q
from georiva.core.topics import topics_of
from georiva.core.utils import get_full_url_by_request
from georiva.downloads.access import display_path
from georiva.edr.ids import edr_collection_path
from georiva.organisations.access import (
    get_org_object_or_404,
    get_via_scoped_parent_or_404,
    scoped_queryset,
)
from georiva.organisations.lookups import PAGE_TREE
from georiva.pages.datasets.connect import connect_context
from georiva.pages.datasets.open_data import download_rows, iso_utc, slice_values, store_cards
from georiva.pages.datasets.runs import listed_run, parse_run
from georiva.pages.home.portal_apps import variable_app_links
from georiva.processing.output_facts import area_counts_by_item
from georiva.processing.products import level_styles
from georiva.stac.ids import stac_item_path

ITEMS_PER_PAGE = 24
DEFAULT_COLLECTIONS_PER_PAGE = 20


def date_label(date_str: str) -> str:
    """The date filter as read, at the granularity it was picked.

    ``2026`` → "2026", ``2026-03`` → "Mar 2026", ``2026-03-02`` → "02 Mar 2026",
    ``2026-03-02T06:00`` → "02 Mar 2026 06:00 UTC". The raw value when it is
    none of these, so a hand-typed filter still shows what was asked.
    """
    if not date_str:
        return ""
    day_part, _, hour_part = date_str.partition("T")
    parts = day_part.split("-")
    try:
        if len(parts) == 1:
            return str(int(parts[0]))
        if len(parts) == 2:
            return date(int(parts[0]), int(parts[1]), 1).strftime("%b %Y")
        day = parse_date(day_part)
        if day is None:
            return date_str
        if hour_part:
            hour = int(hour_part.split(":")[0])
            return f"{day:%d %b %Y} {hour:02d}:00 UTC"
        return f"{day:%d %b %Y}"
    except (ValueError, OverflowError):
        return date_str


# unit: label suffix for the level value
# ascending: True = sort smallest first (e.g. 2m before 100m), False = largest first (e.g. 1000 hPa before 500 hPa)
VERTICAL_DIMENSION_CONFIG = {
    "isobaricInhPa": {"unit": "hPa", "ascending": False},
    "isobaricLayer": {"unit": "hPa", "ascending": False},
    "heightAboveGround": {"unit": "m", "ascending": True},
    "depthBelowLandLayer": {"unit": "m", "ascending": True},
}


def _get_variable_vertical_info(variable):
    """Return (vertical_dimension, vertical_value) from the first source that has one."""
    if not variable.sources:
        return None, None
    for block in variable.sources:
        vd = block.value.get("vertical_dimension") or ""
        vv = block.value.get("vertical_value")
        if vd:
            return vd, vv
    return None, None


def _format_level_label(vd, vv):
    unit = VERTICAL_DIMENSION_CONFIG.get(vd, {}).get("unit", "")
    value_str = f"{vv:g}"
    return f"{value_str} {unit}" if unit else value_str


#: How many app marks a sidebar row draws before it says "+n".
APP_MARKS_SHOWN = 2


def _mark_apps(variable, links):
    """Set ``variable.app_marks`` (the apps showing it, once each, at most
    :data:`APP_MARKS_SHOWN`), ``app_marks_more`` (how many past those) and
    ``app_marks_label`` (every one, for a tooltip and a screen reader)."""
    apps = list({link.app.plugin: link.app for link in links}.values())
    variable.app_marks = apps[:APP_MARKS_SHOWN]
    variable.app_marks_more = max(len(apps) - APP_MARKS_SHOWN, 0)
    variable.app_marks_label = ", ".join(app.title for app in apps)


def _group_variables_by_level(variables):
    """
    Return (ungrouped, sorted_groups).
    ungrouped: variables with no vertical_dimension or vertical_value, in original order.
    sorted_groups: list of {label, value, variables} dicts keyed by
                   (vertical_dimension, vertical_value), sorted per-dimension config.
    """
    ungrouped = []
    groups = {}
    dim_order = {}  # tracks which vertical_dimensions appear, preserving first-seen order

    for variable in variables:
        vd, vv = _get_variable_vertical_info(variable)
        if not vd or vv is None:
            ungrouped.append(variable)
        else:
            key = (vd, vv)
            if key not in groups:
                groups[key] = {
                    "label": _format_level_label(vd, vv),
                    "value": vv,
                    "dim": vd,
                    "variables": [],
                }
            if vd not in dim_order:
                dim_order[vd] = len(dim_order)
            groups[key]["variables"].append(variable)

    def sort_key(g):
        cfg = VERTICAL_DIMENSION_CONFIG.get(g["dim"], {})
        ascending = cfg.get("ascending", False)
        return (dim_order[g["dim"]], g["value"] if ascending else -g["value"])

    sorted_groups = sorted(groups.values(), key=sort_key)
    return ungrouped, sorted_groups


def _group_assets_by_level(assets):
    """
    Like _group_variables_by_level but for Asset objects (uses asset.variable for level info).
    Returns (ungrouped_assets, sorted_groups) where each group has {label, value, dim, assets}.
    """
    ungrouped = []
    groups = {}
    dim_order = {}

    for asset in assets:
        vd, vv = _get_variable_vertical_info(asset.variable)
        if not vd or vv is None:
            ungrouped.append(asset)
        else:
            key = (vd, vv)
            if key not in groups:
                groups[key] = {
                    "label": _format_level_label(vd, vv),
                    "value": vv,
                    "dim": vd,
                    "assets": [],
                }
            if vd not in dim_order:
                dim_order[vd] = len(dim_order)
            groups[key]["assets"].append(asset)

    def sort_key(g):
        cfg = VERTICAL_DIMENSION_CONFIG.get(g["dim"], {})
        ascending = cfg.get("ascending", False)
        return (dim_order[g["dim"]], g["value"] if ascending else -g["value"])

    sorted_groups = sorted(groups.values(), key=sort_key)
    return ungrouped, sorted_groups


class DatasetsIndexPage(RoutablePageMixin, Page):
    ORGANISATION_LOOKUP = PAGE_TREE

    """
    Landing page for browsing datasets.

    Routes:
        /datasets/                              → all collections, filterable + paginated
        /datasets/<catalog_slug>/               → catalog detail + its collections
        /datasets/<catalog_slug>/<collection_slug>/  → collection detail
        /datasets/<catalog_slug>/<collection_slug>/items/<item_id>/  → item detail
    """

    # Operator-configurable fields
    intro_text = models.TextField(
        blank=True, verbose_name="Introduction", help_text="Optional intro shown above the dataset listing."
    )
    collections_per_page = models.PositiveIntegerField(
        default=DEFAULT_COLLECTIONS_PER_PAGE,
        validators=[MinValueValidator(1)],
        help_text="Number of collections to show per page.",
    )

    # One per portal, i.e. one per organisation's HomePage — not one per instance.
    max_count_per_parent = 1
    parent_page_types = ["home.HomePage"]
    subpage_types = []

    content_panels = Page.content_panels + [
        MultiFieldPanel(
            [
                FieldPanel("intro_text"),
                FieldPanel("collections_per_page"),
            ],
            heading="Configuration",
        ),
    ]

    class Meta:
        verbose_name = "Datasets Index Page"

    # -------------------------------------------------------------------------
    # Routes
    # -------------------------------------------------------------------------

    @path("")
    def index(self, request):
        """All catalogs — filterable by topic and time resolution. Paginated."""

        catalogs = self._base_catalogs_qs(request)
        catalogs, filters = self._apply_catalog_filters(request, catalogs)

        # A page saved before 0 was refused may still hold it.
        paginator = Paginator(catalogs, self.collections_per_page or DEFAULT_COLLECTIONS_PER_PAGE)
        page_obj = paginator.get_page(request.GET.get("page"))

        # What each filter is set to, as its header says it: a value nothing here carries, as it was asked for.
        options = self._catalog_filter_context(request)
        topic_names = {topic.slug: topic.name for topic in options["topics"]}
        resolution_names = dict(options["time_resolutions"])

        return render(
            request,
            "datasets/index.html",
            {
                "page": self,
                "catalogs": page_obj,
                "page_range": paginator.get_elided_page_range(page_obj.number),
                "filters": filters,
                "topic_label": topic_names.get(filters["topic"], filters["topic"]),
                "resolution_label": resolution_names.get(filters["resolution"], filters["resolution"]),
                **options,
            },
        )

    @path("<slug:catalog_slug>/")
    def catalog_detail(self, request, catalog_slug):
        """Catalog landing page — shows catalog metadata + all its collections."""

        catalog = self._org_catalog(request, catalog_slug)
        collections = self._base_collections_qs(request).filter(catalog=catalog).with_item_count()

        return render(
            request,
            "datasets/catalog_detail.html",
            {
                "page": self,
                "catalog": catalog,
                "collections": collections,
            },
        )

    @path("<slug:catalog_slug>/<slug:collection_slug>/")
    def collection_detail(self, request, catalog_slug, collection_slug):

        catalog = self._org_catalog(request, catalog_slug)
        collection = self._org_collection(request, catalog, collection_slug)

        variables = list(collection.variables.filter(is_active=True).order_by(*Variable.display_order()))

        # --- Filters ---
        active_var_slug = request.GET.get("variable", "").strip()
        date_str = request.GET.get("date", "").strip()
        run_str = request.GET.get("run", "").strip()

        # Validate active variable — must belong to this collection
        named_var_slug = active_var_slug if active_var_slug in {v.slug for v in variables} else ""
        if not named_var_slug:
            active_var_slug = variables[0].slug if variables else ""

        # --- Run ---
        # A forecast page lists one run: the one asked for, else the latest
        # complete one, or one holding the date filtered by (pages/datasets/runs.py).
        # Other collections filter by a run only when one is asked for.
        # The run an App link is opened at (#958): only one the visitor chose,
        # and that is listed. The default run is the app's own default, and a
        # link copied from it should not stay on a run since superseded.
        run = None
        chosen_run = None
        base_items_qs = Item.objects.filter(collection=collection)
        if date_str:
            base_items_qs = self._apply_date_filter(base_items_qs, date_str)
        if collection.is_forecast:
            run = listed_run(collection, run_str, named_var_slug, dated=base_items_qs if date_str else None)
            run_time = run.reference_time
            chosen_run = run_time if run_str and not run.unavailable else None
        else:
            run_time = parse_run(run_str) if run_str else None

        # --- Variable coverage ---
        # Check which variables have at least one asset the page can show — one
        # Titiler draws, or Shapes (ADR 0067) — in the current filtered item set.
        # Used to disable variables with no data and to fall back the active
        # variable if it has no coverage.
        if run_time:
            base_items_qs = base_items_qs.filter(reference_time=run_time)

        coverage_qs = (
            Asset.objects.filter(
                showable_q(),
                item__in=base_items_qs,
                variable__is_active=True,
            )
            .values_list("variable__slug", "format")
            .distinct()
        )
        coverage = {slug for slug, _ in coverage_qs}
        # Variables whose items hold Shapes and nothing Titiler draws: their
        # cards say what each holds, and no tile service is offered for them.
        drawn = {slug for slug, fmt in coverage_qs if fmt != Asset.Format.GEOJSON}
        shapes_variables = coverage - drawn

        # Annotate variables with a drawable-coverage flag, and with the apps that
        # show them (ADR 0063): every app is asked once, for the whole sidebar.
        app_links = variable_app_links(request, variables, run=chosen_run)
        for variable in variables:
            variable.has_coverage = variable.slug in coverage
            _mark_apps(variable, app_links.get(variable.pk, []))

        ungrouped_variables, variable_groups = _group_variables_by_level(variables)

        # Mark the group containing the active variable as open; fall back to first group
        active_group_marked = False
        for group in variable_groups:
            group["is_active"] = active_var_slug in {v.slug for v in group["variables"]}
            if group["is_active"]:
                active_group_marked = True
        if not active_group_marked and variable_groups:
            variable_groups[0]["is_active"] = True

        # Fall back active variable to first one with drawable coverage
        if not active_var_slug or active_var_slug not in coverage:
            fallback = next((v for v in variables if v.has_coverage), None)
            active_var_slug = fallback.slug if fallback else active_var_slug

        active_variable = next((v for v in variables if v.slug == active_var_slug), None)
        # Its level too: variables at different levels may share a name.
        active_level = next((g["label"] for g in variable_groups if active_variable in g["variables"]), "")

        # --- Item queryset ---
        # Only items that have an asset the page can show for the active variable.
        # Asked as a semi-join, not a join: a join needs DISTINCT, which stops
        # Postgres reading Item in (collection_id, time) order and stopping at
        # the page's end, so it sorts every matching row instead (#764).
        items_qs = (
            base_items_qs.filter(
                Exists(
                    Asset.objects.filter(
                        showable_q(),
                        item=OuterRef("pk"),
                        variable__slug=active_var_slug,
                        variable__is_active=True,
                    )
                )
            )
            # Each card's thumbnail is a Titiler URL, and Titiler URLs open with
            # the owning organisation — read from the item rather than from the
            # page context, so the chain is walked once per page, not per card.
            .select_related("collection__catalog__organisation")
            # The thumbnail's version token reads the item's drawable asset.
            .prefetch_related("assets__variable__styles")
            .order_by("time" if collection.is_forecast else "-time")
        )

        page_number = request.GET.get("p", 1)
        paginator = WagtailPaginator(items_qs, ITEMS_PER_PAGE)
        items_page = paginator.get_page(page_number)
        page_range = paginator.get_elided_page_range(items_page.number)

        # Shapes have no thumbnail: each card says what its item holds instead,
        # read from the summary its product published (ADR 0066 §15).
        shapes_active = active_var_slug in shapes_variables
        if shapes_active:
            facts = area_counts_by_item(item.pk for item in items_page)
            for item in items_page:
                item.shapes_facts = facts.get(item.pk, [])

        filters = {
            "variable": active_var_slug,
            "date": date_str,
            "run": run_str,
        }

        crs_labels = raster_crs.labels_of_collection(collection)
        return render(
            request,
            "datasets/collection_detail.html",
            {
                "page": self,
                "catalog": catalog,
                "collection": collection,
                # A fact nobody stated has no row, as any other here.
                "crs_labels": [] if crs_labels == [str(raster_crs.NOT_STATED)] else crs_labels,
                "variables": variables,
                "ungrouped_variables": ungrouped_variables,
                "variable_groups": variable_groups,
                "active_var_slug": active_var_slug,
                "active_variable": active_variable,
                "active_level": active_level,
                "connect": connect_context(request, catalog, collection, active_variable, shapes=shapes_active),
                "shapes_active": shapes_active,
                "app_links": app_links.get(active_variable.pk, []) if active_variable else [],
                "items": items_page,
                "page_range": page_range,
                "filters": filters,
                "date_label": date_label(date_str),
                "run": run,
                "catalog_slug": catalog.slug,
                "collection_slug": collection.slug,
                "edr_collection_url": edr_collection_path(collection),
            },
        )

    @path("<slug:catalog_slug>/<slug:collection_slug>/items/<int:item_id>/")
    def collection_item_detail(self, request, catalog_slug, collection_slug, item_id):

        catalog = self._org_catalog(request, catalog_slug)
        collection = self._org_collection(request, catalog, collection_slug)
        # Reached only through the collection resolved above, which the
        # organisation filter has already narrowed.
        item = get_via_scoped_parent_or_404(
            Item.objects.filter(collection=collection),
            pk=item_id,
        )

        # Assets the map shows, one per variable: a COG or a Store asset Titiler
        # draws, or Shapes the page draws itself (ADR 0067).
        map_assets = list(
            item.assets.filter(showable_q(), variable__is_active=True)
            .select_related("variable__unit", "variable__collection__catalog")
            .prefetch_related("variable__styles")
            .order_by(*Variable.display_order(through="variable__"))
        )

        # Encoded texture URLs by variable — derived on demand by Titiler, from
        # the COG or the Upstream store (ADR 0044 §9), at the variable's current
        # render range (ADR 0021), so a min/max edit is live on the next request
        # with nothing to regenerate.
        texture_urls = {
            a.variable.slug: titiler_encoded_preview_url(item, a.variable, a) for a in map_assets if a.is_drawable
        }
        texture_bounds = {a.variable.slug: a.extent for a in map_assets if a.is_drawable}
        # Shapes are fetched from their display address and drawn by the page,
        # where the variable has nothing Titiler draws (ADR 0067).
        shapes_urls = {
            a.variable.slug: display_path(a) for a in map_assets if a.is_shapes and a.variable.slug not in texture_urls
        }
        # One map entry per variable: its raster, else its Shapes.
        map_assets = [a for a in map_assets if not (a.is_shapes and a.variable.slug in texture_urls)]

        # All downloadable assets for the downloads section. A Store asset is
        # not a file — its href is the whole repository — so it is never one.
        downloadable_assets = (
            item.assets.filter(
                format__in=[
                    Asset.Format.COG,
                    Asset.Format.GEOTIFF,
                    Asset.Format.GEOJSON,
                ],
                variable__is_active=True,
            )
            .select_related("variable__unit", "variable__source_unit")
            .order_by(*Variable.display_order(through="variable__"), "format")
        )

        # Store assets: how to open the field instead of downloading it — the
        # store address and the array, as STAC exposes them (ADR 0044 §3).
        store_assets = (
            item.assets.filter(store_q(), variable__is_active=True)
            .select_related("variable__unit")
            .order_by(*Variable.display_order(through="variable__"))
        )

        # Resolve active variable from ?variable= param
        active_var_slug = request.GET.get("variable", "").strip()
        map_slugs = [a.variable.slug for a in map_assets]
        if active_var_slug not in map_slugs:
            active_var_slug = map_slugs[0] if map_slugs else ""

        # The item's STAC document, for each variable on the map so the link can
        # follow it; with nothing on the map, for the first variable it holds (#855).
        stac_item_paths = {a.variable.slug: stac_item_path(item, a.variable) for a in map_assets}
        stac_item_href = stac_item_paths.get(active_var_slug)
        if stac_item_href is None:
            held = (
                item.assets.filter(variable__is_active=True)
                .select_related("variable__collection__catalog")
                .order_by(*Variable.display_order(through="variable__"))
                .first()
            )
            stac_item_href = stac_item_path(item, held.variable) if held else ""

        # The area map (ADR 0065): the levels offered, and for each variable the
        # asset its statistics come from. Nothing is computed until a level is
        # picked. A variable whose area map is off has none.
        boundary_levels = offered_levels(collection)
        boundary_assets_by_variable = (
            {a.variable.slug: a.pk for a in map_assets if a.is_drawable and a.variable.has_area_map}
            if boundary_levels
            else {}
        )
        # Initial state is rendered truthfully for the active variable so the
        # control never flashes in before JS can hide it.
        boundary_levels_active = boundary_levels if active_var_slug in boundary_assets_by_variable else []

        # Where the apps this site lists show each variable on the map, opened at
        # this item's run and valid time (#958). The map switches variable in
        # place, so every variable has its links, or none, and the one on the
        # map is shown; no row at all when no app shows any of them.
        app_links = variable_app_links(
            request, [a.variable for a in map_assets], run=item.reference_time, time=item.time
        )
        app_strips = [
            {
                "slug": a.variable.slug,
                "name": a.variable.name,
                "links": app_links.get(a.variable.pk, []),
                "active": a.variable.slug == active_var_slug,
            }
            for a in map_assets
        ]
        if not app_links:
            app_strips = []

        # Open the data: each store once, the slice, its arrays and a snippet.
        open_data = store_cards(item, store_assets, active_var_slug, set(map_slugs))
        # Metadata: the item's times as copyable values, and when it was last written.
        item_times = slice_values(item)
        item_updated = iso_utc(item.modified) if item.modified else ""

        # Previous / next item by time, in this item's own run.
        prev_item = Item.objects.neighbour_shown(item, "prev")
        next_item = Item.objects.neighbour_shown(item, "next")

        # Map layer config for WeatherLayers — serialised as JSON in the template
        map_layers = [
            {
                "slug": a.variable.slug,
                "name": a.variable.name,
                "units": a.variable.shown_unit,
                "url": a.url,
                "palette": a.variable.weather_layers_palette,
                "value_min": a.variable.value_min,
                "value_max": a.variable.value_max,
            }
            for a in map_assets
        ]

        # Group map assets by vertical level for the map panel
        ungrouped_map_assets, map_asset_groups = _group_assets_by_level(map_assets)
        active_group_marked = False
        for group in map_asset_groups:
            group["is_active"] = active_var_slug in {a.variable.slug for a in group["assets"]}
            if group["is_active"]:
                active_group_marked = True
        if not active_group_marked and map_asset_groups:
            map_asset_groups[0]["is_active"] = True

        # Group downloadable assets by vertical level for the downloads section
        ungrouped_downloads, download_groups = _group_assets_by_level(downloadable_assets)
        # As rows: format, size, link, and Python that reads each in the page's unit.
        ungrouped_downloads = download_rows(ungrouped_downloads, active_var_slug, set(map_slugs), request)
        for group in download_groups:
            group["rows"] = download_rows(group["assets"], active_var_slug, set(map_slugs), request)
        all_downloads = ungrouped_downloads + [row for group in download_groups for row in group["rows"]]
        shown_download = next((row for row in all_downloads if row.on_map), all_downloads[0] if all_downloads else None)
        active_dl_marked = False
        for group in download_groups:
            group["is_active"] = active_var_slug in {a.variable.slug for a in group["assets"]}
            if group["is_active"]:
                active_dl_marked = True
        if not active_dl_marked and download_groups:
            download_groups[0]["is_active"] = True

        return render(
            request,
            "datasets/item_detail.html",
            {
                "page": self,
                "catalog": catalog,
                "collection": collection,
                "item": item,
                "active_var_slug": active_var_slug,
                "map_assets": map_assets,
                "texture_urls": texture_urls,
                "texture_bounds": texture_bounds,
                "grids": grid_labels(item, map_assets),
                "shapes_urls": shapes_urls,
                "shapes_levels": level_styles.chosen(level_styles.of_collection(collection)) if shapes_urls else [],
                "ungrouped_map_assets": ungrouped_map_assets,
                "map_asset_groups": map_asset_groups,
                "map_layers": map_layers,
                "ungrouped_downloads": ungrouped_downloads,
                "download_groups": download_groups,
                "all_downloads": all_downloads,
                "shown_download": shown_download,
                "open_data": open_data,
                "app_strips": app_strips,
                "item_times": item_times,
                "item_updated": item_updated,
                "stac_item_href": stac_item_href,
                "stac_item_paths": stac_item_paths,
                "prev_item": prev_item,
                "next_item": next_item,
                "collection_url": f"{self.url}{catalog.slug}/{collection.slug}/",
                "catalog_slug": catalog.slug,
                "collection_slug": collection.slug,
                "edr_collection_url": edr_collection_path(collection),
                "boundary_stats_levels": boundary_levels if boundary_assets_by_variable else [],
                "boundary_assets_by_variable": boundary_assets_by_variable,
                "boundary_levels_active": boundary_levels_active,
                "areas_read_from_store": any(a.location.is_store for a in map_assets),
                "org_slug": org_slug_of(collection),
                # Tenancy travels in the URL Django writes, not in anything the map
                # decides: the tile servers see no usable Host (#272).
                "martin_boundary_stats_url": martin_boundary_stats_url(
                    collection,
                    base=get_full_url_by_request(request, MARTIN_PREFIX),
                ),
            },
        )

    # -------------------------------------------------------------------------
    # Helpers
    # -------------------------------------------------------------------------

    def _apply_date_filter(self, qs, date_str: str):
        """
        Apply a date filter to an Item queryset, interpreting date_str
        according to the collection's picker type.

        picker_type 'date'   → date_str is YYYY-MM-DD → filter by exact date
        picker_type 'month'  → date_str is YYYY-MM    → filter by year + month
        picker_type 'number' → date_str is YYYY       → filter by year

        A date_str that is none of these, or that no calendar has, filters nothing.
        """
        try:
            parts = date_str.split("T")[0].split("-")  # strip time component first
            # Checked here, as the queryset is only evaluated after this returns.
            if not MINYEAR <= int(parts[0]) <= MAXYEAR:
                return qs
            if len(parts) == 1:
                # Year only — e.g. "2025"
                return qs.filter(time__year=int(parts[0]))
            if len(parts) == 2:
                # Year + month — e.g. "2025-03"
                if not 1 <= int(parts[1]) <= 12:
                    return qs
                return qs.filter(time__year=int(parts[0]), time__month=int(parts[1]))
            # Full date or datetime — e.g. "2025-03-15" or "2025-03-15T06:00:00Z"
            parsed = parse_date(parts[0] + "-" + parts[1] + "-" + parts[2])
            if parsed:
                if "T" in date_str:
                    # Has hour component
                    hour = int(date_str.split("T")[1].split(":")[0])
                    if not 0 <= hour <= 23:
                        return qs
                    return qs.filter(time__date=parsed, time__hour=hour)
                return qs.filter(time__date=parsed)
        except (ValueError, AttributeError, IndexError):
            pass
        return qs

    # -------------------------------------------------------------------------
    # Tenant rows
    #
    # A portal is one organisation's, and so is everything it lists. Each route
    # above reaches its catalogs, collections and items through one of these
    # four, which take the organisation from the request Host — never from a
    # path segment, because there is none (#271).
    # -------------------------------------------------------------------------

    def _org_catalog(self, request, catalog_slug):
        """An active catalog of this host's organisation, or 404."""
        return get_org_object_or_404(
            request,
            Catalog.objects.filter(is_active=True),
            slug=catalog_slug,
        )

    def _org_collection(self, request, catalog, collection_slug):
        """A servable collection of ``catalog``, re-checked against this host's org.

        Private collections are here for a signed-in member and absent for
        everybody else, so a portal visitor who may not see one gets the same
        404 they would get for a collection that does not exist (#273).
        """
        return get_org_object_or_404(
            request,
            Collection.objects.visible_to(request).filter(catalog=catalog),
            slug=collection_slug,
        )

    def _base_catalogs_qs(self, request):
        catalogs = scoped_queryset(request, Catalog.objects.filter(is_active=True))
        return catalogs.prefetch_related("topics").order_by("name")

    def _apply_catalog_filters(self, request, qs):
        from django.db.models import Q

        filters = {
            "topic": request.GET.get("topic", ""),
            "resolution": request.GET.get("resolution", ""),
            "q": request.GET.get("q", ""),
        }

        if filters["q"]:
            qs = qs.filter(Q(name__icontains=filters["q"]) | Q(description__icontains=filters["q"]))

        if filters["topic"]:
            qs = qs.filter(topics__slug=filters["topic"])

        if filters["resolution"]:
            qs = qs.filter(
                visible_q(request, prefix="collections__"),
                collections__time_resolution=filters["resolution"],
                collections__is_active=True,
            ).distinct()

        return qs, filters

    def _catalog_filter_context(self, request):
        """Sidebar filter options, drawn from this organisation's holdings only.

        Topics are instance-global shared reference data, but the ones offered
        here are still narrowed to those some catalog of *this* organisation
        carries — otherwise the sidebar advertises subject areas the portal has
        nothing to show for, and hints at what the neighbours publish.
        """
        org_collections = self._base_collections_qs(request)
        active_resolutions = (
            org_collections.exclude(time_resolution="").values_list("time_resolution", flat=True).distinct()
        )
        choices = dict(Collection.TimeResolution.choices)

        return {
            "topics": topics_of(self._base_catalogs_qs(request)),
            "time_resolutions": [
                (value, choices[value]) for value in Collection.TimeResolution.values if value in active_resolutions
            ],
        }

    def _base_collections_qs(self, request):
        return (
            scoped_queryset(request, Collection.objects.visible_to(request))
            .select_related("catalog")
            .prefetch_related("catalog__topics", "variables")
            .order_by("catalog__name", "sort_order", "name")
        )
