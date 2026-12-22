"""The Catalogs index's tree: an organisation's Catalogs, Collections and Variables (ADR 0059 §2).

Loaded in five queries, whatever the size of the tree, wired together in
memory and rendered whole by ``core/catalog_index_results.html``: the
Catalogs, Collections and Variables, each Variable's default style (its row's
swatch) and, grouped by Collection, how many Items each holds and how recent
they are. The tree
changes nothing: a row leads out to the Collection page or to a Settings tab,
and it offers only what its reader may use.

The address names the row the index opens at (``?node=catalog:12``), the way
the Download access page's does; nothing is stored between visits.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from datetime import UTC
from urllib.parse import urlencode

from django.db.models import Count, Max, Prefetch
from django.urls import reverse
from django.utils import timezone
from django.utils.formats import date_format
from django.utils.timesince import timesince
from django.utils.translation import gettext as _
from django.utils.translation import ngettext

from georiva.core.models import Catalog, Collection, Item, Variable, VariableStyle
from georiva.organisations.ownership import scope_rows

from .badges import DASHED, FILLED, OUTLINE, PLAIN, Badge

CATALOG, COLLECTION, VARIABLE = "catalog", "collection", "variable"
KINDS = {Catalog: CATALOG, Collection: COLLECTION, Variable: VARIABLE}

#: A Collection's visibility, read at a glance: its badge's style and icon.
VISIBILITY_BADGES = {
    Collection.Visibility.PUBLIC: ("public", "globe"),
    Collection.Visibility.PRIVATE: ("private", "lock"),
    Collection.Visibility.INTERNAL: ("internal", "no-view"),
}


def ref_of(node) -> str:
    """How an address names a node: ``"collection:12"``."""
    return f"{KINDS[type(node)]}:{node.pk}"


def index_url(node=None) -> str:
    """The Catalogs index, opened at ``node``: its row in view, everything above it open."""
    url = reverse("catalog:index")
    return f"{url}?{urlencode({'node': ref_of(node)})}" if node is not None else url


@dataclass
class Row:
    """One row of the tree, with what its reader is offered on it."""

    kind: str
    ref: str
    name: str
    slug: str
    badges: list[Badge] = field(default_factory=list)
    #: Where the name leads; None when it is plain text.
    url: str | None = None
    settings_url: str | None = None
    delete_url: str | None = None
    #: A Variable's styling page, opened so that it leads back to this row.
    styling_url: str | None = None
    #: A Variable's default style as a CSS gradient; None when it has no style (it is drawn in grey).
    swatch: str | None = None
    #: What the swatch says on hover: the style and its range in the served unit, and where it leads.
    swatch_label: str = ""
    #: A Collection's Items: how many, and how recent ("latest 3 hours ago"). None on other rows.
    item_count: int | None = None
    latest: str = ""
    #: The exact time ``latest`` is said from, for its tooltip.
    latest_exact: str = ""
    #: Switched off: still in the tree, dimmed.
    dimmed: bool = False
    is_open: bool = False
    #: The row the address named.
    is_target: bool = False
    children: list[Row] = field(default_factory=list)

    @property
    def filter_text(self) -> str:
        """What the filter matches: name and slug."""
        return f"{self.name} {self.slug}".lower()

    @property
    def has_menu(self) -> bool:
        return bool(self.settings_url or self.delete_url)


def _inactive() -> Badge:
    return Badge(_("inactive"), DASHED)


def _style_range(variable, style) -> dict:
    low, high = (variable.served(value) for value in style.min_max_from_stops())
    unit = f" {variable.unit.symbol}" if variable.unit_id else ""
    return {"style": style.name, "low": f"{low:g}", "high": f"{high:g}", "unit": unit}


def swatch_label(variable, style) -> str:
    """What a Variable's swatch says: its default style and that style's range, in the served unit."""
    if style is None or not style.stops:
        return _("No style yet: drawn in grey. Set a style")
    return _("%(style)s · %(low)s to %(high)s%(unit)s · Edit styling") % _style_range(variable, style)


def legend_label(variable, style) -> str:
    """The same, for a swatch that is only looked at and leads nowhere."""
    if style is None or not style.stops:
        return _("No style yet: drawn in grey")
    return _("%(style)s · %(low)s to %(high)s%(unit)s") % _style_range(variable, style)


def latest_label(collection, newest_time, newest_run) -> tuple[str, str]:
    """How recent a Collection's Items are, and the exact time that is said from.

    A forecast is placed by its newest run, since its newest valid time is days ahead;
    anything else by its newest valid time.
    """
    if collection.is_forecast and newest_run is not None:
        when, text = newest_run, _("latest run %(ago)s ago")
    elif newest_time is not None:
        when, text = newest_time, _("latest %(ago)s ago")
    else:
        return "", ""
    exact = date_format(when.astimezone(UTC), "DATETIME_FORMAT") + " UTC"
    if when > timezone.now():
        return _("latest %(date)s") % {"date": date_format(when, "j M Y")}, exact
    # timesince says "1 week, 5 days"; beside a name the leading unit is enough.
    return text % {"ago": timesince(when).split(",")[0]}, exact


def in_tree_order(collections):
    """``collections``, a queryset, in the order the tree lists them."""
    return collections.order_by("sort_order", "name", "slug")


def with_styles(variables):
    """``variables``, a queryset, in the tree's order, with what a row reads: unit and default style."""
    default_style = Prefetch("styles", queryset=VariableStyle.objects.filter(is_default=True))
    return variables.select_related("unit").prefetch_related(default_style).order_by(*Variable.display_order())


def items_by_collection(collection_ids) -> dict[int, dict]:
    """How many Items each Collection holds and how recent they are, for :func:`latest_label`.

    One grouped read of the (collection, time) and (collection, reference_time, time) indexes.
    """
    return {
        row["collection_id"]: row
        for row in Item.objects.filter(collection_id__in=collection_ids)
        .values("collection_id")
        .annotate(count=Count("pk"), newest_time=Max("time"), newest_run=Max("reference_time"))
    }


def collection_badges(collection) -> list[Badge]:
    """What a Collection is, at a glance: switched off, its visibility, a forecast."""
    badges = []
    if not collection.is_active:
        badges.append(_inactive())
    style, icon = VISIBILITY_BADGES.get(collection.visibility, (OUTLINE, None))
    badges.append(Badge(collection.get_visibility_display().lower(), style, icon=icon))
    if collection.is_forecast:
        badges.append(Badge(_("forecast"), FILLED))
    return badges


def catalog_tree(request) -> list[Row]:
    """The tree of the organisation serving ``request``, as ``request.user`` is offered it."""
    # Local imports: the viewsets import the index view, which imports this.
    from .catalog_settings import catalog_settings
    from .collection_settings import collection_settings
    from .variable_settings import variable_settings
    from .viewsets import catalog_viewset, collection_viewset

    user = request.user
    # Each link is gated by the answer its own address gives, so showing and enforcing cannot drift.
    may_change_catalog = catalog_settings.may_change(user)
    may_change_collection = collection_settings.may_change(user)
    may_change_variable = variable_settings.may_change(user)
    may_delete_catalog = catalog_viewset.permission_policy.user_has_permission(user, "delete")
    may_delete_collection = collection_viewset.permission_policy.user_has_permission(user, "delete")

    catalogs = list(scope_rows(request, Catalog.objects.order_by("name", "slug")))
    collections_of = defaultdict(list)
    for collection in scope_rows(request, in_tree_order(Collection.objects.all())):
        collections_of[collection.catalog_id].append(collection)
    variables_of = defaultdict(list)
    for variable in scope_rows(request, with_styles(Variable.objects.all())):
        variables_of[variable.collection_id].append(variable)
    items_of = items_by_collection([c.pk for cs in collections_of.values() for c in cs])

    def variable_row(variable) -> Row:
        badges = []
        if variable.unit_id:
            badges.append(Badge(variable.unit.symbol, PLAIN))
        style = variable.default_style
        if not variable.is_active:
            badges.append(_inactive())
        return Row(
            kind=VARIABLE,
            ref=ref_of(variable),
            name=variable.name,
            slug=variable.slug,
            badges=badges,
            url=variable_settings.settings_url(variable, next_url=index_url(variable)) if may_change_variable else None,
            # The styling page asks no permission of its own, so neither does its button.
            styling_url=variable_settings.tab_url(variable, "styling", next_url=index_url(variable)),
            swatch=(style.css_gradient() or None) if style else None,
            swatch_label=swatch_label(variable, style),
            dimmed=not variable.is_active,
        )

    def collection_row(collection) -> Row:
        items = items_of.get(collection.pk, {})
        latest, latest_exact = latest_label(collection, items.get("newest_time"), items.get("newest_run"))
        return Row(
            kind=COLLECTION,
            ref=ref_of(collection),
            name=collection.name,
            slug=collection.slug,
            badges=collection_badges(collection),
            # Looking comes before changing: the name opens the Collection page.
            url=reverse("collection_items_list", args=[collection.pk]),
            settings_url=(
                collection_settings.settings_url(collection, next_url=index_url(collection))
                if may_change_collection
                else None
            ),
            delete_url=reverse("collection:delete", args=[collection.pk]) if may_delete_collection else None,
            item_count=items.get("count", 0),
            latest=latest,
            latest_exact=latest_exact,
            dimmed=not collection.is_active,
            children=[variable_row(variable) for variable in variables_of[collection.pk]],
        )

    def catalog_row(catalog) -> Row:
        children = [collection_row(collection) for collection in collections_of[catalog.pk]]
        # Neither slug nor file format has a form (ADR 0059 §4): this row is where they are read.
        badges = [Badge(catalog.slug, PLAIN, code=True), Badge(catalog.get_file_format_display(), PLAIN)]
        if not catalog.is_active:
            badges.append(_inactive())
        count = len(children)
        badges.append(Badge(ngettext("%(count)d collection", "%(count)d collections", count) % {"count": count}, PLAIN))
        return Row(
            kind=CATALOG,
            ref=ref_of(catalog),
            name=catalog.name,
            slug=catalog.slug,
            badges=badges,
            # A Catalog has no page of its own: its Settings saves return here, at its row.
            settings_url=catalog_settings.settings_url(catalog) if may_change_catalog else None,
            delete_url=reverse("catalog:delete", args=[catalog.pk]) if may_delete_catalog else None,
            dimmed=not catalog.is_active,
            children=children,
        )

    tree = [catalog_row(catalog) for catalog in catalogs]
    _open_at(tree, request.GET.get("node", ""))
    return tree


def _open_at(tree: list[Row], ref: str) -> None:
    """Mark the row ``ref`` names, and open it and everything above it; every other row stays closed.

    A ref with no row in this tree marks nothing.
    """

    def find(rows, above):
        for row in rows:
            if row.ref == ref:
                row.is_target = True
                row.is_open = True
                for ancestor in above:
                    ancestor.is_open = True
                return True
            if find(row.children, [*above, row]):
                return True
        return False

    if ref:
        find(tree, [])
