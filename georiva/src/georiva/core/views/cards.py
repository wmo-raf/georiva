"""Card listings: many things of a kind, to scan, filter and open (``ui_patterns.md``).

The Feeds listing is the first; a plugin's listing is built the same way. A listing
view mixes :class:`CardListingMixin` into Wagtail's ``BaseListingView`` (or a
snippet's ``IndexView``), builds its rows as :class:`CardRow` subclasses, and
extends ``core/cards/listing_results.html`` for its results fragment, filling the
card's slots. The page shell links ``core/css/cards.css``, ``core/css/status.css``
and ``core/js/cards.js``.

**Rows are built in Python.** Every row of the organisation is built, then
filtered, searched, sorted and paged as a list, so chips can count over the whole
set and rows of different models can be listed together. That suits tens to a few
hundred rows; a listing that may hold thousands needs a queryset of its own.
"""

from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, field

from django.utils.functional import cached_property


@dataclass
class CardRow:
    """What the card skeleton and the mixin read of one row; a listing subclasses it.

    ``status`` is any state with ``label``, ``color`` (``critical``, ``warning``,
    ``positive``, ``info`` or ``grey``), ``icon`` and ``rank``: drawn by
    ``core/status/_chip.html``. Ranked low is worse.
    """

    name: str
    detail_url: str
    icon: str
    status: object
    #: A muted word after the name, its kind; also the icon's tooltip.
    label: str = ""
    #: Switched off by its operator: dimmed, its status drawn dashed.
    is_inactive: bool = False
    #: Extra classes on the card, for a listing's own styling of a kind of row.
    classname: str = ""
    #: The texts the header search box looks in; the name always.
    search_texts: list = field(default_factory=list)

    def matches(self, query):
        """Whether the search box's text is in the row's name or its other texts."""
        query = query.casefold()
        return any(query in str(text).casefold() for text in [self.name, *self.search_texts] if text)


@dataclass(frozen=True)
class ChipOption:
    key: str
    label: str
    icon: str | None = None
    #: Extra classes on the chip, for a listing's own styling of it.
    classname: str = ""


@dataclass(frozen=True)
class ChipGroup:
    """One row of filter chips, each with how many rows it would show.

    A group counts over the rows the groups declared before it leave, ignoring its
    own filter and the search, so clicking a chip never hides the others. Options
    are shown in the order given; one matching nothing is left out unless it is
    the selected one. An unknown value in the address is ignored.
    """

    #: The query parameter, ``?<param>=<key>``.
    param: str
    #: The group's name, read by a screen reader.
    label: str
    #: The chip showing every row, "All kinds".
    all_label: str
    options: list
    key_of: Callable
    #: Keys matching several others, ``{alias: {key, …}}``: one with an option is a chip
    #: counting them all, one without is a filter only.
    aliases: dict = field(default_factory=dict)

    def matches(self, key, selected):
        return key in self.aliases[selected] if selected in self.aliases else key == selected


@dataclass(frozen=True)
class SortOption:
    value: str
    label: str
    key: Callable


class CardListingMixin:
    """Filter chips, a sort and the header search over a list of :class:`CardRow`.

    A listing sets ``chip_groups``, ``sort_options`` (the first is the default),
    ``noun_plural`` and ``add_label``; gives a ``BaseListingView`` a ``get_add_url()`` (a
    snippet's ``IndexView`` has its own); and implements :meth:`get_rows` and, for what
    costs a query per row, :meth:`decorate_page`.

    Its names keep clear of Wagtail's: ``active_filters`` is the listing's filter pills, so
    the chips' selection is ``chip_filters``.
    """

    is_searchable = True
    chip_groups: list = []
    sort_options: list = []
    #: "feeds": what the empty states say there is none of.
    noun_plural = ""
    #: "Add your first feed": the link shown when there is nothing at all.
    add_label = ""

    def get_rows(self):
        """Every row of the organisation, unfiltered."""
        raise NotImplementedError

    def decorate_page(self, rows):
        """Load what only the page's rows show, in a fixed number of queries."""

    @cached_property
    def all_rows(self):
        return list(self.get_rows())

    @cached_property
    def chip_filters(self):
        """Each group's selected key, or None."""
        active = {}
        for group in self.chip_groups:
            value = self.request.GET.get(group.param)
            known = {option.key for option in group.options} | set(group.aliases)
            active[group.param] = value if value in known else None
        return active

    @cached_property
    def active_sort(self):
        requested = self.request.GET.get("sort")
        values = [option.value for option in self.sort_options]
        return requested if requested in values else values[0]

    @property
    def has_filters(self):
        return any(self.chip_filters.values())

    def _narrowed(self, rows, groups):
        for group in groups:
            key = self.chip_filters[group.param]
            if key is not None:
                rows = [row for row in rows if group.matches(group.key_of(row), key)]
        return rows

    def get_queryset(self):
        rows = self._narrowed(self.all_rows, self.chip_groups)
        if self.is_searching:
            rows = [row for row in rows if row.matches(self.search_query)]
        sort = next(option for option in self.sort_options if option.value == self.active_sort)
        return sorted(rows, key=sort.key)

    def listing_url(self, **changes):
        """This listing's URL keeping search, sort and the other filters, back on its first page."""
        params = self.request.GET.copy()
        params.pop(self.page_kwarg, None)
        for key, value in changes.items():
            if value is None:
                params.pop(key, None)
            else:
                params[key] = value
        encoded = params.urlencode()
        return f"?{encoded}" if encoded else "?"

    def _chip_group_context(self, index, group):
        rows = self._narrowed(self.all_rows, self.chip_groups[:index])
        counts = Counter(group.key_of(row) for row in rows)
        for alias, keys in group.aliases.items():
            counts[alias] = sum(counts[key] for key in keys)
        active = self.chip_filters[group.param]
        return {
            "param": group.param,
            "label": group.label,
            "all_label": group.all_label,
            "all_url": self.listing_url(**{group.param: None}),
            "all_count": len(rows),
            "active": active,
            "chips": [
                {
                    "key": option.key,
                    "label": option.label,
                    "icon": option.icon,
                    "classname": option.classname,
                    "count": counts[option.key],
                    "url": self.listing_url(**{group.param: option.key}),
                    "on": option.key == active,
                }
                for option in group.options
                if counts[option.key] or option.key == active
            ],
        }

    def get_context_data(self, **kwargs):
        context = super().get_context_data(**kwargs)
        self.decorate_page(context["object_list"])
        context["rows"] = context["object_list"]
        context["chip_groups"] = [self._chip_group_context(i, group) for i, group in enumerate(self.chip_groups)]
        context["chip_groups_by_param"] = {group["param"]: group for group in context["chip_groups"]}
        context["chip_filters"] = self.chip_filters
        context["has_filters"] = self.has_filters
        context["active_sort"] = self.active_sort
        context["sort_options"] = [{"value": option.value, "label": option.label} for option in self.sort_options]
        context["noun_plural"] = self.noun_plural
        # A snippet's IndexView has its own, checked against the user's permission.
        context["add_url"] = self.get_add_url() if hasattr(self, "get_add_url") else None
        context["add_label"] = self.add_label
        context["clear_filters_url"] = self.listing_url(q=None, **{group.param: None for group in self.chip_groups})
        return context
