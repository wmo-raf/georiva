"""The Object page (``ui_patterns.md``): the page for one thing, whatever its kind.

A header panel (the thing's icon, name, kind and status; at most one primary action
and a ⋯ menu; an alert band only when there is something to act on; its facts), then
a strip of tabs, each its own address, then the tab's body. A feed's page
(``feed_page.py``, ADR 0060) and a derived product's page
(``processing/views/product_page.py``, ADR 0066 §21) are built on it.

What is here is what every kind shares:

- :class:`ObjectPage`, what the header draws, read by ``core/object_page/_header.html``;
- :class:`Tab` and :class:`Fact`;
- the **activity list** of a tab — :func:`activity` with :class:`ActivityRow`, drawn by
  ``core/object_page/_activity_list.html``, and its List | Calendar switch
  (:func:`activity_views`, ``_activity_views.html``);
- :func:`shell_context`: the breadcrumbs and title of a tab, or of a page under one.

A template extends ``core/object_page/base.html`` and fills ``object_header`` (usually by
including ``_header.html``) and ``tab_content``. Its styles are ``core/css/object_page.css``.
"""

from dataclasses import dataclass, field


@dataclass
class Tab:
    slug: str
    label: str
    url: str
    active: bool = False


@dataclass
class Fact:
    """One fact in the header's line under the name."""

    label: str
    value: str
    code: bool = False
    #: Where the value leads, if anywhere.
    url: str = ""


@dataclass
class ActivityRow:
    """One record on an Activity tab: a feed's run or delivery, a product's unit."""

    when: object
    url: str
    outcome: str
    outcome_label: str
    colour: str
    summary: str = ""
    details: list = field(default_factory=list)
    number: str = ""
    #: Links under what happened: ``[(label, url), …]``.
    links: list = field(default_factory=list)
    #: A button posting back: ``{"url", "label", "fields": [(name, value), …]}``, or None.
    action: dict | None = None


@dataclass
class Activity:
    """An Activity tab's list: its chips, its rows and its page."""

    chips: list
    total: int
    active: str | None
    all_url: str
    rows: list
    page: object
    page_range: list
    number_heading: str
    #: The day ``?day=`` narrows it to, or None; and the address without it.
    day: object = None
    day_clear_url: str = ""


ACTIVITY_PER_PAGE = 25


def activity(request, records, *, outcome_field, outcomes, row, number_heading, date_field):
    """An Activity tab's list over ``records``, newest first: chips counting each of ``outcomes``
    (value, label) over all of them, the rows of the page asked for, filtered by ``?outcome=``.
    ``row`` turns one record into an :class:`ActivityRow`.

    ``?day=YYYY-MM-DD`` narrows it all, chips too, to what ``date_field`` puts on that UTC day:
    the day a square of its Calendar view opens."""
    from django.db.models import Count
    from wagtail.admin.paginator import WagtailPaginator

    from .month_calendar import day_bounds, parse_day

    day = parse_day(request.GET.get("day"))
    if day is not None:
        start, end = day_bounds(day)
        records = records.filter(**{f"{date_field}__gte": start, f"{date_field}__lt": end})

    counts = dict(records.order_by().values_list(outcome_field).annotate(n=Count("pk")).values_list(outcome_field, "n"))
    active = request.GET.get("outcome")
    if active not in {value for value, _label in outcomes}:
        active = None

    def url(value, drop=("p",)):
        params = request.GET.copy()
        for name in drop:
            params.pop(name, None)
        if value is None:
            params.pop("outcome", None)
        else:
            params["outcome"] = value
        encoded = params.urlencode()
        return f"?{encoded}" if encoded else "?"

    chips = [
        {"value": value, "label": label, "count": counts.get(value, 0), "url": url(value)}
        for value, label in outcomes
        if counts.get(value) or value == active
    ]
    listed = records.filter(**{outcome_field: active}) if active else records
    paginator = WagtailPaginator(listed, ACTIVITY_PER_PAGE)
    page = paginator.get_page(request.GET.get("p"))
    return Activity(
        chips=chips,
        total=sum(counts.values()),
        active=active,
        all_url=url(None),
        rows=[row(record) for record in page],
        page=page,
        page_range=list(paginator.get_elided_page_range(page.number)),
        number_heading=number_heading,
        day=day,
        day_clear_url=url(active, drop=("p", "day")),
    )


@dataclass
class Views:
    """The List | Calendar switch over an Activity tab."""

    calendar: bool
    list_url: str
    calendar_url: str


def activity_views(request, list_url):
    """Which view of an Activity tab ``?view=`` asks for, and the address of each: the
    Calendar opens on the month of the day the list is narrowed to, if it is."""
    from django.utils.http import urlencode

    from .month_calendar import parse_day

    params = {"view": "calendar"}
    day = parse_day(request.GET.get("day"))
    if day is not None:
        params["month"] = day.strftime("%Y-%m")
    return Views(
        calendar=request.GET.get("view") == "calendar",
        list_url=list_url,
        calendar_url=f"{list_url}?{urlencode(params)}",
    )


@dataclass
class ObjectPage:
    """What an Object page's header draws (``core/object_page/_header.html``)."""

    name: str
    #: The kind's Wagtail icon, and its name in words beside the name.
    icon: str
    kind_label: str
    #: Any state with ``label``, ``color`` and ``icon`` (``core/status/_chip.html``).
    status: object
    tabs: list
    url: str
    #: Switched off by its operator: its status drawn dashed.
    inactive: bool = False
    facts: list = field(default_factory=list)
    #: Why the status is what it is, when there is something to act on: one line, or "".
    reason: str = ""
    #: "critical" for a failure, "note" for something to look at.
    reason_tone: str = "critical"
    #: The one primary action: ``{"label", "url", "icon", "post": bool, "fields": [(name, value)]}``, or None.
    primary: dict | None = None
    #: The ⋯ menu's template, included with the page's context; "" for none.
    menu_template: str = ""
    #: Drawn under the facts, set off by a rule (``gr-panel__band``); "" for none.
    band_template: str = ""
    #: Extra classes on the header, for a kind's own styling (``gfeed-page--pull``).
    classname: str = ""

    @property
    def active_tab(self):
        return next((tab for tab in self.tabs if tab.active), None)

    def activate(self, slug):
        for tab in self.tabs:
            tab.active = tab.slug == slug
        return self


def shell_context(page, *, parents, trail=(), title=None, icon=None) -> dict:
    """The breadcrumbs and title of a tab of ``page``, or of a page under one.

    ``parents`` is the trail down to the thing's listing (Home, then the listing);
    ``trail`` is the breadcrumbs past the thing, for a page under a tab, the last with
    ``url`` None. ``title`` names such a page in the browser's tab; a tab is named by
    its label.
    """
    tab = page.active_tab
    crumbs = list(parents)
    if trail:
        crumbs.append({"url": tab.url if tab else page.url, "label": page.name})
        crumbs += list(trail)
    else:
        crumbs.append({"url": None, "label": page.name})
    return {
        "object_page": page,
        "breadcrumbs_items": crumbs,
        "header_title": f"{title or (tab.label if tab else '')} — {page.name}".lstrip(" —"),
        "header_icon": icon or page.icon,
    }
