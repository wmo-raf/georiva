"""Events nobody owns: the one deliberately unscoped listing (ADR 0030).

A null organisation means *unattributed* — a delivery whose key names an
organisation or catalog that does not exist. Showing it on a tenant's surface
would leak one institution's file paths to another, so the tenancy dispatcher
reads it as "belongs to nobody" and every scoped panel omits it. The instance
administrator still has to be able to find and fix misrouted files, and this
page is where: superusers only, and unscoped on purpose.
"""

import uuid

from django.core.exceptions import PermissionDenied
from django.shortcuts import render
from django.urls import reverse
from django.utils.translation import gettext as _

from .history import HistoryRow, row_for
from .registry import event_types, installed_tables

LIMIT = 200
PAGE_SIZE = 50


def unattributed_events(request):
    if not request.user.is_superuser:
        raise PermissionDenied(_("Unattributed events are visible to the instance administrator only."))

    existing = installed_tables()
    rows: list[HistoryRow] = []
    for model in event_types():
        if model._meta.db_table not in existing:
            continue
        # Deliberately not ``scope_rows``: these rows belong to nobody.
        for event in model._default_manager.filter(organisation__isnull=True).order_by("-occurred_at")[:LIMIT]:
            rows.append(row_for(event))
    rows.sort(key=lambda row: row.occurred_at, reverse=True)

    return render(
        request,
        "georivaevents/unattributed.html",
        {
            "rows": rows[:LIMIT],
            "breadcrumbs_items": [
                {"url": reverse("wagtailadmin_home"), "label": _("Home")},
                {"url": None, "label": _("Unattributed events")},
            ],
            "header_title": _("Unattributed events"),
            "header_icon": "warning",
        },
    )


def _uuid_param(request, name):
    try:
        return uuid.UUID(request.GET[name])
    except (KeyError, ValueError):
        return None


def timeline(request, correlation_id):
    """One whole chain, oldest first (ADR 0030): everything that shares a Correlation.

    Reads the index table and fetches details per type from the registry, so it
    works whichever plugins are installed — a type whose table is absent is
    drawn without details. Scoped through the tenancy dispatcher: a viewer sees
    their own organisation's events, and learns only that the chain continues
    elsewhere when rows exist beyond their scope.

    ``?from=<event>`` draws one branch of the chain; ``?event=<event>`` marks
    one event and opens the group folding it. A folded repeat is sent without
    its members (#611): ``?repeat=<its first member>`` draws it open, one
    ``&page=`` of members at a time. With ``&fragment=members`` the response is
    that page alone, offering the way further in the direction ``&more=``
    (``earlier`` or ``later``) it was fetched in.
    """
    from django.http import Http404

    from georiva.organisations.ownership import scope_rows

    from .models import EventIndex
    from .registry import model_for
    from .timeline import Entry, build_layout

    everything = EventIndex.objects.filter(correlation_id=correlation_id)
    visible = list(scope_rows(request, everything).order_by("occurred_at", "event_id"))
    if not visible:
        raise Http404(_("No such chain."))
    # Unattributed rows belong to nobody and are not hinted at; only another
    # organisation's part of the chain is.
    continues_elsewhere = everything.filter(organisation__isnull=False).count() > len(visible)

    existing = installed_tables()

    def tables(index_rows):
        """``(model, ids)`` per type among ``index_rows`` whose table is installed here."""
        by_type: dict[str, list] = {}
        for row in index_rows:
            by_type.setdefault(row.event_type, []).append(row.event_id)
        for key, ids in by_type.items():
            model = model_for(key)
            if model is not None and model._meta.db_table in existing:
                yield model, ids

    # The rail needs every event's cause, but only what it draws needs its details:
    # a chain of thousands folds into a few rows (#611).
    causes = {}
    for model, ids in tables(visible):
        causes.update(model._default_manager.filter(pk__in=ids).values_list("pk", "caused_by_id"))

    # Indexed, but its type may not be installed here or its table gone:
    # then it is drawn from the index alone, and its own cause is unknown.
    entries = [
        Entry(
            id=index_row.event_id,
            event_type=index_row.event_type,
            occurred_at=index_row.occurred_at,
            outcome_class=index_row.outcome_class,
            caused_by_id=causes.get(index_row.event_id),
        )
        for index_row in visible
    ]

    focus = _uuid_param(request, "from")
    open_repeat = _uuid_param(request, "repeat")
    layout = build_layout(entries, target=_uuid_param(request, "event"), focus=focus, open_repeat=open_repeat)
    if layout is None:
        raise Http404(_("No such event in this chain."))

    fragment = request.GET.get("fragment") == "members"
    repeat = layout.repeat(open_repeat) if open_repeat else None
    if fragment and repeat is None:
        raise Http404(_("No such repeat in this chain."))
    if repeat is not None and "page" in request.GET:
        try:
            repeat.turn_to(int(request.GET["page"]))
        except ValueError:
            pass

    drawn = {entry.id: entry for entry in layout.drawn()}
    index_by_id = {row.event_id: row for row in visible}
    for model, ids in tables(index_by_id[event_id] for event_id in drawn):
        for event in model._default_manager.filter(pk__in=ids):
            drawn[event.pk].row = row_for(event)

    if fragment:
        # Fetched by "earlier" or "later": only the way further on in that direction.
        more = request.GET.get("more", "later")
        return render(
            request,
            "georivaevents/_timeline_repeat_members.html",
            {
                "repeat": repeat,
                "focus": layout.rows[0].entry if focus else None,
                "earlier": more == "earlier",
                "later": more == "later",
            },
        )

    return render(
        request,
        "georivaevents/timeline.html",
        {
            "layout": layout,
            "focus": layout.rows[0].entry if focus else None,
            "continues_elsewhere": continues_elsewhere,
            "correlation_id": correlation_id,
            "breadcrumbs_items": [
                {"url": reverse("wagtailadmin_home"), "label": _("Home")},
                {"url": None, "label": _("Timeline %(id)s") % {"id": str(correlation_id)[:8]}},
            ],
            "header_title": _("Timeline %(id)s") % {"id": str(correlation_id)[:8]},
            "header_icon": "history",
        },
    )


def failures(request):
    """Every failed and refused event in the window, newest first (ADR 0033).

    Behind the home page's Feed health panel (its "Failure history" link, ADR 0064), under
    the ADR 0030 exception, and reached only from it: no menu entry. ``?type=&group=``
    narrows it to one failure group, as the panel's footnote links to a collection's.
    """
    from urllib.parse import urlencode

    from django.core.paginator import Paginator

    from .failures import failure_index, rows_for, window_days

    index = failure_index(request)
    event_type, group_key = request.GET.get("type"), request.GET.get("group", "")
    if event_type:
        index = index.filter(event_type=event_type, failure_group_key=group_key)
    page = Paginator(index.order_by("-occurred_at", "event_id"), PAGE_SIZE).get_page(request.GET.get("page"))
    rows = rows_for(list(page.object_list))
    group_label = rows[0].event.failure_group().label if event_type and rows else None

    return render(
        request,
        "georivaevents/failures.html",
        {
            "rows": rows,
            "page": page,
            "days": window_days(),
            "group_label": group_label,
            "filter_query": urlencode({"type": event_type, "group": group_key}) if event_type else "",
            "breadcrumbs_items": [
                {"url": reverse("wagtailadmin_home"), "label": _("Home")},
                {"url": None, "label": _("Failures")},
            ],
            "header_title": _("Failures"),
            "header_icon": "warning",
        },
    )
