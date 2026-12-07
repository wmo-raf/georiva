"""The shared History panel's data (ADR 0030): one subject's Domain events, newest first.

Reads each concrete event table it is asked about through the tenancy
dispatcher, so a panel can never show another organisation's events — nor an
unattributed one, which belongs to nobody. Events are rendered read-only; they
are never snippets.

A subject's page shows its latest few events in the panel. When it has more, the
panel links to the subject's full history, a page beside it that
:func:`history_page` renders, paged by cursor: each page asks every table for
the next events before (or after) the last one shown, so a page costs the same
however deep it is, and an event arriving meanwhile shifts nothing.
"""

import uuid
from dataclasses import dataclass, field
from datetime import datetime

from django.db.models import Min, Q
from django.shortcuts import redirect, render
from django.utils.translation import gettext_lazy as _

from georiva.organisations.ownership import scope_rows

from .models import EventIndex

#: Events the panel on a subject's page shows.
PANEL_LIMIT = 10
#: Events one page of a subject's full history shows.
PAGE_SIZE = 50


@dataclass
class HistoryRow:
    event: object
    type_label: str
    occurred_at: object
    actor: str
    summary: str
    items: list = field(default_factory=list)
    outcome_class: str = "ok"
    correlation_id: object = None
    timeline_url: str | None = None
    subject_url: str | None = None
    links: list = field(default_factory=list)


@dataclass
class History:
    rows: list
    recorded_since: object  # when the first event of any kind was recorded on this instance, or None
    #: The subject's full history, when it has more events than the panel shows.
    all_url: str | None = None


@dataclass
class HistoryPage:
    """One page of a subject's events, newest first, and the cursors either side of it."""

    rows: list
    newer: str | None  # the cursor of the page before this one, or None on the newest
    older: str | None  # the cursor of the page after this one, or None on the oldest


@dataclass(frozen=True)
class AdminLog:
    """A History source beside the Domain events: what people saved in the admin about ``subjects``.

    Wagtail's admin log already records each save with who made it, so a
    settings save is read from there instead of being written twice (ADR 0059).
    Goes in a ``sources`` list in place of an ``(event model, filters)`` pair.
    """

    subjects: list
    #: The log actions shown. A save, by default.
    actions: tuple = ("wagtail.edit",)


class AdminLogEvent:
    """One admin log entry, in the shape :func:`row_for` reads a Domain event in."""

    outcome_class = "ok"
    correlation_id = None

    def __init__(self, entry):
        self.entry = entry
        self.occurred_at = entry.timestamp
        # Log entries are numbered; Domain events and cursors are keyed by UUID.
        self.pk = uuid.UUID(int=entry.pk)
        self.actor = entry.user_display_name
        # A Settings tab's save (ADR 0059), read by the module that wrote it.
        from georiva.core.views.settings_tabs import tab_save_of

        self.tab_save = tab_save_of(entry)
        self.label = _("Settings saved") if self.tab_save else entry.formatter.label

    def summary(self):
        saved = self.tab_save
        if saved is None:
            return str(self.entry.message)
        # Named when the save was of something within the History's subject: a Collection's Variable.
        if saved.of:
            return _("%(tab)s settings of %(object)s saved") % {"tab": saved.tab, "object": saved.of}
        return _("%(tab)s settings saved") % {"tab": saved.tab}

    def snapshot_items(self):
        fields = (self.entry.data or {}).get("fields")
        return [(_("Changed"), ", ".join(fields))] if fields else []

    def subject_url(self):
        return None

    def extra_links(self):
        return []


#: The largest key a log entry can have; a Domain event's UUID is almost always beyond it.
_MAX_LOG_ENTRY_PK = 2**63 - 1


def _admin_log_events(request, source, *, cursor, going_newer, size):
    from django.contrib.contenttypes.models import ContentType
    from wagtail.models import ModelLogEntry

    subjects = Q()
    for subject in source.subjects:
        content_type = ContentType.objects.get_for_model(subject, for_concrete_model=False)
        subjects |= Q(content_type=content_type, object_id=str(subject.pk))
    if not subjects:
        return []
    queryset = scope_rows(request, ModelLogEntry.objects.filter(subjects, action__in=source.actions))
    if cursor is not None:
        at, pk = cursor
        if going_newer:
            beyond = Q(timestamp__gt=at)
            if pk.int <= _MAX_LOG_ENTRY_PK:
                beyond |= Q(timestamp=at, pk__gt=pk.int)
        else:
            beyond = Q(timestamp__lt=at)
            # Every entry at that instant sorts before a key no entry can have.
            beyond |= Q(timestamp=at, pk__lt=pk.int) if pk.int <= _MAX_LOG_ENTRY_PK else Q(timestamp=at)
        queryset = queryset.filter(beyond)
    order = ("timestamp", "pk") if going_newer else ("-timestamp", "-pk")
    return [AdminLogEvent(entry) for entry in queryset.select_related("user").order_by(*order)[: size + 1]]


def recorded_since():
    return EventIndex.objects.aggregate(first=Min("occurred_at"))["first"]


def build_history(request, sources, *, limit=PANEL_LIMIT, all_url=None) -> History:
    """``sources`` is ``[(event model, {filter: value}), ...]``; rows merge newest first.
    A source may also be an :class:`AdminLog`.

    ``all_url`` is the subject's full history: the panel links to it when there
    are more events than ``limit``."""
    page = history_page_of(request, sources, size=limit)
    return History(
        rows=page.rows,
        recorded_since=recorded_since(),
        all_url=all_url if page.older else None,
    )


def history_page_of(request, sources, *, before=None, after=None, size=PAGE_SIZE) -> HistoryPage:
    """One page of ``sources``' events: the newest, or those just ``before`` or ``after`` a cursor.

    Events order by ``(occurred_at, pk)``, so two events at the same instant
    still have a place, and a cursor names exactly one of them."""
    going_newer = after is not None
    cursor = _decode(after if going_newer else before)
    events = []
    for source in sources:
        if isinstance(source, AdminLog):
            events.extend(_admin_log_events(request, source, cursor=cursor, going_newer=going_newer, size=size))
            continue
        model, filters = source
        queryset = scope_rows(request, model._default_manager.filter(**filters))
        if cursor is not None:
            at, pk = cursor
            if going_newer:
                queryset = queryset.filter(Q(occurred_at__gt=at) | Q(occurred_at=at, pk__gt=pk))
            else:
                queryset = queryset.filter(Q(occurred_at__lt=at) | Q(occurred_at=at, pk__lt=pk))
        order = ("occurred_at", "pk") if going_newer else ("-occurred_at", "-pk")
        events.extend(queryset.order_by(*order)[: size + 1])

    events.sort(key=lambda event: (event.occurred_at, event.pk), reverse=not going_newer)
    more = len(events) > size
    events = events[:size]
    if going_newer:
        events.reverse()
    has_newer = more if going_newer else cursor is not None
    has_older = cursor is not None if going_newer else more
    return HistoryPage(
        rows=[row_for(event) for event in events],
        newer=_encode(events[0]) if events and has_newer else None,
        older=_encode(events[-1]) if events and has_older else None,
    )


def history_page(request, sources, *, breadcrumbs, title, icon="history"):
    """A subject's full history: ``breadcrumbs`` is the trail to the subject's page,
    its last crumb that page, and "History" is added after it."""
    before, after = request.GET.get("before"), request.GET.get("after")
    page = history_page_of(request, sources, before=before, after=after)
    if after and page.newer is None:
        # Back at the newest events: the page without a cursor, which stays current.
        return redirect(request.path)
    return render(
        request,
        "georivaevents/history_page.html",
        {
            "breadcrumbs_items": [*breadcrumbs, {"url": None, "label": _("History")}],
            "header_title": _("History — %s") % title,
            "header_icon": icon,
            "page": page,
            "recorded_since": recorded_since(),
        },
    )


def _encode(event) -> str:
    return f"{event.occurred_at.isoformat()}_{event.pk}"


def _decode(cursor) -> tuple | None:
    if not cursor:
        return None
    at, _sep, pk = cursor.rpartition("_")
    try:
        return datetime.fromisoformat(at), uuid.UUID(pk)
    except ValueError:
        return None


def row_for(event) -> HistoryRow:
    """The one shape every list of events renders from: History, failures, Trace."""
    from .timeline import timeline_url

    return HistoryRow(
        event=event,
        type_label=event.label,
        occurred_at=event.occurred_at,
        actor=event.actor,
        summary=event.summary(),
        items=event.snapshot_items(),
        outcome_class=event.outcome_class,
        correlation_id=event.correlation_id,
        timeline_url=timeline_url(event.correlation_id, event.pk) if event.correlation_id else None,
        subject_url=event.subject_url(),
        links=event.extra_links(),
    )
