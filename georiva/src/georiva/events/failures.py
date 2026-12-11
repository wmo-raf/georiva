"""Recent failed and refused transitions for the active organisation (ADR 0030, ADR 0064).

The one deliberate org-wide listing in the design — an explicit exception to the
decision that retired the Monitoring menu (ADR 0019), justified by silent-failure
detection: a failure has to reach someone who does not already know which object
to open. It reads the index table's outcome class, so it needs no per-type query
to *find* failures; details are then fetched once per type that actually appears.

It is history: what failed in the window, whether or not it has since recovered.
What is wrong *now* is each feed's health, which the home page's Feed health panel
shows; its "Failure history" link leads here. ``?type=&group=`` narrows the page to
one *failure group* — event type plus the event's ``failure_group_key`` (a feed, a
collection, a derived product).
"""

from datetime import timedelta
from urllib.parse import urlencode

from django.conf import settings
from django.urls import reverse
from django.utils import timezone

from georiva.organisations.ownership import scope_rows

from .history import HistoryRow, row_for
from .models import EventIndex, OutcomeClass
from .registry import installed_tables, model_for

DEFAULT_DAYS = 7


def window_days() -> int:
    return int(getattr(settings, "GEORIVA_FAILURES_PANEL_DAYS", DEFAULT_DAYS))


def failure_index(request, *, days=None):
    """The active organisation's failed and refused index rows inside the window."""
    since = timezone.now() - timedelta(days=days if days is not None else window_days())
    return scope_rows(
        request,
        EventIndex.objects.filter(
            outcome_class__in=(OutcomeClass.FAILED, OutcomeClass.REFUSED), occurred_at__gte=since
        ),
    )


def rows_for(index_rows) -> list[HistoryRow]:
    """History rows for ``index_rows``, in their order; a type whose table is gone is skipped."""
    existing = installed_tables()
    wanted: dict[str, list] = {}
    for row in index_rows:
        wanted.setdefault(row.event_type, []).append(row.event_id)
    events = {}
    for key, ids in wanted.items():
        model = model_for(key)
        if model is None or model._meta.db_table not in existing:
            continue
        for event in model._default_manager.filter(pk__in=ids):
            events[event.pk] = event
    return [row_for(events[row.event_id]) for row in index_rows if row.event_id in events]


def failures_url(event_type=None, group_key=None) -> str:
    url = reverse("events_failures")
    if event_type is None:
        return url
    return f"{url}?{urlencode({'type': event_type, 'group': group_key})}"
