"""The Feeds listing: every feed of the organisation, pull, push and harvest, as one
status board (#939).

A catalog has one feed, a pull feed or a push feed (ADR 0034), so the admin lists
them together and tells them apart by a kind tag; the kind is chosen only when a
feed is added, on the Add Data chooser.

Each kind keeps its own health states: a pull feed's are ranked in SQL, a push
feed's are resolved in Python (``ingestion/push_health.py``). Their ranks share one
scale, so the rows are ordered by it whatever their kind. With both kinds in one
list there is no single queryset to page through: the rows are built in Python, over
the tens of feeds an organisation has, and filtered, searched, sorted and paged as
a list.
"""

from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime

from django.db.models import Count
from django.http import QueryDict
from django.shortcuts import redirect
from django.urls import reverse
from django.utils import timezone
from django.utils.functional import cached_property
from django.utils.timesince import timesince
from django.utils.translation import gettext as _
from django.utils.translation import gettext_lazy
from wagtail.admin.views.generic.base import BaseListingView
from wagtail.admin.widgets import HeaderButton

from georiva.harvest.models import HarvestFeed
from georiva.ingestion.models import PushFeed
from georiva.ingestion.push_health import PushHealth, annotate_push_feeds, push_health
from georiva.organisations.ownership import scope_rows
from georiva.sources.health import Health
from georiva.sources.models import DataFeed
from georiva.sources.views import _humanize_minutes

from .catalog_tree import index_url
from .feed_history import attach_history
from .feed_settings import settings_url

PULL = "pull"
PUSH = "push"
HARVEST = "harvest"

#: The kinds, in the order their chips are shown and ties between them broken.
KINDS = {
    PULL: gettext_lazy("Pull"),
    PUSH: gettext_lazy("Push"),
    HARVEST: gettext_lazy("Harvest"),
}

#: Each kind's Wagtail icon, drawn in the kind's own colour (core/css/feed_rows.css).
KIND_ICONS = {PULL: "download", PUSH: "upload", HARVEST: "globe"}

#: Each health state's key in the ``?health=`` filter. States of the two kinds
#: that read the same share a key, so they are one chip: a pull feed's Overdue
#: (``Health.STALE``) and a push feed's, and both kinds' OK. The key is the
#: address, so it never changes with the language the labels are shown in.
HEALTH_KEYS = {
    Health.FAILED: "failed",
    Health.GAPS: "gaps",
    Health.PARTIAL: "partial",
    Health.STALE: "overdue",
    Health.RETRYING: "retrying",
    Health.RUNNING: "running",
    Health.OK: "ok",
    Health.NEW: "never-run",
    Health.INACTIVE: "inactive",
    PushHealth.REJECTIONS: "rejections",
    PushHealth.OVERDUE: "overdue",
    PushHealth.OK: "ok",
    PushHealth.NEW: "no-deliveries",
}


@dataclass
class FeedRow:
    """Everything one row of the listing renders, whatever the feed's kind."""

    kind: str
    feed: object
    health: object  # a Health or PushHealth state
    detail_url: str
    edit_url: str | None
    delete_url: str | None
    cadence_label: str
    last_activity_at: datetime | None
    extras: dict = field(default_factory=dict)
    #: The last runs or deliveries, oldest first, and when it next runs: set for a page by
    #: :func:`~georiva.core.views.feed_history.attach_history`.
    history: list = field(default_factory=list)
    next_label: str = ""
    #: When it next runs or is next expected, or None; and a Running feed's stage.
    next_at: datetime | None = None
    stage: dict | None = None
    #: Its Stuck model runs, a :class:`~georiva.core.views.feed_history.Stuck`, or None (ADR 0062).
    stuck: object = None

    @property
    def kind_label(self):
        return KINDS[self.kind]

    @property
    def kind_icon(self):
        return KIND_ICONS[self.kind]

    @property
    def is_inactive(self):
        """Switched off by its operator: read as set aside, not as a state of health."""
        return self.health is Health.INACTIVE

    @property
    def catalog_url(self):
        """The feed's catalog, opened at its row in the Catalogs tree."""
        return index_url(self.catalog) if self.catalog is not None else None

    @property
    def health_key(self):
        return HEALTH_KEYS[self.health]

    @property
    def last_activity_label(self):
        # timesince says "1 week, 5 days"; on a scan surface the leading unit is the signal.
        return timesince(self.last_activity_at).split(",")[0] if self.last_activity_at else ""

    @property
    def name(self):
        return self.feed.name

    @property
    def catalog(self):
        return self.feed.catalog

    def matches(self, query):
        """Whether the search box's text is in the feed's name or its catalog's."""
        query = query.casefold()
        haystack = [self.feed.name]
        if self.catalog is not None:
            haystack += [self.catalog.name, self.catalog.slug]
        return any(query in text.casefold() for text in haystack)


def _pull_rows(request, now, pk=None):
    """The organisation's pull and harvest feeds as rows; only the one with ``pk`` when it is given."""
    queryset = DataFeed.objects.with_health()
    if pk is not None:
        queryset = queryset.filter(pk=pk)
    feeds = (
        scope_rows(request, queryset)
        .select_related("catalog")
        .annotate(
            collection_count=Count("collection_links", distinct=True),
            product_count=Count("derived_products", distinct=True),
        )
    )
    rows = []
    for feed in feeds:
        health = Health.from_rank(feed.health_rank)
        feed_class = feed.get_real_instance_class() or DataFeed
        rows.append(
            FeedRow(
                kind=HARVEST if issubclass(feed_class, HarvestFeed) else PULL,
                feed=feed,
                health=health,
                detail_url=reverse("data_feed_detail", kwargs={"pk": feed.pk}),
                # Its Settings tab (ADR 0060).
                edit_url=settings_url(feed),
                delete_url=feed.delete_url,
                cadence_label=_("every %(interval)s") % {"interval": _humanize_minutes(feed.interval_minutes)},
                last_activity_at=feed.last_run_at,
                extras={
                    # A feed that fetches no files has none to ingest, and no page of them.
                    "ingestions_url": (
                        reverse("data_feed_ingestions", kwargs={"feed_pk": feed.pk})
                        if feed_class.fetches_files
                        else None
                    ),
                    "chain_url": reverse("derived_product_chain", kwargs={"feed_pk": feed.pk}),
                    "recheck_url": (
                        reverse("harvest_recheck_upstream", kwargs={"pk": feed.pk})
                        if issubclass(feed_class, HarvestFeed)
                        else None
                    ),
                    # last_run_message survives a later success: shown only while it is current.
                    "failure_reason": (
                        feed.last_run_message
                        if health in (Health.FAILED, Health.PARTIAL) and feed.last_run_message
                        else ""
                    ),
                },
            )
        )
    return rows


def _push_rows(request, now, pk=None):
    """The organisation's push feeds as rows; only the one with ``pk`` when it is given."""
    queryset = PushFeed.objects.select_related("catalog")
    if pk is not None:
        queryset = queryset.filter(pk=pk)
    feeds = scope_rows(request, annotate_push_feeds(queryset, now))
    rows = []
    for feed in feeds:
        interval = feed.expected_interval
        rows.append(
            FeedRow(
                kind=PUSH,
                feed=feed,
                health=push_health(feed, now),
                detail_url=reverse("push_feed_page", args=[feed.pk]),
                edit_url=settings_url(feed),
                delete_url=reverse("push_feed_delete", args=[feed.pk]),
                cadence_label=(
                    _("expected every %(interval)s")
                    % {"interval": _humanize_minutes(int(interval.total_seconds() // 60))}
                    if interval
                    # No schedule: nothing to say on the card.
                    else ""
                ),
                last_activity_at=feed.last_delivery_at(),
                extras={
                    "recent_rejections": feed.recent_rejections,
                    "accepted_files": feed.accepted_files,
                    "accepted_bytes": feed.accepted_bytes or 0,
                },
            )
        )
    return rows


def _kind_order(row):
    return list(KINDS).index(row.kind)


def _by_health(row):
    return (row.health.rank, row.name.casefold(), _kind_order(row), row.feed.pk)


def _by_name(row):
    return (row.name.casefold(), _kind_order(row), row.feed.pk)


def _by_last_activity(row):
    # Newest first, a feed that has done nothing yet last.
    never = row.last_activity_at is None
    stamp = 0 if never else -row.last_activity_at.timestamp()
    return (never, stamp, _kind_order(row), row.feed.pk)


class FeedIndexView(BaseListingView):
    """The Feeds listing. Wagtail's listing view, paging a list of :class:`FeedRow`
    rather than a queryset, so its header search, results swap and pagination
    are kept."""

    paginate_by = 20
    page_title = gettext_lazy("Feeds")
    header_icon = "file-import"
    is_searchable = True
    index_url_name = "feed_list"
    index_results_url_name = "feed_list_results"
    template_name = "core/feeds/feed_list.html"
    results_template_name = "core/feeds/feed_list_results.html"

    #: Sort options offered by the selector, keyed by the ?sort= value.
    SORT_OPTIONS = {
        "health": (gettext_lazy("Health"), _by_health),
        "name": (gettext_lazy("Name A–Z"), _by_name),
        "last_activity": (gettext_lazy("Last activity"), _by_last_activity),
    }
    DEFAULT_SORT = "health"

    @cached_property
    def all_rows(self):
        """Every feed of the organisation, unfiltered: what the chips count."""
        now = timezone.now()
        return _pull_rows(self.request, now) + _push_rows(self.request, now)

    @cached_property
    def active_kind(self):
        """The requested kind, or None. An unknown value shows every kind."""
        kind = self.request.GET.get("kind")
        return kind if kind in KINDS else None

    @cached_property
    def active_health(self):
        """The requested health key, or None. An unknown value is ignored: a stale
        bookmark shows the board, not an error."""
        key = self.request.GET.get("health")
        return key if key in HEALTH_KEYS.values() else None

    @cached_property
    def active_sort(self):
        requested = self.request.GET.get("sort")
        return requested if requested in self.SORT_OPTIONS else self.DEFAULT_SORT

    def _of_kind(self, rows):
        return [row for row in rows if self.active_kind is None or row.kind == self.active_kind]

    def get_queryset(self):
        rows = self._of_kind(self.all_rows)
        if self.active_health is not None:
            rows = [row for row in rows if row.health_key == self.active_health]
        if self.is_searching:
            rows = [row for row in rows if row.matches(self.search_query)]
        return sorted(rows, key=self.SORT_OPTIONS[self.active_sort][1])

    def _listing_url(self, **changes):
        """A listing URL keeping search, sort and the other filter, with pagination reset."""
        params = self.request.GET.copy()
        params.pop(self.page_kwarg, None)
        for key, value in changes.items():
            if value is None:
                params.pop(key, None)
            else:
                params[key] = value
        encoded = params.urlencode()
        return f"?{encoded}" if encoded else "?"

    def _kind_chips(self):
        """Per-kind counts over every feed, whatever its health or the search."""
        counts = Counter(row.kind for row in self.all_rows)
        return [
            {
                "key": kind,
                "label": label,
                "icon": KIND_ICONS[kind],
                "count": counts[kind],
                "url": self._listing_url(kind=kind),
            }
            for kind, label in KINDS.items()
            if counts[kind] or kind == self.active_kind
        ]

    def _health_chips(self):
        """Per-state counts within the selected kind, whatever the health filter or
        the search, so a clicked chip never hides the others. States sharing a key
        are one chip, shown in rank order."""
        rows = self._of_kind(self.all_rows)
        counts = Counter(row.health_key for row in rows)
        states = {}
        for state in HEALTH_KEYS:
            states.setdefault(HEALTH_KEYS[state], state)
        chips = [
            {"key": key, "state": state, "count": counts[key], "url": self._listing_url(health=key)}
            for key, state in states.items()
            if counts[key] or key == self.active_health
        ]
        return sorted(chips, key=lambda chip: (chip["state"].rank, chip["key"])), len(rows)

    def get_context_data(self, **kwargs):
        context = super().get_context_data(**kwargs)
        context["feed_rows"] = context["object_list"]
        # Only the page's cards read their history.
        attach_history(context["feed_rows"], timezone.now())
        context["kind_chips"] = self._kind_chips()
        context["all_kinds_url"] = self._listing_url(kind=None)
        context["all_kinds_count"] = len(self.all_rows)
        context["active_kind"] = self.active_kind
        health_chips, health_total = self._health_chips()
        context["health_chips"] = health_chips
        context["all_health_url"] = self._listing_url(health=None)
        context["all_health_count"] = health_total
        context["active_health"] = self.active_health
        context["active_sort"] = self.active_sort
        context["sort_options"] = [
            {"value": value, "label": label} for value, (label, _order) in self.SORT_OPTIONS.items()
        ]
        context["add_url"] = reverse("add_data")
        context["clear_filters_url"] = self._listing_url(kind=None, health=None, q=None)
        return context

    @cached_property
    def header_buttons(self):
        return [HeaderButton(label=_("Add feed"), url=reverse("add_data"), icon_name="plus")]

    def get_breadcrumbs_items(self):
        return [
            {"url": reverse("wagtailadmin_home"), "label": _("Home")},
            {"url": None, "label": _("Feeds")},
        ]


feed_list = FeedIndexView.as_view()
feed_list_results = FeedIndexView.as_view(results_only=True)


def _redirect_to_feeds(request, kind, health):
    """The Feeds listing, filtered to ``kind``, for an address of the listings it
    replaced: search, sort and a health filter carried over."""
    params = QueryDict(mutable=True)
    params["kind"] = kind
    if query := request.GET.get("q"):
        params["q"] = query
    sort = request.GET.get("sort")
    if sort == "last_run":
        params["sort"] = "last_activity"
    elif sort in FeedIndexView.SORT_OPTIONS:
        params["sort"] = sort
    if health is not None:
        params["health"] = HEALTH_KEYS[health]
    return redirect(f"{reverse('feed_list')}?{params.urlencode()}")


def _health_from_rank(enum, raw):
    try:
        return enum.from_rank(int(raw))
    except (TypeError, ValueError, KeyError):
        return None


def pull_feeds_redirect(request):
    """``data-feeds/``, once the Pull feeds listing."""
    return _redirect_to_feeds(request, PULL, _health_from_rank(Health, request.GET.get("health")))


def push_feeds_redirect(request):
    """``push-feeds/``, once the Push feeds listing."""
    return _redirect_to_feeds(request, PUSH, _health_from_rank(PushHealth, request.GET.get("health")))
