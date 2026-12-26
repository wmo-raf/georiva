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

from dataclasses import dataclass, field
from datetime import datetime

from django.db.models import Count, IntegerField, OuterRef, Subquery
from django.db.models.functions import Coalesce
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

from georiva.core import feed_permissions
from georiva.core.models import Collection
from georiva.harvest.models import HarvestFeed
from georiva.ingestion.models import PushFeed
from georiva.ingestion.push_health import PushHealth, annotate_push_feeds, push_health
from georiva.organisations.ownership import scope_rows
from georiva.sources.health import Health
from georiva.sources.models import DataFeed
from georiva.sources.views import _humanize_minutes

from .cards import CardListingMixin, CardRow, ChipGroup, ChipOption, SortOption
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
    Health.INGESTION_FAILING: "ingestion-failing",
    PushHealth.INGESTION_FAILING: "ingestion-failing",
    Health.STUCK: "stuck",
    Health.GAPS: "gaps",
    Health.PARTIAL: "partial",
    Health.STALE: "overdue",
    Health.RETRYING: "retrying",
    Health.RUNNING: "running",
    Health.OK: "ok",
    Health.NEW: "new",
    Health.NO_RESULT: "no-result",
    Health.INACTIVE: "inactive",
    PushHealth.REJECTIONS: "rejections",
    PushHealth.OVERDUE: "overdue",
    PushHealth.OK: "ok",
    PushHealth.NEW: "new",
}

#: A chip's label where the states sharing its key read differently on their cards: a pull
#: feed that has never run and a push feed with no deliveries yet are both New.
CHIP_LABELS = {"new": gettext_lazy("New")}


@dataclass(kw_only=True)
class FeedRow(CardRow):
    """Everything one feed's card renders, whatever its kind; its page's header reads it too.

    Its status is its health, a :class:`~georiva.sources.health.Health` or
    :class:`~georiva.ingestion.push_health.PushHealth` state.
    """

    kind: str
    feed: object
    edit_url: str | None
    delete_url: str | None
    cadence_label: str
    last_activity_at: datetime | None
    #: How many collections the feed fills, and its tab listing them (ADR 0061 §2, amended).
    collection_count: int
    collections_url: str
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

    def __post_init__(self):
        # Switched off by its operator: read as set aside, not as a state of health.
        self.is_inactive = self.status is Health.INACTIVE
        self.classname = f"gfeed-row--{self.kind}"
        self.label = KINDS[self.kind]
        if self.catalog is not None:
            self.search_texts = [self.catalog.name, self.catalog.slug]

    @property
    def health(self):
        return self.status

    @property
    def kind_label(self):
        return KINDS[self.kind]

    @property
    def kind_icon(self):
        return KIND_ICONS[self.kind]

    @property
    def catalog_url(self):
        """The feed's catalog, opened at its row in the Catalogs tree."""
        return index_url(self.catalog) if self.catalog is not None else None

    @property
    def stuck_chip(self):
        """Its Stuck runs, for the card's own chip: None when its health already says Stuck."""
        return None if self.health is Health.STUCK else self.stuck

    @property
    def health_key(self):
        return HEALTH_KEYS[self.health]

    @property
    def last_activity_label(self):
        # timesince says "1 week, 5 days"; on a scan surface the leading unit is the signal.
        return timesince(self.last_activity_at).split(",")[0] if self.last_activity_at else ""

    @property
    def catalog(self):
        return self.feed.catalog


def _pull_rows(request, now, pk=None):
    """The organisation's pull and harvest feeds as rows; only the one with ``pk`` when it is given."""
    queryset = DataFeed.objects.with_health().with_cadence()
    if pk is not None:
        queryset = queryset.filter(pk=pk)
    feeds = (
        scope_rows(request, queryset)
        .select_related("catalog")
        .annotate(
            collection_count=Count("collection_links", distinct=True),
        )
    )
    rows = []
    for feed in feeds:
        health = Health.from_rank(feed.health_rank)
        feed_class = feed.get_real_instance_class() or DataFeed
        kind = HARVEST if issubclass(feed_class, HarvestFeed) else PULL
        rows.append(
            FeedRow(
                name=feed.name,
                icon=KIND_ICONS[kind],
                kind=kind,
                feed=feed,
                status=health,
                detail_url=reverse("data_feed_detail", kwargs={"pk": feed.pk}),
                # Its Settings tab (ADR 0060).
                edit_url=settings_url(feed),
                delete_url=feed.delete_url if feed_permissions.may_delete(request.user, feed) else None,
                cadence_label=_("every %(interval)s") % {"interval": _humanize_minutes(feed.cadence_minutes)},
                last_activity_at=feed.last_run_at,
                collection_count=feed.collection_count,
                collections_url=reverse("data_feed_collections", kwargs={"pk": feed.pk}),
                extras={
                    # A feed that fetches no files has none to ingest, and no page of them.
                    "ingestions_url": (
                        reverse("data_feed_ingestions", kwargs={"feed_pk": feed.pk})
                        if feed_class.fetches_files
                        else None
                    ),
                    # Its Derived products tab: the products reading its data, and those suggested.
                    "products_url": reverse("feed_derived_products", args=[feed.pk]),
                    "recheck_url": (
                        reverse("harvest_recheck_upstream", kwargs={"pk": feed.pk})
                        if issubclass(feed_class, HarvestFeed) and feed_permissions.may_change(request.user, feed)
                        else None
                    ),
                    # last_run_message survives a later success: shown only while it is current.
                    "failure_reason": (
                        feed.last_run_message
                        if health in (Health.FAILED, Health.PARTIAL) and feed.last_run_message
                        else ""
                    ),
                    # A last run that failed nothing but found files not published yet
                    # says what it waits on (ADR 0070); a later run that brings them clears it.
                    "waiting_on": (
                        feed.last_run_message if feed.last_run_status == "empty" and feed.last_run_message else ""
                    ),
                },
            )
        )
    return rows


def _push_rows(request, now, pk=None):
    """The organisation's push feeds as rows; only the one with ``pk`` when it is given."""
    # Counted apart from the deliveries, whose joins would multiply it: ``PushFeed.filled_collections``.
    filled = (
        Collection.objects.filter(catalog_id=OuterRef("catalog_id"), derived_by="")
        .order_by()
        .values("catalog_id")
        .annotate(n=Count("pk"))
        .values("n")
    )
    queryset = PushFeed.objects.select_related("catalog").annotate(
        collection_count=Coalesce(Subquery(filled, output_field=IntegerField()), 0)
    )
    if pk is not None:
        queryset = queryset.filter(pk=pk)
    feeds = scope_rows(request, annotate_push_feeds(queryset, now))
    rows = []
    for feed in feeds:
        interval = feed.expected_interval
        rows.append(
            FeedRow(
                name=feed.name,
                icon=KIND_ICONS[PUSH],
                kind=PUSH,
                feed=feed,
                status=push_health(feed, now),
                detail_url=reverse("push_feed_page", args=[feed.pk]),
                edit_url=settings_url(feed),
                delete_url=(
                    reverse("push_feed_delete", args=[feed.pk])
                    if feed_permissions.may_delete(request.user, feed)
                    else None
                ),
                cadence_label=(
                    _("expected every %(interval)s")
                    % {"interval": _humanize_minutes(int(interval.total_seconds() // 60))}
                    if interval
                    # No schedule: nothing to say on the card.
                    else ""
                ),
                last_activity_at=feed.last_delivery_at(),
                collection_count=feed.collection_count,
                collections_url=reverse("push_feed_collections", args=[feed.pk]),
                extras={
                    "upload_url": (
                        reverse("push_feed_upload", args=[feed.pk])
                        if feed_permissions.may_change(request.user, feed)
                        else None
                    ),
                    "recent_rejections": feed.recent_rejections,
                    "accepted_files": feed.accepted_files,
                    "accepted_bytes": feed.accepted_bytes or 0,
                },
            )
        )
    return rows


#: Below Running on the shared scale, a state needs attention: Failed, Ingestion failing,
#: Gaps, Stuck, Partial, Overdue, Retrying, Rejections.
ATTENTION_RANK = Health.RUNNING.rank

#: The five groups the home page's Feed health panel counts, each a ``?health=`` value on
#: the listing. Needs attention is several states, so it is a key of its own, matching them all;
#: New also matches a pull feed that ran and never to an end, which has a chip of its own too.
ATTENTION, HEALTHY, RUNNING, NEW, INACTIVE = "attention", "ok", "running", "new", "inactive"
HEALTH_GROUPS = {
    ATTENTION: {key for state, key in HEALTH_KEYS.items() if state.rank < ATTENTION_RANK},
    NEW: {HEALTH_KEYS[Health.NEW], HEALTH_KEYS[Health.NO_RESULT]},
}


def health_group(state):
    """Which of the panel's five groups ``state`` is in."""
    if state.rank < ATTENTION_RANK:
        return ATTENTION
    key = HEALTH_KEYS[state]
    return NEW if key in HEALTH_GROUPS[NEW] else key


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


def _health_options():
    """One chip per health key, in rank order: states of the two kinds that mean the same
    share a key, so they are one chip, labelled by the first unless it has its own label."""
    states = {}
    for state in sorted(HEALTH_KEYS, key=lambda state: state.rank):
        states.setdefault(HEALTH_KEYS[state], state)
    # First, the home page's Needs attention group (ADR 0064): a chip of its own, so a
    # listing opened from it says what it is filtered to.
    attention = ChipOption(ATTENTION, gettext_lazy("Needs attention"))
    return [attention] + [ChipOption(key, CHIP_LABELS.get(key, state.label)) for key, state in states.items()]


class FeedIndexView(CardListingMixin, BaseListingView):
    """The Feeds listing: a card listing (``core/views/cards.py``) over every kind of feed."""

    paginate_by = 20
    page_title = gettext_lazy("Feeds")
    header_icon = "file-import"
    index_url_name = "feed_list"
    index_results_url_name = "feed_list_results"
    template_name = "core/feeds/feed_list.html"
    results_template_name = "core/feeds/feed_list_results.html"
    noun_plural = gettext_lazy("feeds")
    add_label = gettext_lazy("Add your first feed")

    # Health counts within the selected kind, so it comes second.
    chip_groups = [
        ChipGroup(
            param="kind",
            label=gettext_lazy("Kind"),
            all_label=gettext_lazy("All kinds"),
            options=[
                ChipOption(kind, label, icon=KIND_ICONS[kind], classname=f"gfeed-filter--{kind}")
                for kind, label in KINDS.items()
            ],
            key_of=lambda row: row.kind,
        ),
        ChipGroup(
            param="health",
            label=gettext_lazy("Health"),
            all_label=gettext_lazy("Any health"),
            options=_health_options(),
            key_of=lambda row: row.health_key,
            aliases=HEALTH_GROUPS,
        ),
    ]
    sort_options = [
        SortOption("health", gettext_lazy("Health"), _by_health),
        SortOption("name", gettext_lazy("Name A–Z"), _by_name),
        SortOption("last_activity", gettext_lazy("Last activity"), _by_last_activity),
    ]

    def get_rows(self):
        now = timezone.now()
        return _pull_rows(self.request, now) + _push_rows(self.request, now)

    def decorate_page(self, rows):
        # Only the page's cards read their history.
        attach_history(rows, timezone.now())

    def get_add_url(self):
        return reverse("add_data") if feed_permissions.may_add_any(self.request.user) else None

    @cached_property
    def header_buttons(self):
        add = [HeaderButton(label=_("Add feed"), url=reverse("add_data"), icon_name="plus")]
        return [
            *(add if feed_permissions.may_add_any(self.request.user) else []),
            # Its only way in: the page has no menu item.
            HeaderButton(
                label=_("Ingestion activity"),
                url=reverse("ingestion_activity_feed"),
                icon_name="history",
                classname="button-secondary",
            ),
        ]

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
    elif sort in {option.value for option in FeedIndexView.sort_options}:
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
