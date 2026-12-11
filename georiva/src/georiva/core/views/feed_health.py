"""The admin home page's Feed health panel (ADR 0064): how the organisation's feeds are
doing now, at a glance, and which need attention and why.

It reads the health the Feeds listing shows, from the listing's own rows, so the two
never disagree: five groups, each a count and a square per feed, then the feeds
needing attention, worst first, each with its reason. A state clears with the next
success: the panel says what is wrong now, and the Failures page what went wrong.

Read in a fixed number of queries, whatever the number of feeds: the listing's two
reads of rows, then one per kind of reason the feeds needing attention have, and
one for the collections no feed fills.
"""

from dataclasses import dataclass, field

from django.db.models import OuterRef, Subquery
from django.urls import reverse
from django.utils import timezone
from django.utils.translation import gettext as _
from django.utils.translation import gettext_lazy
from wagtail.admin.ui.components import Component

from georiva.events.failures import failures_url
from georiva.events.registry import type_key
from georiva.ingestion.models import Delivery, FileIngestion, FileIngestionFinished
from georiva.ingestion.push_health import PushHealth
from georiva.organisations.ownership import scope_rows
from georiva.sources.health import Health, latest_attempt_of, latest_ingestion_of

from .feed_history import _ago as _ago_of
from .feed_history import _stuck
from .feeds import (
    ATTENTION,
    HEALTHY,
    INACTIVE,
    NEW,
    RUNNING,
    _pull_rows,
    _push_rows,
    health_group,
)

#: How many squares a group shows before "+N".
SQUARE_LIMIT = 40
#: How many feeds needing attention are listed before "and N more".
ATTENTION_LIMIT = 10

#: Each group's label, in the order the panel shows them.
GROUPS = {
    ATTENTION: gettext_lazy("Needs attention"),
    HEALTHY: gettext_lazy("Healthy"),
    RUNNING: gettext_lazy("Running"),
    NEW: gettext_lazy("New"),
    INACTIVE: gettext_lazy("Inactive"),
}

#: Each group's colour, a status colour (core/css/status.css); Needs attention is grey at 0.
_GROUP_COLOURS = {ATTENTION: "critical", HEALTHY: "positive", RUNNING: "info", NEW: "grey", INACTIVE: "grey"}


@dataclass
class Group:
    key: str
    label: str
    url: str
    rows: list
    colour: str
    #: The feeds past :data:`SQUARE_LIMIT`, counted on its "+N".
    more: int = 0

    @property
    def count(self):
        return len(self.rows) + self.more


@dataclass
class OrphanCollection:
    """A collection no feed fills whose latest ingestion failed: the footnote names it."""

    name: str
    url: str


@dataclass
class FeedHealth:
    total: int
    groups: list
    #: The feeds needing attention, worst first, each with ``reason`` set.
    attention: list
    more_attention: int
    attention_url: str
    orphans: list = field(default_factory=list)


def feed_health(request, now=None) -> FeedHealth:
    now = now or timezone.now()
    rows = _pull_rows(request, now) + _push_rows(request, now)
    listing = reverse("feed_list")

    grouped = {key: [] for key in GROUPS}
    for row in rows:
        grouped[health_group(row.health)].append(row)
    grouped[ATTENTION].sort(key=lambda row: (row.health.rank, row.name.casefold()))
    for key in (HEALTHY, RUNNING, NEW, INACTIVE):
        grouped[key].sort(key=lambda row: row.name.casefold())

    groups = []
    for key, label in GROUPS.items():
        members = grouped[key]
        colour = _GROUP_COLOURS[key] if members or key != ATTENTION else "grey"
        groups.append(
            Group(
                key=key,
                label=label,
                url=f"{listing}?health={key}",
                rows=members[:SQUARE_LIMIT],
                colour=colour,
                more=max(0, len(members) - SQUARE_LIMIT),
            )
        )

    attention = grouped[ATTENTION]
    shown = attention[:ATTENTION_LIMIT]
    attach_reasons(shown, now)
    return FeedHealth(
        total=len(rows),
        groups=groups,
        attention=shown,
        more_attention=len(attention) - len(shown),
        attention_url=f"{listing}?health={ATTENTION}",
        orphans=_orphan_collections(request),
    )


# -- why each feed needs attention ---------------------------------------------


def _ago(moment):
    return _ago_of(moment) if moment else _("a while")


def attach_reasons(rows, now):
    """Give each row a ``reason``: one line saying why its health is what it is."""
    by_state = {}
    for row in rows:
        by_state.setdefault(row.health, []).append(row)

    failing_collections = _failing_collections(by_state.get(Health.INGESTION_FAILING, []))
    failing_deliveries = _failing_deliveries(by_state.get(PushHealth.INGESTION_FAILING, []))
    failing_products = _failing_products(by_state.get(Health.DERIVATION_FAILING, []))
    stuck = _stuck(by_state.get(Health.STUCK, []))

    for row in rows:
        row.reason = _reason(row, now, failing_collections, failing_deliveries, failing_products, stuck)


def _reason(row, now, failing_collections, failing_deliveries, failing_products, stuck):
    health = row.health
    feed = row.feed
    if health in (Health.FAILED, Health.PARTIAL):
        # The run's own message says most; without one, when it happened.
        if message := row.extras.get("failure_reason"):
            return message
        when = _("Last run failed %(ago)s ago") if health is Health.FAILED else _("Last run partial %(ago)s ago")
        return when % {"ago": _ago(feed.last_run_at)} if feed.last_run_at else ""
    if health is Health.INGESTION_FAILING:
        found = failing_collections.get(feed.pk)
        if found:
            return _("Latest file into %(collection)s failed to ingest %(ago)s ago") % {
                "collection": found[0],
                "ago": _ago(found[1]),
            }
    if health is PushHealth.INGESTION_FAILING:
        found = failing_deliveries.get(feed.pk)
        if found:
            return _("Latest delivery failed to ingest %(ago)s ago: %(file)s") % {
                "ago": _ago(found[1]),
                "file": found[0],
            }
    if health is Health.DERIVATION_FAILING:
        found = failing_products.get(feed.pk)
        if found:
            return _("%(product)s: latest attempt failed %(ago)s ago") % {"product": found[0], "ago": _ago(found[1])}
    if health is Health.STUCK and stuck.get(feed.pk):
        return stuck[feed.pk].label
    if health is Health.GAPS:
        return _("A run in the last 48 hours gave up on some of its files")
    if health is Health.RETRYING:
        return _("Its last run failed and will be retried")
    if health is Health.STALE:
        return _("No run for %(ago)s, expected %(cadence)s") % {
            "ago": _ago(feed.last_run_at),
            "cadence": row.cadence_label,
        }
    if health is PushHealth.OVERDUE:
        return feed.overdue_text(now) or ""
    if health is PushHealth.REJECTIONS:
        return _("%(n)d rejected in the last 7 days") % {"n": row.extras.get("recent_rejections") or 0}
    return ""


def _failing_collections(rows):
    """Each feed's first collection whose latest file failed, and when: ``{feed pk: (name, at)}``."""
    from georiva.sources.models import DataFeedCollectionLink

    if not rows:
        return {}
    latest = latest_ingestion_of("collection_id")
    links = (
        DataFeedCollectionLink.objects.filter(data_feed_id__in=[row.feed.pk for row in rows])
        .annotate(
            latest_status=Subquery(latest.values("status")[:1]),
            latest_at=Subquery(latest.values("created_at")[:1]),
        )
        .filter(latest_status=FileIngestion.Status.FAILED)
        .order_by("collection__name")
        .values_list("data_feed_id", "collection__name", "latest_at")
    )
    found = {}
    for feed_id, name, at in links:
        found.setdefault(feed_id, (name, at))
    return found


def _failing_deliveries(rows):
    """Each push feed's latest accepted delivery, which failed to ingest: ``{feed pk: (file, at)}``."""
    if not rows:
        return {}
    latest = (
        Delivery.objects.filter(push_feed=OuterRef("push_feed"), status=Delivery.Status.ACCEPTED)
        .order_by("-accepted_at")
        .values("pk")[:1]
    )
    deliveries = Delivery.objects.filter(
        push_feed_id__in=[row.feed.pk for row in rows], pk=Subquery(latest)
    ).values_list("push_feed_id", "original_filename", "accepted_at")
    return {feed_id: (name, at) for feed_id, name, at in deliveries}


def _failing_products(rows):
    """Each feed's first derived product whose latest attempt failed: ``{feed pk: (label, at)}``."""
    from georiva.processing.models import DerivationRun
    from georiva.sources.models import DerivedProduct

    if not rows:
        return {}
    latest = latest_attempt_of("pk")
    products = (
        DerivedProduct.objects.filter(data_feed_id__in=[row.feed.pk for row in rows])
        .annotate(
            latest_status=Subquery(latest.values("status")[:1]),
            latest_at=Subquery(latest.values("completed_at")[:1]),
        )
        .filter(latest_status=DerivationRun.Status.FAILED)
        .order_by("pk")
    )
    found = {}
    for product in products:
        found.setdefault(product.data_feed_id, (product.display_label, product.latest_at))
    return found


def _orphan_collections(request):
    """The collections no feed fills whose latest ingestion failed, each linked to its failures."""
    from georiva.core.models import Collection

    latest = latest_ingestion_of("pk")
    collections = (
        # A pull or harvest feed fills a collection through a link; a push feed, every collection of its catalog.
        scope_rows(request, Collection.objects.filter(feed_links__isnull=True, catalog__push_feed__isnull=True))
        .annotate(latest_status=Subquery(latest.values("status")[:1]))
        .filter(latest_status=FileIngestion.Status.FAILED)
        .select_related("catalog")
        .order_by("name")
    )
    event_type = type_key(FileIngestionFinished)
    return [
        OrphanCollection(
            name=collection.name,
            url=failures_url(event_type, f"collection:{collection.catalog.slug}/{collection.slug}"),
        )
        for collection in collections
    ]


class FeedHealthPanel(Component):
    """The home page's Feed health panel (ADR 0064)."""

    name = "feed_health"
    template_name = "core/feeds/_health_panel.html"
    order = 150

    class Media:
        css = {"all": ["core/css/panel.css", "core/css/status.css", "core/css/feed_health.css"]}

    def get_context_data(self, parent_context):
        context = super().get_context_data(parent_context)
        context["health"] = feed_health(parent_context["request"])
        context["listing_url"] = reverse("feed_list")
        context["failures_url"] = failures_url()
        return context
