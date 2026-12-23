"""A feed's page: one shell whatever its kind (ADR 0060).

The shell is a header and a strip of tabs, each tab its own address. The header
says what the feed's card on the Feeds listing says, from the same
:class:`~georiva.core.views.feeds.FeedRow`, and why its health is what it is.
Each kind declares its own tabs here; a pull feed's species customises its page
through ``setup_panel_template`` and :meth:`header_facts`, never with a tab.

A feed's page is an Object page (``object_page.py``): what every kind of
object shares — the header, tabs, activity lists — is there; the rhythm is a
feed's own. A view drawing a tab, or a page under one, passes
:func:`shell_context` into its template, which extends ``core/feeds/page/base.html``.
"""

from dataclasses import dataclass

from django.http import Http404
from django.urls import reverse
from django.utils import timezone
from django.utils.translation import gettext as _
from django.utils.translation import gettext_lazy

from georiva.core import feed_permissions
from georiva.harvest.models import HarvestFeed
from georiva.ingestion.models import PushFeed
from georiva.sources.health import Health

from .feed_health import attach_reasons
from .feed_history import _about, _ago, _stage_label, attach_history
from .feed_settings import settings_url
from .feeds import ATTENTION_RANK, HARVEST, PULL, PUSH, _pull_rows, _push_rows
from .object_page import (  # noqa: F401 — a species' header_facts builds Facts
    Fact,
    ObjectPage,
    Tab,
)
from .object_page import shell_context as object_shell_context

#: The tab every page opens on: its Activity.
RUNS, DELIVERIES = "runs", "deliveries"
INGESTIONS, PRODUCTS, UPLOAD, SENDERS = "ingestions", "products", "upload", "senders"
COLLECTIONS = "collections"
SETTINGS = "settings"


@dataclass
class Next:
    """The rhythm's Next block: what happens next, always said (ADR 0060 §2)."""

    headline: str
    detail: str = ""
    #: "" as is; "critical" for overdue; "quiet" for nothing scheduled.
    tone: str = ""
    running: bool = False


@dataclass
class Rhythm:
    """The panel under the header's facts: its last runs or deliveries, the last one in
    words, and what happens next."""

    marks: list
    #: The newest run or delivery as an :class:`ActivityRow`, or None.
    last: object
    last_ago: str
    #: The one line under it: why a run stopped, or what it did; a delivery's file.
    last_detail: str
    next: Next
    #: "runs" or "deliveries", for the panel's words.
    unit: str


@dataclass(kw_only=True)
class FeedPage(ObjectPage):
    """What the shell draws for one feed: an Object page's header from its listing row,
    its tabs, and what only its kind says — its rhythm."""

    row: object
    rhythm: Rhythm | None = None

    @property
    def kind(self):
        return self.row.kind

    @property
    def feed(self):
        return self.row.feed


def _pull_tabs(feed, real_feed):
    tabs = [Tab(RUNS, _("Runs"), reverse("data_feed_detail", kwargs={"pk": feed.pk}))]
    if real_feed.fetches_files:
        tabs.append(Tab(INGESTIONS, _("Ingestions"), reverse("data_feed_ingestions", kwargs={"feed_pk": feed.pk})))
    tabs += [
        # What it fills, to look at; they are changed in its Settings (ADR 0061 §2, amended).
        Tab(COLLECTIONS, _("Collections"), reverse("data_feed_collections", kwargs={"pk": feed.pk})),
        # The products reading its collections, and those suggested for them (ADR 0066 §22).
        Tab(PRODUCTS, _("Derived products"), reverse("feed_derived_products", args=[feed.pk])),
        Tab(SETTINGS, _("Settings"), settings_url(feed)),
    ]
    return tabs


def _push_tabs(feed, may_change):
    tabs = [
        Tab(DELIVERIES, _("Deliveries"), reverse("push_feed_page", args=[feed.pk])),
        Tab(SENDERS, _("Senders"), reverse("push_feed_senders", args=[feed.pk])),
        Tab(COLLECTIONS, _("Collections"), reverse("push_feed_collections", args=[feed.pk])),
        Tab(PRODUCTS, _("Derived products"), reverse("push_feed_derived_products", args=[feed.pk])),
        Tab(SETTINGS, _("Settings"), settings_url(feed)),
    ]
    if may_change:
        tabs.insert(1, Tab(UPLOAD, _("Upload"), reverse("push_feed_upload", args=[feed.pk])))
    return tabs


def _pull_reason(row, real_feed, now):
    """A stopped harvest first: nothing else will change until it is re-checked."""
    refusal = getattr(real_feed, "upstream_refusal", "")
    if refusal:
        return _("Harvests stopped: %(reason)s Re-check the upstream once that is resolved.") % {"reason": refusal}, (
            "critical"
        )
    return _health_reason(row, now)


def _push_reason(row, now):
    return _health_reason(row, now)


def _health_reason(row, now):
    """Why its health is what it is, as the home page's Feed health panel says it (ADR 0064)."""
    if row.health.rank >= ATTENTION_RANK:
        return "", "critical"
    attach_reasons([row], now)
    return row.reason, "critical" if row.health.color == "critical" else "note"


def _pull_facts(real_feed):
    facts = []
    if isinstance(real_feed, HarvestFeed):
        from urllib.parse import urlsplit

        facts.append(Fact(_("Upstream"), urlsplit(real_feed.upstream_url).netloc or real_feed.upstream_url))
        facts.append(Fact(_("Published as"), real_feed.get_upstream_shape_display()))
    else:
        facts.append(Fact(_("Source"), str(type(real_feed)._meta.verbose_name)))
    facts += list(getattr(real_feed, "header_facts", lambda: [])())
    return facts


def _push_facts(feed):
    from georiva.ingestion.upload_wizard_views import _CATALOG_FORMAT_LABEL

    file_format = feed.catalog.file_format
    facts = [
        Fact(_("Format"), str(_CATALOG_FORMAT_LABEL.get(file_format, file_format))),
        Fact(_("Type"), _("Forecast") if feed.is_forecast else _("Observation")),
    ]
    if feed.valid_time_format != "CONTENT":
        facts.append(Fact(_("Filename format"), feed.valid_time_format, code=True))
    return facts


def _next(row, now):
    """What the Next block says, whatever the feed's state."""
    push = row.kind == PUSH
    cadence = row.cadence_label
    if row.is_inactive:
        return Next(_("Not scheduled"), _("the feed is inactive"), tone="quiet")
    if row.health is Health.RUNNING:
        detail = _stage_label(row.stage) if row.stage else ""
        return Next(_("Running now"), detail, running=True)
    if row.next_at is None:
        if push:
            return Next(_("No cadence set"), _("deliveries are not expected on a schedule"), tone="quiet")
        return Next(_("Runs only when started"), "", tone="quiet")
    if row.next_at <= now:
        if push:
            late = _about((now - row.next_at).total_seconds())
            return Next(_("Overdue by %(late)s") % {"late": late}, cadence, tone="critical")
        return Next(_("Due now"), cadence)
    wait = _about((row.next_at - now).total_seconds())
    if push:
        return Next(_("Expected in ~%(wait)s") % {"wait": wait}, cadence)
    return Next(_("in ~%(wait)s") % {"wait": wait}, cadence)


def _last_run(feed, real_feed):
    from georiva.sources.models import FetchRun
    from georiva.sources.views import _run_row

    run = FetchRun.objects.filter(data_feed=feed).order_by("-started_at", "-pk").first()
    return _run_row(feed, real_feed)(run) if run is not None else None


def _last_delivery(feed):
    from django.db.models import OuterRef, Subquery

    from georiva.core.storage import BucketType
    from georiva.ingestion.models import Delivery, FileIngestion
    from georiva.ingestion.push_feed_tabs import _delivery_row

    ingestion = FileIngestion.objects.filter(bucket=BucketType.INCOMING, file_path=OuterRef("file_path"))
    delivery = (
        Delivery.objects.filter(push_feed=feed)
        .with_outcome()
        .annotate(ingestion_pk=Subquery(ingestion.values("pk")[:1]))
        .select_related("sent_by", "push_sender")
        .order_by("-received_at", "-id")
        .first()
    )
    return _delivery_row(feed, "")(delivery) if delivery is not None else None


def _rhythm(row, last, now):
    return Rhythm(
        marks=row.history,
        last=last,
        last_ago=_ago(last.when) if last is not None and last.when else "",
        last_detail=(
            "" if last is None else last.summary if row.kind == PUSH else next(iter(last.details), last.summary)
        ),
        next=_next(row, now),
        unit="deliveries" if row.kind == PUSH else "runs",
    )


def feed_page(request, feed, active):
    """The shell of ``feed``'s page with ``active`` the tab being shown. ``feed`` is a
    ``DataFeed`` of any species, or a ``PushFeed``, already scoped to the organisation."""
    now = timezone.now()
    if isinstance(feed, PushFeed):
        rows = _push_rows(request, now, pk=feed.pk)
    else:
        rows = _pull_rows(request, now, pk=feed.pk)
    if not rows:
        raise Http404
    row = rows[0]
    attach_history([row], now)

    may_change = feed_permissions.may_change(request.user, feed)
    if row.kind == PUSH:
        tabs = _push_tabs(feed, may_change)
        reason, tone = _push_reason(row, now)
        facts = _push_facts(feed)
        primary = None
        rhythm = _rhythm(row, _last_delivery(feed), now)
    else:
        real_feed = feed.get_real_instance()
        tabs = _pull_tabs(feed, real_feed)
        reason, tone = _pull_reason(row, real_feed, now)
        facts = _pull_facts(real_feed)
        primary = None
        if may_change:
            primary = {
                "label": _("Run now"),
                "url": tabs[0].url,
                "icon": "resubmit",
                "post": True,
                "fields": [("action", "fetch_now")],
            }
        rhythm = _rhythm(row, _last_run(feed, real_feed), now)
    if row.catalog is not None:
        facts.insert(0, Fact(_("Catalog"), row.catalog.name, url=row.catalog_url or ""))
    page = FeedPage(
        row=row,
        name=row.name,
        icon=row.kind_icon,
        kind_label=str(_KIND_LABELS[row.kind]),
        status=row.status,
        inactive=row.is_inactive,
        tabs=tabs,
        url=tabs[0].url,
        facts=facts,
        reason=reason,
        reason_tone=tone,
        primary=primary,
        menu_template="core/feeds/_feed_row_menu.html",
        band_template="core/feeds/page/_rhythm.html",
        classname=f"gfeed-page--{row.kind}",
        rhythm=rhythm,
    )
    return page.activate(active)


#: The header's icon: the kind's own, as on the listing.
_KIND_LABELS = {PULL: gettext_lazy("Pull feed"), PUSH: gettext_lazy("Push feed"), HARVEST: gettext_lazy("Harvest feed")}


def shell_context(request, feed, active, *, trail=(), title=None):
    """What a template extending ``core/feeds/page/base.html`` needs: the page, its
    breadcrumbs and its title (``object_page.shell_context``)."""
    page = feed_page(request, feed, active)
    parents = [
        {"url": reverse("wagtailadmin_home"), "label": _("Home")},
        {"url": reverse("feed_list"), "label": _("Feeds")},
    ]
    context = object_shell_context(page, parents=parents, trail=trail, title=title)
    context["feed_page"] = page
    return context
