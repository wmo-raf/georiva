"""A feed's page: one shell whatever its kind (ADR 0060).

The shell is a header and a strip of tabs, each tab its own address. The header
says what the feed's card on the Feeds listing says, from the same
:class:`~georiva.core.views.feeds.FeedRow`, and why its health is what it is.
Each kind declares its own tabs here; a pull feed's species customises its page
through ``setup_panel_template`` and :meth:`header_facts`, never with a tab.

A view drawing a tab, or a page under one, passes :func:`shell_context` into
its template, which extends ``core/feeds/page/base.html``.
"""

from dataclasses import dataclass, field

from django.http import Http404
from django.urls import reverse
from django.utils import timezone
from django.utils.translation import gettext as _
from django.utils.translation import gettext_lazy

from georiva.harvest.models import HarvestFeed
from georiva.ingestion.models import PushFeed
from georiva.sources.health import Health

from .feed_health import attach_reasons
from .feed_history import _about, _ago, _stage_label, attach_history
from .feed_settings import settings_url
from .feeds import ATTENTION_RANK, HARVEST, KIND_ICONS, PULL, PUSH, _pull_rows, _push_rows

#: The tab every page opens on: its Activity.
RUNS, DELIVERIES = "runs", "deliveries"
INGESTIONS, PRODUCTS, UPLOAD, SENDERS = "ingestions", "products", "upload", "senders"
SETTINGS = "settings"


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


@dataclass
class FeedPage:
    """What the shell draws for one feed: its listing row, its tabs and what only its kind says."""

    row: object
    tabs: list
    url: str
    facts: list = field(default_factory=list)
    #: Why the health is what it is: one line, or "".
    reason: str = ""
    #: "critical" for a failure, "note" for something to look at.
    reason_tone: str = "critical"
    #: The one primary button: a label and the address its POST goes to, or None.
    run_now: dict | None = None
    rhythm: Rhythm | None = None

    @property
    def kind(self):
        return self.row.kind

    @property
    def feed(self):
        return self.row.feed

    @property
    def active_tab(self):
        return next((tab for tab in self.tabs if tab.active), None)


@dataclass
class ActivityRow:
    """One run or delivery on an Activity tab."""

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


def _pull_tabs(feed, real_feed):
    tabs = [Tab(RUNS, _("Runs"), reverse("data_feed_detail", kwargs={"pk": feed.pk}))]
    if real_feed.fetches_files:
        tabs.append(Tab(INGESTIONS, _("Ingestions"), reverse("data_feed_ingestions", kwargs={"feed_pk": feed.pk})))
    tabs += [
        Tab(PRODUCTS, _("Products"), reverse("derived_product_chain", kwargs={"feed_pk": feed.pk})),
        # Its Collections are a step of its Settings (ADR 0061 §2).
        Tab(SETTINGS, _("Settings"), settings_url(feed)),
    ]
    return tabs


def _push_tabs(feed):
    return [
        Tab(DELIVERIES, _("Deliveries"), reverse("push_feed_page", args=[feed.pk])),
        Tab(UPLOAD, _("Upload"), reverse("push_feed_upload", args=[feed.pk])),
        Tab(SENDERS, _("Senders"), reverse("push_feed_senders", args=[feed.pk])),
        Tab(SETTINGS, _("Settings"), settings_url(feed)),
    ]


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

    if row.kind == PUSH:
        tabs = _push_tabs(feed)
        reason, tone = _push_reason(row, now)
        page = FeedPage(
            row=row,
            tabs=tabs,
            url=tabs[0].url,
            facts=_push_facts(feed),
            reason=reason,
            reason_tone=tone,
            rhythm=_rhythm(row, _last_delivery(feed), now),
        )
    else:
        real_feed = feed.get_real_instance()
        tabs = _pull_tabs(feed, real_feed)
        reason, tone = _pull_reason(row, real_feed, now)
        page = FeedPage(
            row=row,
            tabs=tabs,
            url=tabs[0].url,
            facts=_pull_facts(real_feed),
            reason=reason,
            reason_tone=tone,
            run_now={"label": _("Run now"), "url": tabs[0].url},
            rhythm=_rhythm(row, _last_run(feed, real_feed), now),
        )

    for tab in page.tabs:
        tab.active = tab.slug == active
    return page


#: The header's icon: the kind's own, as on the listing.
_KIND_LABELS = {PULL: gettext_lazy("Pull feed"), PUSH: gettext_lazy("Push feed"), HARVEST: gettext_lazy("Harvest feed")}


def shell_context(request, feed, active, *, trail=(), title=None):
    """What a template extending ``core/feeds/page/base.html`` needs: the page, its
    breadcrumbs and its title. ``trail`` is the breadcrumbs past the feed, for a page
    under a tab: ``({"url": …, "label": …}, …)``, the last with ``url`` None. ``title`` names
    such a page in the browser's tab; a tab is named by its label."""
    page = feed_page(request, feed, active)
    tab = page.active_tab
    crumbs = [
        {"url": reverse("wagtailadmin_home"), "label": _("Home")},
        {"url": reverse("feed_list"), "label": _("Feeds")},
    ]
    if trail:
        crumbs.append({"url": tab.url if tab else page.url, "label": page.row.name})
        crumbs += list(trail)
    else:
        crumbs.append({"url": None, "label": page.row.name})
    return {
        "feed_page": page,
        "feed_kind_label": _KIND_LABELS[page.kind],
        "breadcrumbs_items": crumbs,
        "header_title": f"{title or (tab.label if tab else '')} — {page.row.name}".lstrip(" —"),
        "header_icon": KIND_ICONS[page.kind],
    }
