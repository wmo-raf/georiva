"""The push feed's page, in tabs: Deliveries (what arrived), and three settings tabs:
Upload, Senders and Configuration. Each tab is its own URL; they share the header and the strip.
"""

from django.db.models import Count
from django.shortcuts import render
from django.urls import reverse, reverse_lazy
from django.utils.translation import gettext as _
from django.utils.translation import gettext_lazy
from wagtail.admin.paginator import WagtailPaginator

from georiva.ingestion import sender_version
from georiva.organisations.access import get_org_object_or_404

DELIVERIES_PER_PAGE = 25

TABS = {
    "deliveries": ("push_feed_page", gettext_lazy("Deliveries")),
    "upload": ("push_feed_upload", gettext_lazy("Upload")),
    "senders": ("push_feed_senders", gettext_lazy("Senders")),
    "configuration": ("push_feed_edit", gettext_lazy("Configuration")),
}


def get_feed(request, pk):
    """The organisation's push feed, with what the header needs to say it is overdue."""
    from georiva.ingestion.models import PushFeed

    return get_org_object_or_404(
        request, PushFeed.with_last_delivery(PushFeed.objects.select_related("catalog__organisation")), pk=pk
    )


def tab_context(feed, tab):
    """What every tab renders above its own body: breadcrumbs, the feed header, the strip."""
    from georiva.ingestion.upload_wizard_views import _CATALOG_FORMAT_LABEL

    file_format = feed.catalog.file_format
    return {
        "breadcrumbs_items": [
            {"url": reverse_lazy("wagtailadmin_home"), "label": _("Home")},
            {"url": reverse("push_feed_list"), "label": _("Push feeds")},
            {"url": None, "label": feed.name},
        ],
        "header_title": f"{feed.name} — {TABS[tab][1]}",
        "header_icon": "upload",
        # 'feed', not 'config': wagtailadmin/admin_base.html assigns
        # {% wagtail_config as config %}, which shadows a 'config' context var.
        "feed": feed,
        "overdue": feed.overdue_text(),
        "format_label": _CATALOG_FORMAT_LABEL.get(file_format, file_format),
        "push_feed_tabs": [
            {"label": label, "url": reverse(url_name, args=[feed.pk]), "active": key == tab}
            for key, (url_name, label) in TABS.items()
        ],
    }


def _outcome_chips(feed, active, query):
    """Per-outcome counts over all of the feed's deliveries, so a clicked chip never hides the others."""
    from georiva.ingestion.models import Delivery

    counts = dict(
        Delivery.objects.filter(push_feed=feed)
        .with_outcome()
        .order_by()
        .values_list("outcome")
        .annotate(n=Count("id"))
        .values_list("outcome", "n")
    )

    def url(outcome):
        params = query.copy()
        params.pop("p", None)
        if outcome is None:
            params.pop("outcome", None)
        else:
            params["outcome"] = outcome
        encoded = params.urlencode()
        return f"?{encoded}" if encoded else "?"

    chips = [
        {"value": value, "label": label, "count": counts.get(value, 0), "url": url(value)}
        for value, label in Delivery.Outcome.choices
        if counts.get(value) or value == active
    ]
    return chips, sum(counts.values()), url(None)


def push_feed_page(request, pk):
    """The Deliveries tab: every delivery to the feed, newest first, filtered by outcome."""
    from georiva.core.storage import BucketType
    from georiva.ingestion.models import Delivery, FileIngestion

    feed = get_feed(request, pk)
    active = request.GET.get("outcome")
    if active not in Delivery.Outcome.values:
        active = None

    deliveries = Delivery.objects.filter(push_feed=feed).with_outcome().select_related("sent_by", "push_sender")
    if active:
        deliveries = deliveries.filter(outcome=active)
    paginator = WagtailPaginator(deliveries.order_by("-received_at", "-id"), DELIVERIES_PER_PAGE)
    page = paginator.get_page(request.GET.get("p"))

    # Only an accepted delivery handed its key to ingestion; one that never got that far
    # would show the ingestion of a later write of the same key.
    accepted = [d for d in page if d.status == Delivery.Status.ACCEPTED and d.file_path]
    ingestions = {
        fi.file_path: fi
        for fi in FileIngestion.objects.filter(
            bucket=BucketType.INCOMING, file_path__in=[d.file_path for d in accepted]
        )
    }
    for delivery in page:
        delivery.file_ingestion = ingestions.get(delivery.file_path) if delivery in accepted else None
        delivery.outcome_label = Delivery.Outcome(delivery.outcome).label

    chips, total, all_url = _outcome_chips(feed, active, request.GET)
    query = request.GET.urlencode()
    return render(
        request,
        "georivaingestion/push_feed_deliveries.html",
        {
            **tab_context(feed, "deliveries"),
            "page_obj": page,
            "elided_page_range": paginator.get_elided_page_range(page.number),
            "deliveries": page.object_list,
            "outcome_chips": chips,
            "active_outcome": active,
            "total_count": total,
            "all_chip_url": all_url,
            # The query the Retry buttons send back, so the redirect lands on the same chip and page.
            "retry_next": f"?{query}" if query else "",
        },
    )


def _senders_with_versions(feed):
    """The feed's machine senders, each with the georiva-push version it last wrote with.

    The version is its latest own write's, so a sender that moved to another client shows
    none; a person's Retry of its delivery is not its write and is passed over.
    """
    from django.db.models import OuterRef, Subquery

    from georiva.ingestion.models import Delivery

    latest = Delivery.objects.filter(push_sender=OuterRef("pk"), sent_by__isnull=True).order_by("-received_at", "-id")
    senders = list(feed.senders.annotate(last_version=Subquery(latest.values("sender_version")[:1])))
    for sender in senders:
        sender.last_version = sender.last_version or ""
        sender.version_outdated = sender_version.is_outdated(sender.last_version)
    return senders


def push_feed_senders(request, pk, issued=None):
    """The Senders tab. ``issued`` carries a secret just made; this response is the only place it appears."""
    from georiva.ingestion.machine_senders import endpoint_is_plain_http
    from georiva.ingestion.push_feed_views import can_manage_senders

    feed = get_feed(request, pk)
    return render(
        request,
        "georivaingestion/push_feed_senders.html",
        {
            **tab_context(feed, "senders"),
            "senders": _senders_with_versions(feed),
            "served_version": sender_version.served(),
            "can_manage_senders": can_manage_senders(request.user),
            "plain_http": endpoint_is_plain_http(),
            "issued": issued,
        },
    )
