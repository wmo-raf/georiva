"""The push feed's page, in the shell every feed's page shares (ADR 0060): Deliveries
(what arrived), Upload, Senders, Collections and Settings. Each tab is its own URL.
"""

from django.shortcuts import render
from django.urls import reverse
from django.utils.translation import gettext as _

from georiva.core import feed_permissions
from georiva.ingestion import sender_version
from georiva.organisations.access import get_org_object_or_404


def get_feed(request, pk):
    """The organisation's push feed, with what the header needs to say it is overdue."""
    from georiva.ingestion.models import PushFeed

    return get_org_object_or_404(
        request, PushFeed.with_last_delivery(PushFeed.objects.select_related("catalog__organisation")), pk=pk
    )


def tab_context(request, feed, tab, **kwargs):
    """What every tab renders above its own body: the feed's page shell, and the feed.

    ``tab`` is one of core.views.feed_page's tab slugs; ``kwargs`` go to its shell_context."""
    from georiva.core.views.feed_page import shell_context

    # 'feed', not 'config': wagtailadmin/admin_base.html assigns
    # {% wagtail_config as config %}, which shadows a 'config' context var.
    return {**shell_context(request, feed, tab, **kwargs), "feed": feed}


#: Each outcome's colour on the Deliveries tab, the health chips' own.
_OUTCOME_COLOURS = {
    "rejected": "critical",
    "ingestion_failed": "critical",
    "ingested": "positive",
    "pending": "info",
}


def _delivery_row(feed, retry_next, *, may_retry=False):
    """Turns one delivery into a row of the Deliveries tab (ADR 0060 §3), a rejected one with
    its Retry when ``may_retry``."""
    from django.template.defaultfilters import filesizeformat

    from georiva.core.views.object_page import ActivityRow
    from georiva.ingestion.models import Delivery, FileIngestion

    def row(delivery):
        sender = _("found by sweep") if delivery.found_by_sweep else delivery.sender_name
        details = [_("from %s") % sender] if sender else []
        if delivery.reason:
            details.append(delivery.reason)
        links = []
        # Only an accepted delivery handed its key to ingestion; one that never got that far
        # would show the ingestion of a later write of the same key.
        if delivery.ingestion_pk and delivery.status == Delivery.Status.ACCEPTED and delivery.file_path:
            label = _("Ingestion: %s") % FileIngestion.Status(delivery.ingestion_status).label
            links.append((label, reverse("file_ingestion_detail", args=[delivery.ingestion_pk])))
        action = None
        if may_retry and delivery.status == Delivery.Status.REJECTED:
            action = {
                "url": reverse("delivery_retry", args=[feed.pk, delivery.pk]),
                "label": _("Retry"),
                "fields": [("next", retry_next)],
            }
        return ActivityRow(
            when=delivery.received_at,
            url=delivery.timeline_url(),
            outcome=delivery.outcome,
            outcome_label=Delivery.Outcome(delivery.outcome).label,
            colour=_OUTCOME_COLOURS.get(delivery.outcome, "grey"),
            summary=delivery.original_filename,
            details=details,
            links=links,
            number=filesizeformat(delivery.bytes) if delivery.bytes else "",
            action=action,
        )

    return row


def push_feed_page(request, pk):
    """The Deliveries tab: every delivery to the feed, newest first, filtered by outcome.
    It is the feed's page's own address."""
    from django.db.models import OuterRef, Subquery

    from georiva.core.storage import BucketType
    from georiva.core.views.feed_calendar import push_month
    from georiva.core.views.feed_page import DELIVERIES
    from georiva.core.views.object_page import activity, activity_views
    from georiva.ingestion.models import Delivery, FileIngestion

    feed = get_feed(request, pk)
    views = activity_views(request, reverse("push_feed_page", args=[feed.pk]))
    context = {**tab_context(request, feed, DELIVERIES), "views": views}
    if views.calendar:
        context["month"] = push_month(request, feed, views.list_url)
        return render(request, "georivaingestion/push_feed_deliveries.html", context)
    ingestion = FileIngestion.objects.filter(bucket=BucketType.INCOMING, file_path=OuterRef("file_path"))
    deliveries = (
        Delivery.objects.filter(push_feed=feed)
        .with_outcome()
        .annotate(ingestion_pk=Subquery(ingestion.values("pk")[:1]))
        .select_related("sent_by", "push_sender")
        .order_by("-received_at", "-id")
    )
    query = request.GET.urlencode()
    context["activity"] = activity(
        request,
        deliveries,
        outcome_field="outcome",
        outcomes=Delivery.Outcome.choices,
        # The query the Retry buttons send back, so the redirect lands on the same chip and page.
        row=_delivery_row(
            feed, f"?{query}" if query else "", may_retry=feed_permissions.may_change(request.user, feed)
        ),
        number_heading=_("Size"),
        date_field="received_at",
    )
    return render(request, "georivaingestion/push_feed_deliveries.html", context)


def push_feed_settings_collections(request, pk):
    """A push feed's Collections step (ADR 0061 §2): the card every feed's collections share,
    each with the variables a file is read for and opening its own settings under the feed;
    and the variables it adds, worked out from two others."""
    from georiva.core.models import Unit
    from georiva.core.views.feed_settings import COLLECTIONS, collection_url, settings_context
    from georiva.ingestion.derived_variables import degree_unit, primary_source_name, read_derived
    from georiva.ingestion.push_feed_views import _source_options

    feed = get_feed(request, pk)
    cards = []
    for collection in feed.filled_collections().order_by("name"):
        variables = list(collection.variables.order_by("name"))
        meta = [collection.get_time_resolution_display()] if collection.time_resolution else []
        if not variables:
            # Otherwise the Variables list's own summary says how many.
            meta.append(_("No variables"))
        actions = [
            {"label": _("Items"), "url": reverse("collection_items_list", args=[collection.pk]), "go": True},
            {"label": _("Settings"), "url": collection_url(feed, collection)},
        ]

        def sources(variable):
            derived = read_derived(variable)
            if derived:
                return [name for name in (derived.get("u_source"), derived.get("v_source")) if name]
            return [name for name in [primary_source_name(variable)] if name]

        cards.append(
            {
                "name": collection.name,
                "meta": meta,
                "actions": actions,
                "variables": [{"name": v.name, "sources": sources(v)} for v in variables],
            }
        )
    return render(
        request,
        "georivaingestion/push_feed_collections.html",
        {
            **settings_context(request, feed, COLLECTIONS),
            "collection_cards": cards,
            "may_change": feed_permissions.may_change(request.user, feed),
            "add_sample_url": reverse("push_feed_add_sample", args=[feed.pk]),
            "source_options": _source_options(feed),
            "collection_options": [{"id": c.pk, "name": c.name} for c in feed.filled_collections().order_by("name")],
            "degree_unit_id": degree_unit().pk,
            "units": list(Unit.objects.order_by("name").values("id", "name", "symbol")),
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
            **tab_context(request, feed, "senders"),
            "senders": _senders_with_versions(feed),
            "served_version": sender_version.served(),
            "can_manage_senders": can_manage_senders(request.user),
            "plain_http": endpoint_is_plain_http(),
            "issued": issued,
        },
    )
