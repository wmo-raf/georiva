"""A model run's page: its current state, and its history (ADR 0026, ADR 0030)."""

from django.contrib import messages
from django.shortcuts import redirect, render
from django.urls import reverse
from django.utils.translation import gettext as _
from wagtail.permission_policies import ModelPermissionPolicy

from georiva.core import feed_permissions
from georiva.core.models import ProductPublished
from georiva.events.history import build_history, history_page
from georiva.events.models import SweepIntervened
from georiva.ingestion.models import (
    FileIngestion,
    FileIngestionFinished,
    RunIngestion,
    RunIngestionClosed,
    RunIngestionReopened,
)
from georiva.organisations.access import get_org_object_or_404, get_via_scoped_parent_or_404, require_active_org


def _run(request, run_ingestion_id):
    return get_org_object_or_404(
        request,
        RunIngestion.objects.select_related("collection__catalog"),
        pk=run_ingestion_id,
    )


def _may_run(user, run) -> bool:
    """Whether ``user`` may run the feed the model run came through; with no feed left, change runs."""
    return may_run_feed_of(user, run.collection.catalog_id)


def may_run_feed_of(user, catalog_id) -> bool:
    """Whether ``user`` may run the feed that fills a catalog; with no feed, change model runs."""
    from georiva.core.views.feed_settings import feed_of_catalog

    feed = feed_of_catalog(catalog_id)
    if feed is None:
        return ModelPermissionPolicy(RunIngestion).user_has_permission(user, "change")
    return feed_permissions.may_change(user, feed)


def _run_history_sources(run):
    return [
        (RunIngestionClosed, {"run": run}),
        (RunIngestionReopened, {"run": run}),
    ]


def _run_breadcrumbs(run, *, leaf_url=None):
    return [
        {"url": reverse("wagtailadmin_home"), "label": _("Home")},
        {"url": leaf_url, "label": _("Run — %s") % run},
    ]


def run_ingestion_detail(request, run_ingestion_id):
    run = _run(request, run_ingestion_id)
    may_run = _may_run(request.user, run)
    if request.method == "POST":
        feed_permissions.require(may_run)
    if request.method == "POST" and request.POST.get("action") == "close":
        # An operator's call: the closer is recorded as manual, and the event names the
        # user, because the request's middleware context carries them.
        if run.close(RunIngestion.Closer.MANUAL):
            messages.success(request, _("Run closed."))
        else:
            messages.info(request, _("That run was already closed."))
        return redirect("run_ingestion_detail", run_ingestion_id=run.pk)
    history = build_history(
        request,
        _run_history_sources(run),
        all_url=reverse("run_ingestion_history", args=[run.pk]),
    )
    from georiva.harvest.drops import over_runs

    from .run_shortfall import explain

    return render(
        request,
        "georivaingestion/run_ingestion_detail.html",
        {
            "run": run,
            "may_run": may_run,
            "shortfall": explain(run),
            "is_over": run.is_open and bool(over_runs(run.collection, [run.reference_time])),
            "history": history,
            "breadcrumbs_items": _run_breadcrumbs(run),
            "header_title": _("Run — %s") % run,
            "header_icon": "history",
        },
    )


def run_ingestion_history(request, run_ingestion_id):
    run = _run(request, run_ingestion_id)
    return history_page(
        request,
        _run_history_sources(run),
        breadcrumbs=_run_breadcrumbs(run, leaf_url=reverse("run_ingestion_detail", args=[run.pk])),
        title=str(run),
    )


def _file_ingestion(request, file_ingestion_id):
    """``FileIngestion`` is written before anything has decided which collection —
    and so which organisation — it belongs to, so it has no ORM path to one. Its
    owner is the leading segment of its key, which is what scopes this lookup.
    """
    organisation = require_active_org(request)
    return get_via_scoped_parent_or_404(
        FileIngestion.objects.filter(file_path__startswith=f"{organisation.slug}/"),
        pk=file_ingestion_id,
    )


def _file_history_sources(log):
    return [
        (FileIngestionFinished, {"file_ingestion": log}),
        (ProductPublished, {"source_file": f"{log.bucket}:{log.file_path}"}),
        (SweepIntervened, {"target_kind": "file_ingestion", "target_id": log.pk}),
    ]


def _file_breadcrumbs(log, *, leaf_url=None):
    return [
        {"url": reverse("wagtailadmin_home"), "label": _("Home")},
        {"url": leaf_url, "label": _("File — %s") % log.file_path},
    ]


def file_ingestion_detail(request, file_ingestion_id):
    """A file's current state and every ending it has had (ADR 0030)."""
    log = _file_ingestion(request, file_ingestion_id)
    history = build_history(
        request,
        _file_history_sources(log),
        all_url=reverse("file_ingestion_history", args=[log.pk]),
    )
    return render(
        request,
        "georivaingestion/file_ingestion_detail.html",
        {
            "log": log,
            "history": history,
            "breadcrumbs_items": _file_breadcrumbs(log),
            "header_title": _("File — %s") % log.file_path,
            "header_icon": "doc-empty",
        },
    )


def file_ingestion_history(request, file_ingestion_id):
    log = _file_ingestion(request, file_ingestion_id)
    return history_page(
        request,
        _file_history_sources(log),
        breadcrumbs=_file_breadcrumbs(log, leaf_url=reverse("file_ingestion_detail", args=[log.pk])),
        title=log.file_path,
        icon="doc-empty",
    )
