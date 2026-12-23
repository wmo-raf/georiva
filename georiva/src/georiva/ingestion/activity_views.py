from django.http import JsonResponse
from django.shortcuts import render
from django.urls import reverse
from django.utils.translation import gettext as _
from task_ferry.exceptions import JobNotCancellable
from task_ferry.handler import JobHandler

from georiva.core import feed_permissions
from georiva.core.models import Catalog
from georiva.core.storage.path_resolution import catalog_slug_from_key
from georiva.ingestion.models import FileIngestionJob
from georiva.ingestion.run_views import may_run_feed_of
from georiva.organisations.access import get_via_scoped_parent_or_404, require_active_org, scoped_queryset


def ingestion_activity_feed(request):
    catalogs = scoped_queryset(request, Catalog.objects.all())
    return render(
        request,
        "georivaingestion/activity_feed.html",
        {
            # A card arrives on a stream every member hears, so what this person may cancel is said here.
            "cancellable_catalogs": sorted(c.slug for c in catalogs if may_run_feed_of(request.user, c.pk)),
            # Rendered by the slim header via wagtailadmin/generic/base.html.
            "breadcrumbs_items": [
                {"url": reverse("wagtailadmin_home"), "label": "Home"},
                {"url": None, "label": "Ingestion Activity"},
            ],
            "header_title": "Ingestion Activity",
            "header_icon": "history",
        },
    )


def ingestion_job_cancel(request, job_id):
    """Ask a file's ingestion to stop, for whoever may run the feed the file came through.

    task_ferry's own cancel address finds only the jobs a person started, and these are started
    by nobody. A running file stops before its next timestep; the page is told when it has.
    """
    organisation = require_active_org(request)
    # Like the file it tracks, a job is owned through the first segment of its key.
    job = get_via_scoped_parent_or_404(
        FileIngestionJob.objects.filter(file_path__startswith=f"{organisation.slug}/"), pk=job_id
    )
    catalog = scoped_queryset(request, Catalog.objects.filter(slug=catalog_slug_from_key(job.file_path))).first()
    feed_permissions.require(may_run_feed_of(request.user, catalog.pk if catalog else None))
    if request.method != "POST":
        return JsonResponse({"error": "Method not allowed"}, status=405)

    try:
        job = JobHandler.cancel(None, job.pk)
    except JobNotCancellable:
        return JsonResponse({"error": _("This file's ingestion has already ended.")}, status=409)
    return JsonResponse({"id": job.pk, "state": job.state})
