"""An upload session's status, which the push-feed upload page polls while its files are ingested."""

from django.http import JsonResponse
from django.utils.translation import gettext as _

from georiva.core import feed_permissions
from georiva.organisations.access import get_org_object_or_404


def _ending(delivery) -> tuple[str, str]:
    """How ``delivery``'s file ended, and why when it failed: ``pending`` until it has.

    Expects the ``with_outcome`` annotations. The page decides that a file is done from this
    alone, so an event it was not listening for costs it nothing.
    """
    from task_ferry.models import JOB_CANCELLED

    from georiva.core.storage import BucketType
    from georiva.ingestion.models import Delivery, FileIngestion, FileIngestionJob

    Outcome = Delivery.Outcome
    if delivery.outcome == Outcome.REJECTED:
        return Outcome.REJECTED, delivery.reason
    if delivery.awaits_completion:
        # Its ingestion is not started yet: whatever the key's record says is an earlier file's.
        return Outcome.PENDING, ""
    if delivery.outcome == Outcome.INGESTION_FAILED:
        log = FileIngestion.objects.filter(bucket=BucketType.INCOMING, file_path=delivery.file_path).first()
        return Outcome.INGESTION_FAILED, log.error if log else ""
    if delivery.outcome == Outcome.PENDING and delivery.ingestion_status == FileIngestion.Status.PENDING:
        # Cancelled while queued: the file's own record says so only once a worker reaches the job.
        # One cancelled while it runs may still complete, so its record is waited for.
        job = (
            FileIngestionJob.objects.filter(
                bucket=BucketType.INCOMING, file_path=delivery.file_path, created_at__gte=delivery.received_at
            )
            .order_by("-pk")
            .first()
        )
        if job is not None and job.state == JOB_CANCELLED:
            return Outcome.INGESTION_FAILED, _("Its ingestion was cancelled.")
    return delivery.outcome, ""


def upload_session_status_api(request, session_id):
    """Returns {id, status, files} for a single UploadSession. Why a file failed is told only to
    those who may upload to the feed."""
    from georiva.ingestion.models import UploadSession

    session = get_org_object_or_404(request, UploadSession.objects.select_related("push_feed"), pk=session_id)
    may_see_why = feed_permissions.may_change(request.user, session.push_feed)

    files = []
    for delivery in session.deliveries.with_outcome():
        outcome, error = _ending(delivery)
        files.append(
            {
                "id": delivery.pk,
                "status": delivery.status,
                "file_path": delivery.file_path,
                "outcome": outcome,
                "error": error if may_see_why else "",
            }
        )
    return JsonResponse({"id": session.pk, "status": session.status, "files": files})
