"""An upload session's status, which the push-feed upload page polls while its files are ingested."""

from django.http import JsonResponse

from georiva.core import feed_permissions
from georiva.organisations.access import get_org_object_or_404


def upload_session_status_api(request, session_id):
    """Returns {id, status, files} for a single UploadSession. Why a file failed is told only to
    those who may upload to the feed."""
    from georiva.ingestion.models import UploadSession

    session = get_org_object_or_404(request, UploadSession.objects.select_related("push_feed"), pk=session_id)
    may_see_why = feed_permissions.may_change(request.user, session.push_feed)

    files = []
    for delivery in session.deliveries.with_outcome():
        outcome, error = delivery.ending()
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
