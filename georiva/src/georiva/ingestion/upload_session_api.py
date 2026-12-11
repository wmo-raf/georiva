"""An upload session's status, which the push-feed upload page polls while its files are ingested."""

from django.http import JsonResponse

from georiva.organisations.access import get_org_object_or_404


def upload_session_status_api(request, session_id):
    """Returns {id, status, files} for a single UploadSession."""
    from georiva.ingestion.models import UploadSession

    session = get_org_object_or_404(request, UploadSession.objects.prefetch_related("deliveries"), pk=session_id)

    return JsonResponse(
        {
            "id": session.pk,
            "status": session.status,
            "files": [
                {
                    "id": d.pk,
                    "status": d.status,
                    "file_path": d.file_path,
                }
                for d in session.deliveries.all()
            ],
        }
    )
