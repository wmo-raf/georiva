"""Deliveries still waiting long after they were recorded (ADR 0034).

A presigned upload is recorded before the browser sends a byte, so a closed tab leaves a
delivery that no file will ever answer. The consumer stops treating it as waiting once
``WAITING_WINDOW`` has passed; this rejects it, so the feed's record says what happened
and the upload session is not left active for good. One whose file did come, with nobody
saying so, is accepted instead: its data is being served.
"""

from django.utils import timezone

ABANDONED_REASON = "Upload never arrived"


def reject_abandoned(now=None) -> int:
    """Settle each delivery that has waited too long, and with it its session; return how many were rejected.

    A Retry never waits on a browser, so it is accepted when its file was ingested and
    otherwise left: its file is in ``incoming``, for the Sweep to find.
    """
    from georiva.ingestion.consumer import WAITING_WINDOW
    from georiva.ingestion.models import Delivery
    from georiva.ingestion.quarantine import reject_unarrived

    now = now or timezone.now()
    stale = Delivery.objects.filter(
        status=Delivery.Status.RECEIVED,
        received_at__lt=now - WAITING_WINDOW,
    ).select_related("push_feed__catalog", "session")

    rejected = 0
    for delivery in stale:
        arrived_at = delivery.file_arrived_at()
        if arrived_at is not None:
            delivery.accept_unannounced(at=arrived_at)
        elif delivery.awaits_completion:
            reject_unarrived(delivery, ABANDONED_REASON)
            rejected += 1
    return rejected
