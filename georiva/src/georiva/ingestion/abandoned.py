"""Deliveries still waiting long after they were recorded (ADR 0034).

A presigned upload is recorded before the browser sends a byte, so a closed tab leaves a
delivery that no file will ever answer. The consumer stops treating it as waiting once
``WAITING_WINDOW`` has passed; this rejects it, so the feed's record says what happened
and the upload session is not left active for good. One whose file did come, with nobody
saying so, is accepted instead: its data is being served, or its file is in ``incoming``
where the Sweep does not look at it, and is ingested from here. So is one that was accepted
but whose page never reported it complete (``ingest_unreported``).
"""

import logging

from django.utils import timezone

logger = logging.getLogger(__name__)

ABANDONED_REASON = "Upload never arrived"
SWEEP_NAME = "abandoned_deliveries"


def reject_abandoned(now=None) -> int:
    """Settle each delivery that has waited too long, and with it its session; return how many were rejected.

    A Retry never waits on a browser, so it is accepted when its file came and otherwise
    left. A delivery storage cannot be asked about is left for the next pass.
    """
    from georiva.ingestion.consumer import WAITING_WINDOW
    from georiva.ingestion.models import Delivery
    from georiva.ingestion.quarantine import reject_unarrived

    now = now or timezone.now()
    # The latest delivery of a key first: a file there is the last one's sent, not an earlier one's.
    stale = (
        Delivery.objects.filter(status=Delivery.Status.RECEIVED, received_at__lt=now - WAITING_WINDOW)
        .select_related("push_feed__catalog", "session")
        .order_by("-id")
    )

    rejected = 0
    for delivery in stale:
        arrived_at = delivery.file_arrived_at()
        if arrived_at is not None:
            delivery.accept_unannounced(at=arrived_at)
            continue
        try:
            in_storage = _its_file_is_in_storage(delivery)
            if in_storage and not delivery.later_for_its_key().filter(status=Delivery.Status.RECEIVED).exists():
                if not _ingest_from_storage(delivery):
                    rejected += 1  # quarantined, which rejects it
        except Exception:
            logger.exception("Could not settle delivery %s of %s", delivery.pk, delivery.file_path)
            continue
        if not in_storage and delivery.awaits_completion:
            reject_unarrived(delivery, ABANDONED_REASON)
            rejected += 1
    return rejected


def ingest_unreported(now=None) -> int:
    """Stop waiting for the browser on each upload accepted long ago, and return how many were queued for ingestion.

    The notification accepted the file and left starting its ingestion to the page, which
    never reported back. The Sweep starts it for a key it finds pending, but passes over one
    whose earlier file failed with its retries used up: that one is ingested from here.
    """
    from georiva.ingestion.consumer import WAITING_WINDOW
    from georiva.ingestion.models import Delivery

    now = now or timezone.now()
    unreported = (
        Delivery.objects.filter(
            status=Delivery.Status.ACCEPTED, awaits_completion=True, accepted_at__lt=now - WAITING_WINDOW
        )
        .select_related("push_feed__catalog")
        .order_by("-id")
    )

    queued = 0
    for delivery in unreported:
        if delivery.later_for_its_key().filter(status=Delivery.Status.RECEIVED).exists():
            continue  # its file may be replaced yet
        try:
            if _was_passed_over(delivery) and _its_file_is_in_storage(delivery) and _ingest_from_storage(delivery):
                queued += 1
        except Exception:
            logger.exception("Could not settle delivery %s of %s", delivery.pk, delivery.file_path)
            continue
        delivery.awaits_completion = False
        delivery.save(update_fields=["awaits_completion"])
    return queued


def _was_passed_over(delivery) -> bool:
    """Whether the key failed for good before the delivery's file came, and nothing has read it since."""
    from georiva.core.storage import BucketType
    from georiva.ingestion.models import FileIngestion

    log = (
        FileIngestion.get_permanently_failed().filter(bucket=BucketType.INCOMING, file_path=delivery.file_path).first()
    )
    if log is None:
        return False
    ended_at = log.last_ended_at()
    return ended_at is None or ended_at < delivery.accepted_at


def _its_file_is_in_storage(delivery) -> bool:
    """Whether ``incoming`` holds a write of the delivery's key made since it began waiting.

    An older one is an earlier file under the same key: one whose ingestion failed stays there.
    """
    from georiva.core.storage import storage
    from georiva.ingestion.models import Delivery

    if delivery.later_for_its_key().filter(status=Delivery.Status.ACCEPTED).exists():
        return False
    written_at = storage.incoming.written_at(delivery.file_path)
    # Storage tells the time to the second, rounded down.
    return written_at is not None and written_at >= delivery.received_at.replace(microsecond=0)


def _ingest_from_storage(delivery) -> bool:
    """Admit the delivery's file as one the Sweep found, and queue its ingestion; False when it is refused.

    The Sweep passes over a key whose last ingestion failed with its retries used up, and
    nothing else says that a new file came.
    """
    from georiva.core.storage import BucketType
    from georiva.core.storage.filename import validate_path
    from georiva.events.context import caused_by, use_context
    from georiva.ingestion import tasks
    from georiva.ingestion.chains import context_for_arrival
    from georiva.ingestion.consumer import admit_found_in_incoming
    from georiva.ingestion.models import FileIngestion, write_sweep_intervention

    key = delivery.file_path
    context = context_for_arrival(key, actor="system:sweep").with_actor(f"sweep:{SWEEP_NAME}")
    with use_context(context):
        if not admit_found_in_incoming(key):
            return False
        reference_time = validate_path(key).get("reference_time")
        log, created = FileIngestion.register(BucketType.INCOMING, key, reference_time=reference_time)
        if not created:
            FileIngestion.reset_for_reingest(BucketType.INCOMING, key)
        intervention = write_sweep_intervention(SWEEP_NAME, "unprocessed_file_found", log.pk, BucketType.INCOMING, key)
        with caused_by(intervention):
            tasks.process_incoming_file.delay(
                file_path=key,
                origin_bucket=BucketType.INCOMING,
                reference_time=reference_time.isoformat() if reference_time else None,
            )
    return True
