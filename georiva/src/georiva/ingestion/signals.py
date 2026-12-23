"""Live ingestion events, each stamped with the organisation it belongs to.

Every event published here is fanned out on one Redis channel and read by SSE
listeners on every organisation's admin. The ``org`` field is what keeps those
listeners apart: without it the stream is a single instance-wide feed carrying
one institution's file paths onto another's screen.

The org is read from the record's storage key: ``FileIngestion`` and its jobs
exist before their collections are known, so no FK chain is available, but the
leading segment of the key is the organisation slug by the storage grammar.

An event whose organisation cannot be determined is published with ``org: None``
and reaches nobody's stream. That is deliberate: an unattributable event is not
one to broadcast to everybody.
"""

from django.db.models.signals import post_save, pre_delete
from django.dispatch import receiver


@receiver(post_save, sender="georivaingestion.FileIngestion")
def _file_ingestion_post_save(sender, instance, created, update_fields, **kwargs):
    """A file's creation, and a status saved on the instance. Its transitions are bulk
    ``update()``s, which send no ``post_save``: each publishes for itself (``publish_file_status``)."""
    from georiva.ingestion.live_updates import file_ingestion_event, publish_update

    if created:
        publish_update(file_ingestion_event("file_ingestion.created", instance))
    elif update_fields is not None and "status" in update_fields:
        publish_update(file_ingestion_event("file_ingestion.status_changed", instance))


@receiver(post_save, sender="georivaingestion.FileIngestionJob")
def _file_ingestion_job_state_changed(sender, instance, created, update_fields, **kwargs):
    if created or update_fields is None or not {"state", "file_ingestion"} & set(update_fields):
        return
    from georiva.ingestion.live_updates import publish_job_state

    publish_job_state(instance)


@receiver(pre_delete, sender="georivaingestion.PushFeed")
def _push_feed_pre_delete(sender, instance, **kwargs):
    """Deleting a push feed, however it is reached, revokes its machine senders (ADR 0034).

    A failure at MinIO stops the delete, so a sender is never left holding live
    credentials for a feed that no longer exists.
    """
    from georiva.ingestion.machine_senders import revoke_all

    revoke_all(instance)
