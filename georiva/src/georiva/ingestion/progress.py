from task_ferry.progress import Progress


class PublishingProgress(Progress):
    """
    Progress subclass that publishes each increment to a Redis pub/sub channel.

    Pass job_id to tie events to a specific FileIngestionJob. Without job_id
    no events are published (safe for callers that don't need tracking).
    ``file_path`` is the file's key, whose organisation the events are for: one
    naming no organisation reaches nobody's page.
    """

    def __init__(self, total: int, *, job_id: int = None, file_path: str = "", **kwargs) -> None:
        super().__init__(total, **kwargs)
        self._job_id = job_id
        self._file_path = file_path

    def increment(self, by: float = 1.0, state: str = "") -> None:
        super().increment(by=by, state=state)
        self._publish(state)

    def _publish(self, state: str) -> None:
        if self._job_id is None:
            return
        from georiva.core.storage.path_resolution import org_slug_from_key
        from georiva.ingestion.live_updates import publish_update

        publish_update(
            {
                "type": "job.progress_updated",
                "org": org_slug_from_key(self._file_path),
                "job_id": self._job_id,
                "state": state,
                "percentage": self.percentage,
            }
        )
