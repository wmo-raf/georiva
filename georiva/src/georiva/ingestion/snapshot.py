from asgiref.sync import sync_to_async
from django.db.models import Prefetch

from georiva.core.storage.path_resolution import catalog_slug_from_key

TERMINAL_STATUSES = frozenset(["completed", "failed"])


def _build_file_ingestion_dict(fi) -> dict:
    all_jobs = fi.jobs.all()
    latest_job = all_jobs[0] if all_jobs else None
    return {
        "id": fi.pk,
        "status": fi.status,
        "bucket": fi.bucket,
        "file_path": fi.file_path,
        "catalog": catalog_slug_from_key(fi.file_path),
        "created_at": fi.created_at.isoformat(),
        "updated_at": fi.updated_at.isoformat(),
        "completed_at": fi.completed_at.isoformat() if fi.completed_at else None,
        "job_id": latest_job.pk if latest_job else None,
        "job_state": latest_job.state if latest_job else None,
        "variables_discovered": fi.variables_discovered,
        "valid_time_start": fi.valid_time_start.isoformat() if fi.valid_time_start else None,
        "valid_time_end": fi.valid_time_end.isoformat() if fi.valid_time_end else None,
        "timestep_count": fi.timestep_count,
        "error": fi.error or "",
        "cancelled": fi.was_cancelled,
        "partial": fi.is_partial,
    }


@sync_to_async
def _fetch_file_ingestions(org_slug: str, terminal_limit: int) -> list[dict]:
    from georiva.ingestion.models import FileIngestion, FileIngestionJob

    # A FileIngestion exists before its collections are known, so its owner is
    # read from the storage key it was filed under rather than an FK chain: the
    # first segment of every bucket key is the organisation slug.
    base = FileIngestion.objects.filter(file_path__startswith=f"{org_slug}/").prefetch_related(
        Prefetch(
            "jobs",
            queryset=FileIngestionJob.objects.order_by("-created_at"),
        )
    )
    active = list(base.exclude(status__in=TERMINAL_STATUSES).order_by("-updated_at"))
    terminal = list(base.filter(status__in=TERMINAL_STATUSES).order_by("-updated_at")[:terminal_limit])

    combined = sorted(active + terminal, key=lambda fi: fi.updated_at, reverse=True)
    return [_build_file_ingestion_dict(fi) for fi in combined]


async def build_ingestion_snapshot(org_slug: str, terminal_limit: int = 10) -> list[dict]:
    """One organisation's active FileIngestions plus its last `terminal_limit` finished ones."""
    return await _fetch_file_ingestions(org_slug, terminal_limit)
