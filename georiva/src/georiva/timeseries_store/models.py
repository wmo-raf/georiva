"""The record of a Collection's Timeseries store (ADR 0058), and the log of its builds.

A Collection on the Full Zarr route keeps one Icechunk repository on the zarr
bucket (:attr:`TimeseriesStore.repo_path`). Its record is rebuilt under Build
discipline (ADR 0027, 0054, 0055): a closing run marks it stale and dispatches
a build; the sweep is the safety net. A build writes every closed run the
store does not hold at that run's revision, one Icechunk commit per run.

What a reader may take from the store is what this record says was committed:
:attr:`committed_runs` at :attr:`committed_snapshot_id`. A run is in the
record only once its commit has landed, and the reader opens the repository at
that snapshot, so the two never disagree. A run reopened since (its revision
has moved on, ADR 0026) is read directly until it is written again; so is a
run or period whose assets have changed since it was written — revised, or
removed by retention or deletion — until it is rewritten or dropped (#912).

A Variable left out of the store (``Variable.in_timeseries_store`` off) has no
array in it and is always read directly; only the Variables in
:attr:`held_variables` are read from the store, so one kept again is read
directly until its backfill has committed every run (#911).
"""

from __future__ import annotations

import logging
from datetime import datetime
from uuid import uuid4

from django.db import models
from django.utils.dateparse import parse_datetime

from georiva.core.build_discipline import BuildAttemptLog, BuildDisciplinedModel

logger = logging.getLogger(__name__)


class TimeseriesStore(BuildDisciplinedModel):
    """One Collection's Timeseries store: where it is, how it is chunked, and what it has committed."""

    ORGANISATION_LOOKUP = "collection__catalog__organisation"

    collection = models.OneToOneField(
        "georivacore.Collection",
        on_delete=models.CASCADE,
        related_name="timeseries_store",
    )
    repo_path = models.CharField(
        max_length=500,
        editable=False,
        help_text="The store's Icechunk repository: a prefix on the zarr bucket, org-first.",
    )
    chunk_shape = models.JSONField(
        default=list,
        blank=True,
        editable=False,
        help_text=(
            "The chunk the store was built with: (runs, steps, tile height, tile width), or for a collection "
            "without runs (period slots, tile height, tile width)."
        ),
    )
    committed_runs = models.JSONField(
        default=dict,
        blank=True,
        editable=False,
        help_text="The runs committed in the store: each run's reference time (ISO 8601) → the revision written.",
    )
    committed_run_assets = models.JSONField(
        default=dict,
        blank=True,
        editable=False,
        help_text=(
            "The fingerprint of the assets written for each committed run (how many, and when the newest "
            "last changed), by reference time (ISO 8601). A run whose assets no longer match is rewritten."
        ),
    )
    period = models.CharField(
        max_length=10,
        blank=True,
        default="",
        editable=False,
        help_text="For a collection without runs: the calendar period one time chunk spans (day, month or year).",
    )
    committed_periods = models.JSONField(
        default=dict,
        blank=True,
        editable=False,
        help_text=(
            "For a collection without runs: the periods committed in the store, each period's start (ISO 8601) "
            "→ the fingerprint of the assets written (how many, and when the newest last changed)."
        ),
    )
    held_variables = models.JSONField(
        default=list,
        blank=True,
        editable=False,
        help_text=(
            "The Variables (by slug) whose array holds every committed run; only these are read from the store. "
            "A Variable kept again is added once its array is backfilled, and one left out is removed once its "
            "array is dropped."
        ),
    )
    rewrite = models.JSONField(
        default=dict,
        blank=True,
        editable=False,
        help_text=(
            "A rewrite in another chunk in progress (#915): the chunk and period it writes, the Variables kept "
            "when it began, and the runs or periods written so far, on the repository's rewrite branch. Empty "
            "when none is; readers keep the committed snapshot until it is done."
        ),
    )
    #: Also what could not be written, and when to try it again (``refusals.FAILING``, #1081).
    refused = models.JSONField(
        default=dict,
        blank=True,
        editable=False,
        help_text=(
            "What was not written because it is on another grid than the store's: the runs or periods (at), by "
            "start, and the Variables, by slug, each with why and what it was judged over. Not tried again until "
            "that changes."
        ),
    )
    committed_snapshot_id = models.CharField(
        max_length=64,
        blank=True,
        default="",
        editable=False,
        help_text="The Icechunk snapshot holding exactly the committed runs; readers open the store at it.",
    )
    size_bytes = models.BigIntegerField(default=0, editable=False)
    last_commit_at = models.DateTimeField(null=True, blank=True, editable=False)

    class Meta:
        verbose_name = "Timeseries store"

    def __str__(self):
        return f"Timeseries store of {self.collection}"

    @staticmethod
    def new_repo_path(collection) -> str:
        """Where a new store of ``collection`` lives on the zarr bucket: under its own
        org-first prefix, in a folder no Variable slug can spell (a slug has no dot).

        Never where an earlier store was: a build still writing a deleted one
        leaves objects there, a repository is made only where there are none,
        and what is left can be deleted whatever store there is now (#1081)."""
        catalog = collection.catalog
        folder = f"timeseries-{uuid4().hex[:12]}.icechunk"
        return f"{catalog.organisation.slug}/{catalog.slug}/{collection.slug}/{folder}"

    @classmethod
    def of(cls, collection) -> TimeseriesStore:
        """``collection``'s store record, made (PENDING, nothing committed) if it has none."""
        store, _ = cls.objects.get_or_create(
            collection=collection, defaults={"repo_path": cls.new_repo_path(collection)}
        )
        return store

    def discard(self) -> None:
        """Delete the store: its repository's objects on the zarr bucket, then this record.

        An admin's confirmed choice, once the Collection is back on Direct
        (ADR 0058). Switching to Full Zarr again starts a fresh store. What
        cannot be deleted now is left to the task the record's delete queues."""
        try:
            self.delete_repository(self.repo_path)
        except Exception:
            logger.exception("Timeseries store %s: could not delete its repository yet", self.repo_path)
        self.delete()

    @staticmethod
    def delete_repository(repo_path: str) -> int:
        """Delete every object of the repository at ``repo_path`` on the zarr bucket; how many."""
        from georiva.core.storage import storage

        bucket = storage.zarr
        keys = bucket.list_keys(repo_path)
        for key in keys:
            bucket.delete(key)
        return len(keys)

    def committed(self) -> dict[datetime, int]:
        """The committed runs, by reference time: the revision of each that was written."""
        return {parse_datetime(stamp): revision for stamp, revision in self.committed_runs.items()}

    def committed_period_starts(self) -> set[datetime]:
        """The start of each committed period."""
        return {parse_datetime(stamp) for stamp in self.committed_periods}


class TimeseriesStoreBuildLog(BuildAttemptLog):
    """One build of a Timeseries store, kept after the fact (ADR 0055)."""

    ORGANISATION_LOOKUP = "store__collection__catalog__organisation"
    TARGET_FIELD = "store"

    store = models.ForeignKey(TimeseriesStore, on_delete=models.CASCADE, related_name="build_logs")
    runs_written = models.PositiveIntegerField(default=0)
    snapshot_id = models.CharField(max_length=64, blank=True, default="")

    class Meta(BuildAttemptLog.Meta):
        verbose_name = "Timeseries store build"
