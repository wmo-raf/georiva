"""An admin deletes items so their origin can bring them back (ADR 0053).

Deleting the rows is the whole repair: whatever brought them in brings them
back. Receivers that fire on any Item delete already take care of the rest:
asset objects are freed on commit (ADR 0032), and units derived *from* a
deleted item run again (ADR 0041). This module adds what only an admin delete
may do. Retention and retraction delete items too, so none of it can be a
receiver:

- the model runs it reached are dropped or reopened (``RunIngestion.items_deleted``);
- a derived item it deleted is recomputed (``processing.input_deletion.recompute_deleted``);
- each source file that filled a deleted item is marked ``force_reingest``, so the Sweep ingests
  it again even when other items of the file are left. A file no longer in
  ``sources`` or ``incoming`` is never found by the Sweep, and the mark does nothing;
- it is written to the audit log.

:func:`plan` answers the confirmation page's question, "what will this do",
from the same reads :func:`delete` acts on.
"""

from __future__ import annotations

import logging
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime

from django.db import transaction
from django.db.models import Q

logger = logging.getLogger(__name__)

#: How each origin brings a deleted item back, in the order the page lists them.
DERIVED = "derived"
HARVESTED = "harvested"
SOURCES = "sources"
UPLOADED = "uploaded"
OTHER = "other"
ORIGINS = (DERIVED, HARVESTED, SOURCES, UPLOADED, OTHER)

#: The audit action of a delete of more than one item, logged on the collection.
ITEMS_DELETED_ACTION = "georiva.items_deleted"


@dataclass
class DeletionPlan:
    """What deleting a set of one collection's items will do, before it does it."""

    item_ids: list[int]
    asset_count: int = 0
    local_asset_count: int = 0
    remote_asset_count: int = 0
    variable_count: int = 0
    origins: Counter = field(default_factory=Counter)
    #: Derived products that run again, by name: the items' own units, and units fed by them.
    recomputed: Counter = field(default_factory=Counter)
    runs_dropped: list[datetime] = field(default_factory=list)
    runs_reopened: list[datetime] = field(default_factory=list)
    time_start: datetime | None = None
    time_end: datetime | None = None

    @property
    def item_count(self) -> int:
        return len(self.item_ids)

    @property
    def origin_rows(self) -> list[tuple[str, int]]:
        return [(origin, self.origins[origin]) for origin in ORIGINS if self.origins[origin]]


def items_of(collection, *, item_ids=None, reference_time=None):
    """The collection's items named by pk, or every item of one model run."""
    from georiva.core.models import Item

    items = Item.objects.filter(collection=collection)
    if reference_time is not None:
        return items.filter(reference_time=reference_time)
    return items.filter(pk__in=list(item_ids or []))


def plan(collection, items) -> DeletionPlan:
    """What deleting ``items`` (a queryset of ``collection``'s items) will do."""
    from georiva.core.models import Asset, Item
    from georiva.core.storage.asset_location import remote_q
    from georiva.ingestion.models import RunIngestion

    rows = list(items.values_list("pk", "time", "reference_time", "source_file", "harvested_by_id"))
    result = DeletionPlan(item_ids=[pk for pk, *_ in rows])
    if not rows:
        return result

    ids = result.item_ids
    times = [time for _, time, *_ in rows]
    result.time_start, result.time_end = min(times), max(times)

    assets = Asset.objects.filter(item_id__in=ids)
    result.asset_count = assets.count()
    result.remote_asset_count = assets.filter(remote_q()).count()
    result.local_asset_count = result.asset_count - result.remote_asset_count
    result.variable_count = assets.values("variable").distinct().count()

    produced = _producing_runs(ids)
    produced_item_ids = {item_id for item_id, _ in produced}
    for pk, _time, _ref, source_file, harvested_by_id in rows:
        result.origins[_origin(pk, source_file, harvested_by_id, produced_item_ids)] += 1

    labels = Counter(label for _, label in [*produced, *_runs_fed_by(ids, exclude=set(ids))])
    for label, count in labels.items():
        result.recomputed[_product_name(label)] += count

    reference_times = {ref for _, _, ref, *_ in rows if ref is not None}
    if reference_times:
        left = set(
            Item.objects.filter(collection=collection, reference_time__in=reference_times)
            .exclude(pk__in=ids)
            .values_list("reference_time", flat=True)
            .distinct()
        )
        for run in RunIngestion.objects.filter(collection=collection, reference_time__in=reference_times):
            if run.reference_time not in left:
                result.runs_dropped.append(run.reference_time)
            elif run.status == RunIngestion.Status.CLOSED:
                result.runs_reopened.append(run.reference_time)
        result.runs_dropped.sort()
        result.runs_reopened.sort()
    return result


def delete(collection, items, *, user=None) -> int:
    """Delete ``items`` (a queryset of ``collection``'s items) and set in motion
    what brings them back. Returns how many items were deleted."""
    from georiva.harvest import drops as harvest_drops
    from georiva.ingestion.models import FileIngestion, RunIngestion
    from georiva.processing.input_deletion import recompute_deleted, runs_producing

    rows = list(items.values_list("pk", "time", "reference_time", "source_file"))
    if not rows:
        return 0
    ids = [pk for pk, *_ in rows]

    with transaction.atomic():
        produced_runs = runs_producing(ids)
        # An Item names the last file that filled it; another may have written it too.
        filled = Q(pk__in=FileIngestion.that_filled(collection, [(ref, time) for _, time, ref, _ in rows]))
        source_files = _source_file_q({source_file for *_, source_file in rows if source_file})
        FileIngestion.objects.filter(filled | source_files if source_files else filled).update(force_reingest=True)

        runs = {ref for _, _, ref, _ in rows if ref is not None}
        harvest_drops.strike_held(collection, runs)
        single = items.model.objects.get(pk=ids[0]) if len(ids) == 1 else None
        items.model.objects.filter(pk__in=ids).delete_locked()

        RunIngestion.items_deleted(collection, runs)
        harvest_drops.items_deleted(collection, runs)
        _audit(collection, rows, single, user)
        if produced_runs:
            transaction.on_commit(lambda: recompute_deleted(produced_runs))

    logger.info("Admin deleted %d item(s) from %s", len(ids), collection)
    return len(ids)


def _origin(pk, source_file, harvested_by_id, produced_item_ids) -> str:
    from georiva.core.storage import BucketType

    if pk in produced_item_ids:
        return DERIVED
    if harvested_by_id:
        return HARVESTED
    bucket = (source_file or "").partition(":")[0]
    if bucket == BucketType.SOURCES:
        return SOURCES
    if bucket == BucketType.INCOMING:
        return UPLOADED
    return OTHER


def _run_label(run) -> str:
    return run.origin or run.engine_type


def _product_name(label: str) -> str:
    """The name of the product a run's label (``product:<pk>``) is of; the label itself where there is none."""
    from georiva.processing.models import DerivedProduct

    product = DerivedProduct.for_origin(label)
    return product.name if product is not None else label


def _producing_runs(item_ids) -> list[tuple[int, str]]:
    """``(item pk, product label)`` for each item a derivation produced."""
    from georiva.processing.models import DerivationRun

    return [
        (run.produced_item_id, _run_label(run))
        for run in DerivationRun.objects.filter(produced_item_id__in=item_ids).only(
            "produced_item_id", "origin", "engine_type"
        )
    ]


def _runs_fed_by(item_ids, *, exclude) -> list[tuple[int, str]]:
    """``(item pk, product label)`` for each derived item one of ``item_ids`` fed."""
    from georiva.processing.models import DerivationLink, DerivationRun

    derived = set(DerivationLink.objects.filter(source_item_id__in=item_ids).values_list("derived_item_id", flat=True))
    derived -= exclude
    if not derived:
        return []
    return [
        (run.produced_item_id, _run_label(run))
        for run in DerivationRun.objects.filter(produced_item_id__in=derived).only(
            "produced_item_id", "origin", "engine_type"
        )
    ]


def _source_file_q(source_files) -> Q | None:
    """The FileIngestion rows ``Item.source_file`` values (``bucket:path``) name."""
    q = None
    for source_file in source_files:
        bucket, sep, path = source_file.partition(":")
        if not sep:
            continue
        one = Q(bucket=bucket, file_path=path)
        q = one if q is None else q | one
    return q


def _audit(collection, rows, single, user) -> None:
    from wagtail.log_actions import log

    if single is not None:
        log(single, "wagtail.delete", user=user)
        return
    times = [time for _, time, *_ in rows]
    reference_times = sorted({ref for _, _, ref, _ in rows if ref is not None})
    log(
        collection,
        ITEMS_DELETED_ACTION,
        user=user,
        data={
            "count": len(rows),
            "time_start": min(times).isoformat(),
            "time_end": max(times).isoformat(),
            "reference_times": [ref.isoformat() for ref in reference_times],
        },
    )
