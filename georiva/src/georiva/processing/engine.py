"""
The Derivation Engine — the generic, domain-agnostic run loop.

Owns: enumerate units → take the DerivationRun lock → resolve inputs →
idempotency check → readiness → compute (the product's transform) → write asset →
register Published item/asset → write DerivationLinks → emit event.

What it runs is a derived product as the engine sees it
(``products.ProductUnits``): its units, their inputs, their output Item and the
graph that computes it. Nothing here knows about climate semantics. See
docs/adr/0005-generic-derivation-engine.md and docs/adr/0066-products-are-workflows.md.
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass

from georiva.events.context import ensure_context

from .staleness import InputState, input_state
from .units import (
    ProductionUnit,
    compute_input_hash,
    unit_hash,
    unit_to_canonical_json,
)

logger = logging.getLogger(__name__)


@dataclass
class UnitResult:
    status: str  # completed | skipped | not_ready | retracted | dropped | locked | failed
    item_id: int | None = None
    input_hash: str = ""
    event_id: object = None  # the DerivationAttemptFinished this attempt wrote, if any


def _asset_output_path(item, variable, fmt: str) -> str:
    """The stored path for a derived asset — the *same* scheme ingestion writes
    (``ingestion.handlers.asset_handler``): a time-partitioned directory from the
    shared ``storage.build_asset_path`` plus a ``{variable}_{HHMMSS}`` filename
    (the date lives in the path), suffixed ``__ref{reftime}`` for a forecast item.
    Reusing the shared builder keeps derived and ingested assets resolvable by the
    same href-agnostic consumers (map layers, Titiler), instead of the divergent
    ``{variable}_{YYYYMMDDTHHMMSS}`` this used to emit."""
    from georiva.core.storage import storage

    ext = {"cog": "tif", "geotiff": "tif", "geojson": "geojson"}.get(fmt, "tif")
    t = item.time
    if item.reference_time:
        ref_str = item.reference_time.strftime("%Y%m%dT%H%M%S")
        name = f"{variable.slug}_{t:%H%M%S}__ref{ref_str}.{ext}"
    else:
        name = f"{variable.slug}_{t:%H%M%S}.{ext}"
    return storage.build_asset_path(
        org=item.collection.catalog.organisation.slug,
        catalog=item.collection.catalog.slug,
        collection=item.collection.slug,
        variable=variable.slug,
        timestamp=t,
        filename=name,
    )


def catalog_clipper(collection):
    """The catalog's BoundaryClipper, or None when it doesn't clip. Derived
    outputs follow the same clip configuration ingested ones do, so a clipped
    catalog shows one coherent footprint across both. Raises ``BoundaryLost``
    where the boundary it clips to was deleted."""
    from georiva.core.boundaries import boundary_to_clip_to

    catalog = collection.catalog
    boundary = boundary_to_clip_to(catalog)
    if boundary is None:
        return None
    from georiva.ingestion.clipper import BoundaryClipper

    return BoundaryClipper(
        boundary=boundary,
        apply_mask=(catalog.clip_mode == "mask"),
    )


def _register_item(out_item, product, input_hash: str):
    """Create or update (overwrite-in-place) the Published Item for a unit.

    A new one says where the unit's output is expected; one that is there keeps what it says. Either then
    follows its assets as each is registered (``core.grids``): the asset materialization crops the actual
    arrays, so the item's bounds can never disagree with the grid they really got."""
    from georiva.core.models import Item
    from georiva.ingestion.utils import ensure_utc, grid_fields

    time = ensure_utc(out_item.time)
    ref = ensure_utc(out_item.reference_time) if out_item.reference_time else None

    placed = {}
    if out_item.bounds is not None:
        placed = grid_fields(out_item.bounds, out_item.crs, out_item.width, out_item.height)

    item, _ = Item.objects.get_or_create(
        collection=out_item.collection,
        time=time,
        reference_time=ref,
        defaults={
            "crs": out_item.crs,
            "width": out_item.width,
            "height": out_item.height,
            **placed,
        },
    )

    # Overwrite-in-place: refresh the derivation provenance.
    props = dict(item.properties or {})
    props.update(out_item.properties or {})
    props["derivation"] = {
        "product": product.type,
        "version": product.version,
        "input_hash": input_hash,
    }
    item.properties = props
    item.save(update_fields=["properties", "modified"])
    return item


def _register_asset(item, oa, writer, materializer, clipper=None, expected=None):
    """Materialize an array asset through the shared ingestion sequence, or
    write a GeoJSON document. Returns the assets. Each records where it is (of an
    array, the grid it was actually written with, post-crop), and ``item`` then says
    what is true of all of its own. ``expected`` are the bounds of an array that says none.

    An array OutputAsset always yields the served COG via
    ``AssetMaterializer``, exactly what ingestion writes; visual textures are
    derived on demand by Titiler (ADR 0021)."""
    if oa.array is not None:
        bounds = next((b for b in (oa.bounds, expected, item.grid_bounds) if b is not None), None)
        if bounds is None:
            raise ValueError("OutputAsset needs bounds (its own or the item's) to materialize")
        data = oa.array
        stats = oa.stats or None
        if clipper is not None:
            data, bounds = materializer.clip_array(data, bounds, clipper, oa.crs)
            stats = None  # full-grid stats are stale after cropping
        return materializer.materialize_variable(
            item=item,
            variable=oa.variable,
            data=data,
            bounds=bounds,
            crs=oa.crs,
            timestamp=item.time,
            clipper=clipper,
            stats=stats,
            checksum=oa.checksum,
        )

    if oa.document is not None:
        return _register_document(item, oa, writer)

    raise ValueError("OutputAsset needs either `array` or `document`")


def _register_document(item, oa, writer):
    """Write a GeoJSON document under the asset's org-first, time-partitioned key (ADR 0066 §18).

    Returns ``[asset]``, which records the bounds of what the areas were drawn over, with no
    cells to count."""
    import hashlib
    import json

    from georiva.core import grids
    from georiva.core.models import Asset, Item
    from georiva.ingestion.materialization import settle_item

    content = json.dumps(oa.document, separators=(",", ":")).encode()
    path = _asset_output_path(item, oa.variable, oa.format)
    if not writer.bucket.is_s3 and writer.bucket.exists(path):
        # A local save beside an existing name takes another; a rewrite keeps its key.
        writer.bucket.delete(path)
    href, _ = writer.bucket.put(path, content)
    where = grids.recorded(oa.bounds, oa.crs) if oa.bounds is not None else {}
    row = Item.objects.select_for_update().get(pk=item.pk)
    asset, added = Asset.objects.update_or_create(
        item=item,
        variable=oa.variable,
        format=oa.format,
        defaults={
            "href": href,
            "media_type": "application/geo+json",
            "roles": list(oa.roles),
            "file_size": len(content),
            "checksum": hashlib.sha256(content).hexdigest(),
            "extra_fields": {"areas": oa.summary or {}},
            **where,
        },
    )
    settle_item(item, row, asset, added=added)
    return [asset]


def _drop_superseded_assets(item, written) -> None:
    """Delete the assets ``item`` has from an earlier build that this one did not write: a raster now made as
    areas, a band no longer made. Their files follow on commit (ADR 0032)."""
    from georiva.core import grids
    from georiva.core.models import Asset, Item

    superseded = Asset.objects.filter(item=item).exclude(pk__in=[asset.pk for asset in written])
    if not superseded.exists():
        return
    row = Item.objects.select_for_update(of=("self",)).select_related("collection").get(pk=item.pk)
    superseded.delete()
    grids.settle(row)
    for name in grids.ITEM_FIELDS:
        setattr(item, name, getattr(row, name))


def _write_links(item, resolved, product, input_hash: str):
    """Record DerivationLink edges from the new Item to each input item."""
    from georiva.processing.models import DerivationLink

    # Replace this item's lineage (overwrite-in-place semantics).
    DerivationLink.objects.filter(derived_item=item).delete()

    seen = set()
    for ri in resolved.values():
        for src in ri.items:
            if src.pk in seen:
                continue
            seen.add(src.pk)
            DerivationLink.objects.create(
                derived_item=item,
                source_item=src,
                engine_type=product.type,
                digest=product.version,
                input_hash=input_hash,
            )


def _is_current(out_item, product, input_hash: str) -> bool:
    """True if a Published Item for this unit already records this exact hash."""
    from georiva.core.models import Item
    from georiva.ingestion.utils import ensure_utc

    time = ensure_utc(out_item.time)
    ref = ensure_utc(out_item.reference_time) if out_item.reference_time else None
    existing = Item.objects.filter(
        collection=out_item.collection,
        time=time,
        reference_time=ref,
    ).first()
    if not existing:
        return False
    d = (existing.properties or {}).get("derivation", {})
    return d.get("input_hash") == input_hash and d.get("version") == product.version


def _pos(unit_index, unit_total) -> str:
    """A compact ``i/N`` ordinal for logs (``?`` when unknown, e.g. inline runs)."""
    if unit_index and unit_total:
        return f"{unit_index}/{unit_total}"
    if unit_index:
        return str(unit_index)
    return "?"


def _log_progress(origin, unit_total) -> None:
    """Emit a live 'X of N remaining' summary for a product/origin batch.

    Units fan out to independent Celery tasks across worker processes, so no
    single process can count progress in memory. This aggregates the batch's
    ``DerivationRun`` rows by ``origin`` instead — committed DB state, so the
    tally is correct across every concurrent worker. Skipped when there is no
    origin (engine-internal/manual reruns aren't a tracked batch).
    """
    if not origin:
        return
    from django.db.models import Count

    from .models import DerivationRun

    counts = {
        row["status"]: row["n"]
        for row in DerivationRun.objects.filter(origin=origin).values("status").annotate(n=Count("id"))
    }
    completed = counts.get("completed", 0)
    skipped = counts.get("skipped", 0)
    failed = counts.get("failed", 0)
    not_ready = counts.get("not_ready", 0)
    running = counts.get("running", 0)
    pending = counts.get("pending", 0)
    total = unit_total or sum(counts.values())
    done = completed + skipped
    remaining = max(total - done - failed, 0)
    logger.info(
        "[progress] origin=%s — %d/%d done, %d remaining "
        "(completed=%d skipped=%d failed=%d not_ready=%d running=%d pending=%d)",
        origin,
        done,
        total,
        remaining,
        completed,
        skipped,
        failed,
        not_ready,
        running,
        pending,
    )


def run_unit(product, unit: ProductionUnit, **kwargs) -> UnitResult:
    """Run one unit under the active event context, or a fresh one when called bare (a shell, a test)."""
    with ensure_context(actor="system:engine"):
        return _run_unit(product, unit, **kwargs)


def _transform(product, unit: ProductionUnit, resolved) -> list:
    """The product's compute, in one reading session for the production unit: each
    input is read in the unit the product names for it, whatever unit it is
    served in (ADR 0046 §12, §13)."""
    from georiva.core import values

    with values.session() as reading:
        for ri in resolved.values():
            ri.session = reading
        try:
            return product.transform(unit, resolved)
        finally:
            for ri in resolved.values():
                ri.session = None


def _run_unit(
    product,
    unit: ProductionUnit,
    *,
    writer=None,
    worker_id="",
    origin=None,
    unit_index=None,
    unit_total=None,
    reason="initial",
) -> UnitResult:
    """
    Execute one ProductionUnit end to end, under the DerivationRun lock.

    Idempotent: an unchanged unit is a no-op; changed inputs (or product
    digest) recompute and overwrite the Published Item in place.

    ``origin`` is an opaque grouping key passed straight to the DerivationRun
    (ADR-0008); the engine never interprets it.
    """
    from django.db import transaction

    from .models import DerivationRun

    uhash = unit_hash(unit)
    pos = _pos(unit_index, unit_total)
    tag = f"{product.type}[{uhash[:8]}]"
    t_start = time.monotonic()
    logger.info(
        "[unit %s] %s START — product=%s v%s origin=%s unit=%s",
        pos,
        tag,
        product.type,
        product.version,
        origin,
        unit_to_canonical_json(unit),
    )

    run = DerivationRun.acquire(
        engine_type=product.type,
        digest=product.version,
        unit_key=unit,
        unit_hash=uhash,
        worker_id=worker_id,
        origin=origin,
        reason=reason,
    )
    if run is None:
        logger.info(
            "[unit %s] %s LOCKED by another worker — another task holds this unit, skipping",
            pos,
            tag,
        )
        return UnitResult(status="locked")
    logger.info("[unit %s] %s lock acquired (run_id=%s worker=%s)", pos, tag, run.pk, worker_id or "-")

    if not product.makes(unit):
        return _drop(product, unit, run, pos, tag)

    ihash = ""
    try:
        logger.info("[unit %s] %s step 1/6 — resolving inputs…", pos, tag)
        resolved = product.resolve_inputs(unit)
        n_roles = len(resolved)
        n_items = sum(len(ri.items) for ri in resolved.values())
        n_assets = sum(len(ri.assets) for ri in resolved.values())
        logger.info(
            "[unit %s] %s resolved %d input role(s): %d source item(s), %d asset(s) [%s]",
            pos,
            tag,
            n_roles,
            n_items,
            n_assets,
            ", ".join(f"{ri.name}={len(ri.items)}" for ri in resolved.values()) or "none",
        )

        ihash = compute_input_hash(resolved, product.version)

        # What retention left of its inputs never replaces an output made from all of them (ADR 0041).
        state = input_state(product, run, resolved)
        if state is InputState.KEPT:
            logger.info("[unit %s] %s SKIP — retention deleted inputs of its output, which is kept as it is", pos, tag)
            event = run.mark_skipped(input_hash=run.input_hash)
            _log_progress(origin, unit_total)
            return UnitResult(status="skipped", input_hash=run.input_hash, event_id=event.pk)

        # Readiness comes before ``outputs``: a product maps a unit onto its
        # output item *from* its inputs, which a deleted input no longer offers.
        logger.info("[unit %s] %s step 2/6 — readiness check…", pos, tag)
        if not product.readiness(unit, resolved):
            missing = [ri.name for ri in resolved.values() if ri.required and not ri.present]
            if run.produced_item_id is not None:
                if state is InputState.UNCHANGED:
                    # Nothing it was built from has changed; a readiness that
                    # turned false on its own (a count, a window) withdraws nothing.
                    event = run.mark_skipped(input_hash=ihash)
                    _log_progress(origin, unit_total)
                    return UnitResult(status="skipped", input_hash=ihash, event_id=event.pk)
                return _retract(product, unit, run, pos, tag, missing, origin, unit_total)
            logger.info(
                "[unit %s] %s NOT READY — required input(s) absent: %s "
                "(parked; revived when the input is derived, or by the periodic sweep)",
                pos,
                tag,
                ", ".join(missing) or "unknown",
            )
            event = run.mark_not_ready()
            _log_progress(origin, unit_total)
            return UnitResult(status="not_ready", event_id=event.pk)

        out_item = product.outputs(unit)
        logger.debug(
            "[unit %s] %s input_hash=%s output→%s@%s",
            pos,
            tag,
            ihash[:12],
            getattr(out_item.collection, "slug", "?"),
            out_item.time,
        )

        logger.info("[unit %s] %s step 3/6 — idempotency check…", pos, tag)
        if _is_current(out_item, product, ihash):
            logger.info(
                "[unit %s] %s SKIP — output already current for this input_hash (no recompute)",
                pos,
                tag,
            )
            event = run.mark_skipped(input_hash=ihash)
            _log_progress(origin, unit_total)
            return UnitResult(status="skipped", input_hash=ihash, event_id=event.pk)

        if writer is None:
            from georiva.core.storage import storage
            from georiva.ingestion.asset_writer import AssetWriter

            writer = AssetWriter(storage.assets)
        from georiva.ingestion.materialization import AssetMaterializer

        materializer = AssetMaterializer(writer)
        clipper = catalog_clipper(out_item.collection)

        logger.info("[unit %s] %s step 4/6 — computing (the product's transform)…", pos, tag)
        t_tx = time.monotonic()
        out_assets = _transform(product, unit, resolved)
        logger.info(
            "[unit %s] %s transform produced %d output asset(s) in %.1fs",
            pos,
            tag,
            len(out_assets),
            time.monotonic() - t_tx,
        )

        # A gated output is denied in storage before its first file is written. Here, not in
        # the transaction below, which would hold the policy's lock while writing.
        from georiva.downloads.applied_policy import ensure_denied

        ensure_denied(oa.variable for oa in out_assets)

        logger.info("[unit %s] %s step 5/6 — writing %d asset(s) + registering item…", pos, tag, len(out_assets))
        with transaction.atomic():
            item = _register_item(out_item, product, ihash)
            written = []
            for j, oa in enumerate(out_assets, 1):
                logger.info(
                    "[unit %s] %s   asset %d/%d — variable=%s format=%s roles=%s",
                    pos,
                    tag,
                    j,
                    len(out_assets),
                    getattr(oa.variable, "slug", "?"),
                    oa.format,
                    ",".join(oa.roles),
                )
                written.extend(_register_asset(item, oa, writer, materializer, clipper, out_item.bounds))
            _drop_superseded_assets(item, written)
            # Every COG widened it already; a GeoJSON document has nothing else to do it.
            item.collection.widen_extent(item.time, item.time, item.bounds)
            _write_links(item, resolved, product, ihash)
            event = run.mark_completed(produced_item=item, input_hash=ihash)
            _record_published(out_item, item, event)
            from georiva.events.context import caused_by

            with caused_by(event):
                product.published(unit, item, written)
        logger.info(
            "[unit %s] %s registered item id=%s + %d asset(s), lineage links written",
            pos,
            tag,
            item.pk,
            len(out_assets),
        )

        logger.info("[unit %s] %s step 6/6 — emitting completion event…", pos, tag)
        _emit_event(product, unit, item, ihash)

        logger.info(
            "[unit %s] %s COMPLETED — item id=%s in %.1fs total",
            pos,
            tag,
            item.pk,
            time.monotonic() - t_start,
        )
        _log_progress(origin, unit_total)
        return UnitResult(status="completed", item_id=item.pk, input_hash=ihash, event_id=event.pk)

    except DerivationRun.NotUpdated:
        # Its row went while it ran: the product was published without this unit, or deleted.
        # Nothing it registered is committed.
        logger.info("[unit %s] %s DROPPED — its product stopped making it while it ran", pos, tag)
        return UnitResult(status="dropped")

    except Exception as exc:
        logger.exception(
            "[unit %s] %s FAILED after %.1fs — %s",
            pos,
            tag,
            time.monotonic() - t_start,
            exc,
        )
        run.mark_failed(str(exc), input_hash=ihash)
        _log_progress(origin, unit_total)
        raise


def _drop(product, unit, run, pos, tag) -> UnitResult:
    """Forget a unit its product no longer makes, and withdraw what it made: it was queued or parked before
    the product was published without it."""
    from django.db import transaction

    from georiva.core.models import Item

    logger.info("[unit %s] %s DROPPED — its product no longer makes it", pos, tag)
    with transaction.atomic():
        item = Item.objects.filter(pk=run.produced_item_id).select_related("collection__catalog").first()
        if item is not None:
            product.retracted(unit, item)
            Item.objects.filter(pk=item.pk).delete_locked()
        run.delete()
    return UnitResult(status="dropped")


def _retract(product, unit, run, pos, tag, missing, origin, unit_total) -> UnitResult:
    """Withdraw the item a unit produced once it is no longer ready (ADR 0041).

    A derived item exists only while its unit is ready. Deleting the item lets
    its Asset rows take their files with them on commit (ADR 0032), and its own
    ``DerivationLink`` rows as an input carry the retraction forward to whatever
    was derived from it in turn. The run parks as ``not_ready``, so the unit is
    revived like any other if its inputs come back.
    """
    from django.db import transaction

    from georiva.core.models import Item

    item_id = run.produced_item_id
    logger.info(
        "[unit %s] %s RETRACT — required input(s) absent: %s; withdrawing item id=%s",
        pos,
        tag,
        ", ".join(missing) or "unknown",
        item_id,
    )
    from georiva.events.context import caused_by

    with transaction.atomic():
        item = Item.objects.filter(pk=item_id).select_related("collection__catalog").first()
        event = run.mark_retracted()
        if item is not None:
            with caused_by(event):
                product.retracted(unit, item)
        Item.objects.filter(pk=item_id).delete_locked()
    _log_progress(origin, unit_total)
    return UnitResult(status="retracted", item_id=item_id, event_id=event.pk)


def _record_published(out_item, item, attempt_event) -> None:
    """One ``ProductPublished`` per completed unit, caused by the attempt that wrote it.

    Recorded for ``internal`` Intermediate products too: the tier is snapshotted
    on the event, and consumers of the record decide what to do with it.
    """
    from georiva.core.models import ProductPublished
    from georiva.events.context import caused_by
    from georiva.events.recording import record

    collection = out_item.collection
    with caused_by(attempt_event):
        record(
            ProductPublished,
            collection=collection,
            collection_slug=collection.slug,
            catalog_slug=collection.catalog.slug,
            visibility=collection.visibility,
            origin=ProductPublished.Origin.DERIVED,
            item_count=1,
            valid_time_start=item.time,
            valid_time_end=item.time,
            produced_item_id=item.pk,
        )


def _emit_event(product, unit, item, input_hash):
    try:
        from georiva.ingestion.live_updates import publish_update

        publish_update(
            {
                "type": "derivation.completed",
                "product": product.type,
                "version": product.version,
                "unit": unit_to_canonical_json(unit),
                "item_id": item.pk,
                "input_hash": input_hash,
            }
        )
    except Exception as e:  # events are best-effort
        logger.warning("Derivation event publish failed: %s", e)


def run(product, selector, *, dispatch: bool = True, worker_id="", origin=None, reason="initial") -> list:
    """
    Run each unit a product's ``candidate_units`` finds for ``selector``: the units
    chosen (``{"units": [...]}``), or those a closed forecast run makes runnable.

    ``dispatch=True`` fans out one Celery task per unit on the processing queue;
    ``dispatch=False`` runs inline (used by tests and small synchronous runs).
    """
    units = list(product.candidate_units(selector))
    total = len(units)
    logger.info(
        "[run] product=%s v%s origin=%s — enumerated %d unit(s) (mode=%s)",
        product.type,
        product.version,
        origin,
        total,
        "dispatch→celery" if dispatch else "inline",
    )
    if total == 0:
        logger.info(
            "[run] product=%s origin=%s — no candidate units for this selector; nothing to do",
            product.type,
            origin,
        )

    if dispatch:
        from .models import DerivationRun
        from .tasks import run_unit_task

        DerivationRun.note_queued(product.type, units, digest=product.version, origin=origin)
        sent = 0
        try:
            for i, unit in enumerate(units, 1):
                logger.info(
                    "[run] product=%s origin=%s — queuing unit %d/%d hash=%s to georiva-processing",
                    product.type,
                    origin,
                    i,
                    total,
                    unit_hash(unit)[:8],
                )
                run_unit_task.delay(
                    engine_type=product.type,
                    unit=unit,
                    origin=origin,
                    unit_index=i,
                    unit_total=total,
                    reason=reason,
                )
                sent = i
        finally:
            # The broker refused one: it and those after it are left for the next sweep to queue.
            if sent < total:
                DerivationRun.note_not_queued(product.type, units[sent:])
        logger.info(
            "[run] product=%s origin=%s — dispatched %d unit task(s); watch '[unit i/%d]' "
            "and '[progress]' lines in the processing-worker logs",
            product.type,
            origin,
            total,
            total,
        )
        return [UnitResult(status="dispatched") for _ in units]

    return [
        run_unit(product, unit, worker_id=worker_id, origin=origin, unit_index=i, unit_total=total, reason=reason)
        for i, unit in enumerate(units, 1)
    ]
