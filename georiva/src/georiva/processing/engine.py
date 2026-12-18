"""
The Derivation Engine — the generic, domain-agnostic run loop.

Owns: enumerate units → take the DerivationRun lock → resolve inputs →
idempotency check → readiness → compute (recipe.transform) → write asset →
register Published item/asset → write DerivationLinks → emit event.

Recipes declare; the engine executes. Nothing here knows about climate
semantics. See docs/adr/0005-generic-derivation-engine.md.
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass

from georiva.events.context import ensure_context

from .recipe import (
    BaseRecipe,
    ProductionUnit,
    compute_input_hash,
    unit_hash,
    unit_to_canonical_json,
)

logger = logging.getLogger(__name__)


@dataclass
class UnitResult:
    status: str  # completed | skipped | not_ready | retracted | locked | failed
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

    ext = {"cog": "tif", "geotiff": "tif", "png": "png", "geojson": "geojson"}.get(fmt, "tif")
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
    catalog shows one coherent footprint across both."""
    catalog = collection.catalog
    if catalog.boundary_id is None or catalog.clip_mode == "none":
        return None
    from georiva.ingestion.clipper import BoundaryClipper

    return BoundaryClipper(
        boundary=catalog.boundary,
        apply_mask=(catalog.clip_mode == "mask"),
    )


def _register_item(out_item, recipe: BaseRecipe, input_hash: str):
    """Create or update (overwrite-in-place) the Published Item for a unit.

    Bounds are normalised here; the clip window is NOT computed here — the
    asset materialization crops the actual arrays, and ``run_unit`` stamps
    the item with the grid the assets really got, so the item's bounds can
    never disagree with the PNG they place."""
    from georiva.core.models import Item
    from georiva.ingestion.utils import ensure_utc, normalize_bounds

    time = ensure_utc(out_item.time)
    ref = ensure_utc(out_item.reference_time) if out_item.reference_time else None

    bounds = normalize_bounds(out_item.bounds) if out_item.bounds is not None else None

    item, _ = Item.objects.get_or_create(
        collection=out_item.collection,
        time=time,
        reference_time=ref,
        defaults={
            "bounds": bounds,
            "crs": out_item.crs,
            "width": out_item.width,
            "height": out_item.height,
        },
    )

    # Overwrite-in-place: refresh spatial metadata + derivation provenance.
    item.bounds = bounds if bounds is not None else item.bounds
    item.crs = out_item.crs or item.crs
    item.width = out_item.width if out_item.width is not None else item.width
    item.height = out_item.height if out_item.height is not None else item.height
    props = dict(item.properties or {})
    props.update(out_item.properties or {})
    props["derivation"] = {
        "recipe": recipe.type,
        "version": recipe.version,
        "input_hash": input_hash,
    }
    item.properties = props
    item.save()
    return item


def _register_asset(item, oa, writer, materializer, clipper=None):
    """Materialize an array asset through the shared ingestion sequence, or
    copy a passthrough object as-is. Returns ``(assets, grid)`` where ``grid``
    is the ``(bounds, width, height)`` the array was actually written with
    (post-crop) — ``run_unit`` stamps the item with it — or None for
    passthrough/skipped assets.

    An array OutputAsset always yields the served COG via
    ``AssetMaterializer``, exactly what ingestion writes. Visual textures
    are derived on demand by Titiler (ADR 0021), so a ``format="png"``
    OutputAsset addresses nothing and is skipped."""
    from georiva.core.models import Asset
    from georiva.core.storage import storage

    if oa.array is not None:
        if oa.format == "png":
            logger.info(
                "Skipping explicit png OutputAsset for %s — visual textures "
                "are derived on demand by Titiler (ADR 0021), never stored",
                getattr(oa.variable, "slug", "?"),
            )
            return [], None
        bounds = oa.bounds if oa.bounds is not None else item.bounds
        if bounds is None:
            raise ValueError("OutputAsset needs bounds (its own or the item's) to materialize")
        data = oa.array
        stats = oa.stats or None
        if clipper is not None:
            data, bounds = materializer.clip_array(data, bounds, clipper)
            stats = None  # full-grid stats are stale after cropping
        assets = materializer.materialize_variable(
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
        height, width = data.shape[:2]
        return assets, (list(bounds), width, height)

    if oa.document is not None:
        return _register_document(item, oa, writer)

    if oa.passthrough is not None:
        path = _asset_output_path(item, oa.variable, oa.format)
        src_bucket_type, src_href = oa.passthrough
        # Bytes copied as they are, not values read: no read module needed.
        href = storage.transfer(storage.bucket(src_bucket_type), writer.bucket, src_href, path)
        stats = oa.stats or {}
        asset, _ = Asset.objects.update_or_create(
            item=item,
            variable=oa.variable,
            format=oa.format,
            defaults={
                "href": href,
                "roles": list(oa.roles),
                "checksum": oa.checksum,
                "width": oa.width,
                "height": oa.height,
                "stats_min": stats.get("min"),
                "stats_max": stats.get("max"),
                "stats_mean": stats.get("mean"),
                "stats_std": stats.get("std"),
            },
        )
        return [asset], None

    raise ValueError("OutputAsset needs either `array` or `passthrough`")


def _register_document(item, oa, writer):
    """Write a GeoJSON document under the asset's org-first, time-partitioned key (ADR 0066 §18).

    Returns ``([asset], grid)``: the grid is the bounds of what the areas were drawn
    over, the Item's footprint, with no cells to count."""
    import hashlib
    import json

    from georiva.core.models import Asset

    content = json.dumps(oa.document, separators=(",", ":")).encode()
    path = _asset_output_path(item, oa.variable, oa.format)
    if not writer.bucket.is_s3 and writer.bucket.exists(path):
        # A local save beside an existing name takes another; a rewrite keeps its key.
        writer.bucket.delete(path)
    href, _ = writer.bucket.put(path, content)
    asset, _ = Asset.objects.update_or_create(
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
        },
    )
    grid = (list(oa.bounds), None, None) if oa.bounds is not None else None
    return [asset], grid


def _write_links(item, resolved, recipe: BaseRecipe, input_hash: str):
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
                recipe_id=recipe.type,
                recipe_version=recipe.version,
                input_hash=input_hash,
            )


def _is_current(out_item, recipe: BaseRecipe, input_hash: str) -> bool:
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
    return d.get("input_hash") == input_hash and d.get("version") == recipe.version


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


def run_unit(recipe: BaseRecipe, unit: ProductionUnit, **kwargs) -> UnitResult:
    """Run one unit under the active event context, or a fresh one when called bare (a shell, a test)."""
    with ensure_context(actor="system:engine"):
        return _run_unit(recipe, unit, **kwargs)


def _transform(recipe: BaseRecipe, unit: ProductionUnit, resolved) -> list:
    """The recipe's compute, in one reading session for the production unit:
    each input is read in the unit the recipe declares for it, whatever unit it
    is served in (ADR 0046 §12, §13)."""
    from georiva.core import values

    undeclared = sorted(role for role in resolved if not recipe.input_units.get(role))
    if undeclared:
        # Never the served unit as a fallback: it is a display choice anybody
        # may change, and this output is written down for good.
        raise values.ConversionRefused(
            f"Recipe {recipe.type} declares no unit to read input(s) "
            f"{', '.join(repr(role) for role in undeclared)} in; name each in its input_units (ADR 0046 §13)."
        )
    with values.session() as reading:
        for role, ri in resolved.items():
            ri.in_unit = recipe.input_units[role]
            ri.session = reading
        try:
            return recipe.transform(unit, resolved)
        finally:
            for ri in resolved.values():
                ri.session = None


def _run_unit(
    recipe: BaseRecipe,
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

    Idempotent: an unchanged unit is a no-op; changed inputs (or recipe
    version) recompute and overwrite the Published Item in place.

    ``origin`` is an opaque grouping key passed straight to the DerivationRun
    (ADR-0008); the engine never interprets it.
    """
    from django.db import transaction

    from .models import DerivationRun

    uhash = unit_hash(unit)
    pos = _pos(unit_index, unit_total)
    tag = f"{recipe.type}[{uhash[:8]}]"
    t_start = time.monotonic()
    logger.info(
        "[unit %s] %s START — recipe=%s v%s origin=%s unit=%s",
        pos,
        tag,
        recipe.type,
        recipe.version,
        origin,
        unit_to_canonical_json(unit),
    )

    run = DerivationRun.acquire(
        recipe_type=recipe.type,
        recipe_version=recipe.version,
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

    try:
        logger.info("[unit %s] %s step 1/6 — resolving inputs…", pos, tag)
        resolved = recipe.resolve_inputs(unit)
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

        ihash = compute_input_hash(resolved, recipe.version)

        # Readiness comes before ``outputs``: a recipe maps a unit onto its
        # output item *from* its inputs, which a deleted input no longer offers.
        logger.info("[unit %s] %s step 2/6 — readiness check…", pos, tag)
        if not recipe.readiness(unit, resolved):
            missing = [ri.name for ri in resolved.values() if ri.required and not ri.present]
            if run.produced_item_id is not None:
                if run.input_hash == ihash:
                    # Nothing it was built from has changed; a readiness that
                    # turned false on its own (a count, a window) withdraws nothing.
                    event = run.mark_skipped(input_hash=ihash)
                    _log_progress(origin, unit_total)
                    return UnitResult(status="skipped", input_hash=ihash, event_id=event.pk)
                return _retract(recipe, unit, run, pos, tag, missing, origin, unit_total)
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

        out_item = recipe.outputs(unit)
        logger.debug(
            "[unit %s] %s input_hash=%s output→%s@%s",
            pos,
            tag,
            ihash[:12],
            getattr(out_item.collection, "slug", "?"),
            out_item.time,
        )

        logger.info("[unit %s] %s step 3/6 — idempotency check…", pos, tag)
        if _is_current(out_item, recipe, ihash):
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

        logger.info("[unit %s] %s step 4/6 — computing (recipe.transform)…", pos, tag)
        t_tx = time.monotonic()
        out_assets = _transform(recipe, unit, resolved)
        logger.info(
            "[unit %s] %s transform produced %d output asset(s) in %.1fs",
            pos,
            tag,
            len(out_assets),
            time.monotonic() - t_tx,
        )

        logger.info("[unit %s] %s step 5/6 — writing %d asset(s) + registering item…", pos, tag, len(out_assets))
        with transaction.atomic():
            item = _register_item(out_item, recipe, ihash)
            item_grid = None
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
                assets, grid = _register_asset(item, oa, writer, materializer, clipper)
                written.extend(assets)
                if item_grid is None and grid is not None:
                    item_grid = grid
            if item_grid is not None:
                # The grid the arrays were actually written with (post-crop) —
                # the one source of truth the map places the PNG by.
                item.bounds, item.width, item.height = item_grid
                item.save(update_fields=["bounds", "width", "height"])
            _write_links(item, resolved, recipe, ihash)
            event = run.mark_completed(produced_item=item, input_hash=ihash)
            _record_published(out_item, item, event)
            from georiva.events.context import caused_by

            with caused_by(event):
                recipe.published(unit, item, written)
        logger.info(
            "[unit %s] %s registered item id=%s + %d asset(s), lineage links written",
            pos,
            tag,
            item.pk,
            len(out_assets),
        )

        logger.info("[unit %s] %s step 6/6 — emitting completion event…", pos, tag)
        _emit_event(recipe, unit, item, ihash)

        logger.info(
            "[unit %s] %s COMPLETED — item id=%s in %.1fs total",
            pos,
            tag,
            item.pk,
            time.monotonic() - t_start,
        )
        _log_progress(origin, unit_total)
        return UnitResult(status="completed", item_id=item.pk, input_hash=ihash, event_id=event.pk)

    except Exception as exc:
        logger.exception(
            "[unit %s] %s FAILED after %.1fs — %s",
            pos,
            tag,
            time.monotonic() - t_start,
            exc,
        )
        run.mark_failed(str(exc))
        _log_progress(origin, unit_total)
        raise


def _retract(recipe, unit, run, pos, tag, missing, origin, unit_total) -> UnitResult:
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
                recipe.retracted(unit, item)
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


def _emit_event(recipe, unit, item, input_hash):
    try:
        from georiva.ingestion.live_updates import publish_update

        publish_update(
            {
                "type": "derivation.completed",
                "recipe": recipe.type,
                "version": recipe.version,
                "unit": unit_to_canonical_json(unit),
                "item_id": item.pk,
                "input_hash": input_hash,
            }
        )
    except Exception as e:  # events are best-effort
        logger.warning("Derivation event publish failed: %s", e)


def run(recipe: BaseRecipe, selector, *, dispatch: bool = True, worker_id="", origin=None, reason="initial") -> list:
    """
    Enumerate candidate units for a selector and run each.

    ``dispatch=True`` fans out one Celery task per unit on the processing queue;
    ``dispatch=False`` runs inline (used by tests and small synchronous runs).
    Backfill and streaming both call this — they differ only in selector width:
    a wide range selector enumerates many units; a narrow arriving-input trigger
    maps to just the units that input feeds. Both go through
    ``candidate_units`` (whose default is ``enumerate_units``), so this one
    primitive serves event-driven, scheduled/backfill, and manual invocation.
    """
    units = list(recipe.candidate_units(selector))
    total = len(units)
    logger.info(
        "[run] recipe=%s v%s origin=%s — enumerated %d unit(s) (mode=%s)",
        recipe.type,
        recipe.version,
        origin,
        total,
        "dispatch→celery" if dispatch else "inline",
    )
    if total == 0:
        logger.info(
            "[run] recipe=%s origin=%s — no candidate units for this selector; nothing to do",
            recipe.type,
            origin,
        )

    if dispatch:
        from .tasks import run_unit_task

        for i, unit in enumerate(units, 1):
            logger.info(
                "[run] recipe=%s origin=%s — queuing unit %d/%d hash=%s to georiva-processing",
                recipe.type,
                origin,
                i,
                total,
                unit_hash(unit)[:8],
            )
            run_unit_task.delay(
                recipe_type=recipe.type,
                unit=unit,
                origin=origin,
                unit_index=i,
                unit_total=total,
                reason=reason,
            )
        logger.info(
            "[run] recipe=%s origin=%s — dispatched %d unit task(s); watch '[unit i/%d]' "
            "and '[progress]' lines in the processing-worker logs",
            recipe.type,
            origin,
            total,
            total,
        )
        return [UnitResult(status="dispatched") for _ in units]

    return [
        run_unit(recipe, unit, worker_id=worker_id, origin=origin, unit_index=i, unit_total=total, reason=reason)
        for i, unit in enumerate(units, 1)
    ]
