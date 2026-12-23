"""
IngestionHandler — orchestrates one (collection × timestamp) ingestion unit.

Can be called directly from management commands or tests to reprocess
a single timestamp without running the full pipeline.
"""

import logging
import traceback
from dataclasses import dataclass
from datetime import datetime
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING

from django.utils import timezone

from georiva.core import retention
from georiva.core.models import Asset, Collection, Item
from georiva.ingestion.handlers.asset_handler import AssetHandler
from georiva.ingestion.handlers.context import IngestionContext
from georiva.ingestion.handlers.item_handler import ItemHandler
from georiva.ingestion.materialization import ItemGone
from georiva.ingestion.utils import ensure_utc

if TYPE_CHECKING:
    pass

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class _Placement:
    """The cells written of one variable: their outer edges in ``crs``, how many there are, and the window of the
    file's grid they are, when the catalog's boundary cuts it."""

    bounds: tuple
    crs: str
    width: int
    height: int
    original_size: tuple[int, int]
    clip_window: dict | None = None


class IngestionHandler:
    """
    Processes all variables for a single (collection, timestamp) pair.

    Usage::

        handler = IngestionHandler(ctx)
        item, assets, clip_info, failed_vars = handler.process_timestamp(
            collection=collection,
            local_path=local_path,
            timestamp=ts,
            source_file="sources:ecmwf/2025/01/01/file.grib",
        )
    """

    def __init__(self, ctx: IngestionContext):
        self.ctx = ctx
        self.item_handler = ItemHandler()
        self.asset_handler = AssetHandler(ctx.writer, ctx.extractor)

    # =========================================================================
    # Public entry point
    # =========================================================================

    def process_timestamp(
        self,
        *,
        collection: Collection,
        local_path: Path,
        timestamp: datetime,
        source_file: str,
        progress=None,
        variables: list | None = None,
    ) -> tuple[Item | None, list[Asset], dict, list[str]]:
        """
        Process Variables of *collection* at *timestamp*: ``variables``, those the file holds
        there, or all its active ones.

        Returns:
            (item, assets, clip_info, failed_variables)

        item is None if every variable failed (orphan Item is deleted), or if
        retention (or anyone, with this file's assets in it) deleted the Item
        while its variables were being written. An Item a sibling file deleted
        as empty before this one recorded anything is made again (#769).
        clip_info holds original_size / clipped_size for the first variable whose grid can be read.
        failed_variables holds one "<slug>: <reason>" entry per failed variable,
        so the reason reaches the ingestion's failure record.
        """
        logger.info("Processing %s @ %s", collection, timestamp)

        if variables is None:
            variables = [v for v in collection.variables.all() if v.is_active]
        if not variables:
            raise ValueError(f"Collection '{collection.slug}' has no active variables")

        ctx = self.ctx

        # A statistic has no lead-0 step (ADR 0051): at a run's reference time
        # only the instant Variables are written, and a file holding none of
        # them there writes nothing — not even an empty Item.
        run = ensure_utc(ctx.reference_time) if ctx.reference_time else None
        stepping = [v for v in variables if v.has_step(run, ensure_utc(timestamp))]
        if not stepping:
            logger.info("%s @ %s: no Variable has a step at its run's start", collection, timestamp)
            return None, [], {"original_size": None, "clipped_size": None}, []

        failed_variables: list[str] = []

        # ── Each variable's grid: its cells are cut and placed by it (``core.grids``) ──
        placed, refusals = [], []
        for variable in stepping:
            try:
                placed.append((variable, self._placement(variable, collection, local_path, timestamp)))
            except Exception as e:
                logger.exception("The grid of variable %s cannot be used", variable.slug)
                refusals.append(e)
                failed_variables.append(f"{variable.slug}: {e}")
                if progress is not None:
                    progress.increment(state=f"{variable.slug}: failed — {e}")
        if not placed:
            raise refusals[0] if len(refusals) == 1 else ValueError("; ".join(failed_variables))
        first = placed[0][1]
        clip_info = {
            "original_size": first.original_size,
            "clipped_size": (first.width, first.height) if first.clip_window else None,
        }

        ts_utc = ensure_utc(timestamp)

        # ── Item ──────────────────────────────────────────────────────────────
        make_item = partial(
            self.item_handler.get_or_create,
            collection=collection,
            timestamp=ts_utc,
            reference_time=ctx.reference_time,
            source_file=source_file,
            ingestion_log=ctx.ingestion_log,
            bounds=first.bounds,
            width=first.width,
            height=first.height,
            crs=first.crs,
        )
        item, _ = make_item()

        # ── Per-variable asset processing ─────────────────────────────────────
        assets: list[Asset] = []

        for variable, grid in placed:
            ctx.beat()
            process = partial(
                self.asset_handler.process_variable,
                variable=variable,
                local_path=local_path,
                timestamp=ts_utc,
                bounds=grid.bounds,
                crs=grid.crs,
                width=grid.width,
                height=grid.height,
                clipper=ctx.clipper,
                clip_window=grid.clip_window,
            )
            try:
                try:
                    variable_assets = process(item=item)
                except ItemGone:
                    if not self._item_may_be_made_again(collection, ts_utc, assets):
                        raise
                    # A sibling file for this timestamp deleted it as empty
                    # before this one recorded anything in it (#769). Made
                    # again once: a second ItemGone ends the timestamp.
                    logger.info("Item %s of %s @ %s is gone — making it again", item.pk, collection, ts_utc)
                    item, _ = make_item()
                    variable_assets = process(item=item)
                assets.extend(variable_assets)
                if progress is not None:
                    progress.increment(state=f"{variable.slug}: succeeded")
            except ItemGone:
                # Retention removed the Item, or someone removed it with this
                # file's assets in it (#704): nothing is left to add to, and
                # the timestamp ends here, failing nothing.
                logger.info("Item %s of %s @ %s is gone — stopping this timestamp", item.pk, collection, ts_utc)
                return None, [], clip_info, failed_variables
            except Exception as e:
                logger.error(
                    "Variable %s failed: %s\n%s",
                    variable.slug,
                    e,
                    traceback.format_exc(),
                )
                failed_variables.append(f"{variable.slug}: {e}")
                if progress is not None:
                    progress.increment(state=f"{variable.slug}: failed — {e}")

        # Extent expansion happens per successful variable inside the shared
        # AssetMaterializer, so an all-failed run no longer widens the extent.

        # ── Orphan guard ──────────────────────────────────────────────────────
        if not assets:
            self.item_handler.delete_orphan(item)
            return None, [], clip_info, failed_variables

        logger.info("Created Item %s with %d asset(s)", item.pk, len(assets))
        return item, assets, clip_info, failed_variables

    def _placement(self, variable, collection: Collection, local_path: Path, timestamp: datetime) -> "_Placement":
        """Where ``variable``'s cells are in the file, and which of them the catalog's boundary keeps."""
        meta = self.ctx.extractor.get_metadata(variable, local_path, timestamp)
        width, height = meta["width"], meta["height"]
        bounds = tuple(meta["bounds"])
        if not bounds or len(bounds) < 4:
            raise ValueError(f"Invalid bounds from metadata: {bounds}")
        crs = meta.get("crs") or collection.crs or "EPSG:4326"
        whole = _Placement(bounds, crs, width, height, original_size=(width, height))

        clipper = self.ctx.clipper
        if not clipper.is_active:
            return whole
        try:
            window = clipper.compute_window(bounds, width, height, crs)
        except ValueError as e:
            logger.warning("Clip window computation failed: %s — using full extent", e)
            return whole
        if not window:
            return whole
        kept = 100 * (window["width"] * window["height"]) / (width * height)
        logger.info(
            "Clipping %s: %dx%d → %dx%d (%.1f%% reduction)",
            variable.slug,
            width,
            height,
            window["width"],
            window["height"],
            100 - kept,
        )
        return _Placement(
            window["bounds"], crs, window["width"], window["height"], original_size=(width, height), clip_window=window
        )

    def _item_may_be_made_again(self, collection: Collection, timestamp: datetime, assets: list[Asset]) -> bool:
        """Whether an Item found gone mid-timestamp is made again: only while
        this file has recorded nothing in it — ``delete_orphan`` deletes only
        an empty Item — and retention does not remove the timestamp."""
        if assets:
            return False
        # ``retires`` judges a file by its last valid time; one timestamp is
        # judged as a file holding that timestamp alone.
        return not retention.retires(
            collection,
            valid_time_end=timestamp,
            reference_time=self.ctx.reference_time,
            now=timezone.now(),
        )
