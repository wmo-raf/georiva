import logging
from datetime import datetime
from functools import partial
from hashlib import sha256

import pytz
from django.db import transaction
from django.db.models import Prefetch

from georiva.core.boundaries import BoundaryLost, boundary_to_clip_to
from georiva.core.models import Catalog, Collection, ProductPublished, Variable
from georiva.core.storage import BucketType, storage
from georiva.core.storage.filename import parse_path
from georiva.core.storage.path_resolution import resolve_org_catalog
from georiva.events.context import ensure_context
from georiva.events.recording import record
from georiva.formats.registry import format_registry
from georiva.ingestion.asset_writer import AssetWriter
from georiva.ingestion.clipper import BoundaryClipper
from georiva.ingestion.derived_variables import file_variable
from georiva.ingestion.domain_signals import items_published
from georiva.ingestion.extractor import VariableExtractor
from georiva.ingestion.handlers import (
    IngestionContext,
    IngestionHandler,
    SourceFileManager,
)
from georiva.ingestion.models import FileIngestion, PushFeed
from georiva.ingestion.reference_time import ReferenceTimeRefused, resolve_reference_time
from georiva.ingestion.result import IngestionResult, LockLost
from georiva.ingestion.time_extraction import ValidTimeRefused, feed_valid_time
from georiva.ingestion.utils import ensure_utc

logger = logging.getLogger(__name__)


# =============================================================================
# Ingestion Service
# =============================================================================


class IngestionService:
    """
    Orchestrates the full ingestion pipeline for geospatial data files.

    Operates across GeoRiva's multi-bucket storage architecture:

        georiva-incoming  ──┐
                            ├──► process ──► georiva-assets  (COG)
        georiva-sources   ──┘
                            │
                            └──► georiva-archive             (raw copy, optional)

    Processing Flow:
    ─────────────────
    1.  Parse the file path → extract org slug, catalog slug, collection slug,
        reference time
    2.  Resolve the Organisation from the path's first segment, then the Catalog
        *within that organisation* (must exist and be active). There is no
        default organisation and no catalog-by-slug lookup without one: an
        unknown org, or a catalog that belongs to a different org, fails the run
        and leaves the file in place.
    3.  Resolve Collection(s):
          - If collection slug present in path → process that one collection
          - If absent → process ALL active collections under the catalog
    4.  Look up the format plugin (GRIB, NetCDF, GeoTIFF etc)
    5.  Initialize the boundary clipper if the catalog has a spatial boundary. One whose
        boundary was deleted fails here: its data is never stored whole instead
    6.  Build an IngestionContext (shared processing objects, instantiated once)
    7.  Download the source file once to a local temp directory
    8.  Ask when the file holds each active Variable of each collection. The collection's
        timestamps are all of those: a Variable is written at the ones it is held at.
    9.  For each collection × timestamp, delegate to IngestionHandler which:
          a. Computes the spatial clip window
          b. Gets or creates one Item for the collection + timestamp
          c. Runs each Variable through AssetHandler (extract → encode → write)
          d. Expands the Collection's temporal + spatial extent

    The source file is only read here. Once the caller has recorded a full success on the
    file's row, ``settle_source`` archives it (if configured) and deletes it — in that order,
    so an interruption never leaves a row waiting for a file that is gone.

    Partial Failure Behaviour:
    ──────────────────────────
    If any timestep, variable or collection fails but others succeed, the Items and
    Assets written are kept, and the result is ``partial``: not a success. The file is
    recorded as failed and its source kept, so the Sweep ingests it again whole, up to
    ``FileIngestion.MAX_RETRIES`` attempts. Items and Assets are found by what they
    describe, so writing again what succeeded updates it in place.

    What the file does not hold is not a failure: a producer may send one file per
    variable, or write no field of a statistic at step 0. It is recorded on the file
    (``FileIngestion.not_held``), which is complete without it. Only a file holding nothing
    of what is asked of it fails.
    """

    def __init__(self):
        self.logger = logging.getLogger("georiva.ingestion")
        self._source_file_manager = SourceFileManager()

    def settle_source(self, log: FileIngestion) -> bool:
        """Archive and delete the source of a file recorded as completed; whether that is done."""
        return self._source_file_manager.settle(log)

    # =========================================================================
    # Main Entry Point
    # =========================================================================

    def process_file(
        self,
        file_path: str,
        origin_bucket: str = BucketType.INCOMING,
        reference_time: datetime = None,
        progress=None,
        is_cancelled=None,
        beat=None,
    ) -> IngestionResult:
        """
        Process a single incoming geospatial file end-to-end.

        The catalog and collection are resolved entirely from the file path.
        Reference time is extracted from the GR-- filename prefix if present,
        or can be supplied explicitly. Without either, a forecast push feed's
        file is read for the run time it states, where the feed says it states
        it; a file stating none is refused (``result.refused``, ADR 0056).

        A push feed's file of a format with no time of its own is stored at the valid
        time its name states in the feed's format, and refused when it states none.

        Args:
            file_path:       Path relative to the bucket root.
            origin_bucket:   Which bucket the file came from.
            reference_time:  Explicit reference time (overrides GR-- prefix).
            is_cancelled:    Asked before each timestep; once true, processing stops
                             there (``result.cancelled``). Items already written stay
                             and are announced.
            beat:            Called between timesteps and variables, to say the worker is
                             still at it. It raises ``LockLost`` once the file is no longer
                             this worker's, which stops the processing and is passed on.

        Returns:
            IngestionResult summarising what was created and any errors.
        """
        from task_ferry.progress import Progress

        if progress is None:
            progress = Progress(total=100)

        origin = storage.bucket(origin_bucket)
        self.logger.info("Processing: %s/%s", origin.bucket_name, file_path)

        # ── Path parsing ──────────────────────────────────────────────────────
        path_meta = parse_path(file_path)
        org_slug = path_meta.get("org")
        catalog_slug = path_meta.get("catalog")
        collection_slug = path_meta.get("collection")

        if reference_time is None:
            reference_time = path_meta.get("reference_time")

        result = IngestionResult(
            origin_file=file_path,
            origin_bucket=origin_bucket,
            catalog_slug=catalog_slug or "",
            collection_slug=collection_slug or "",
            success=False,
            timestamp=datetime.now(pytz.utc),
        )

        try:
            # ── Organisation + catalog resolution ─────────────────────────────
            catalog, error = resolve_org_catalog(org_slug, catalog_slug)
            if catalog is None:
                result.add_error(error or f"Cannot resolve a catalog from path: {file_path}")
                return result

            # ── Collection resolution ─────────────────────────────────────────
            collections = self._resolve_collections(catalog, collection_slug)

            if not collections:
                if collection_slug:
                    result.add_error(f"Collection not found or inactive: {org_slug}/{catalog_slug}/{collection_slug}")
                else:
                    result.add_error(f"No active collections found for catalog: {org_slug}/{catalog_slug}")
                return result

            self.logger.info(
                "Processing against %d collection(s): %s",
                len(collections),
                ", ".join(c.slug for c in collections),
            )

            # ── Format plugin ─────────────────────────────────────────────────
            plugin = format_registry.get(catalog.file_format)
            if not plugin:
                result.add_error(f"No format plugin for: {catalog.file_format}")
                return result

            # ── FileIngestion reference ────────────────────────────────────────
            ingestion_log = FileIngestion.objects.filter(bucket=origin_bucket, file_path=file_path).first()

            # Write resolved collections immediately — even a run that fails
            # before creating any Items remains collection-trackable.
            if ingestion_log:
                ingestion_log.collections.set(collections)
                # Its Items are of the run its name states, whoever registered it without saying so.
                if reference_time and ingestion_log.reference_time is None:
                    FileIngestion.objects.filter(pk=ingestion_log.pk).update(reference_time=reference_time)
                    ingestion_log.reference_time = reference_time

            # ── Boundary clipper ──────────────────────────────────────────────
            try:
                boundary = boundary_to_clip_to(catalog)
            except BoundaryLost as e:
                result.add_error(str(e))
                return result
            clipper = BoundaryClipper(boundary=boundary, apply_mask=(catalog.clip_mode == "mask"))
            if clipper.is_active:
                result.clipped = True
                result.clip_boundary = str(catalog.boundary)
                self.logger.info("Clipping enabled: %s", catalog.boundary)

            # ── Valid time stated by the name ─────────────────────────────────
            try:
                named_time = feed_valid_time(catalog, plugin, file_path)
            except ValidTimeRefused as e:
                result.refused = True
                result.add_error(str(e))
                return result

            # ── Build shared context + handler ────────────────────────────────
            ctx = IngestionContext(
                plugin=plugin,
                clipper=clipper,
                writer=AssetWriter(storage.assets),
                extractor=VariableExtractor(plugin),
                origin_bucket=origin_bucket,
                reference_time=reference_time,
                ingestion_log=ingestion_log,
            )
            if beat is not None:
                ctx.beat = beat
            handler = IngestionHandler(ctx)

            progress.increment(by=10, state="file opened")

            # ── Process ───────────────────────────────────────────────────────
            # Read before the download, never after: a write landing in between is then
            # one the cleanup will not delete, rather than one it deletes unread.
            read_version = origin.version_of(file_path)
            result.read_version = read_version or FileIngestion.NO_WRITE

            try:
                sfm = self._source_file_manager
                nothing_to_write = 0
                found_any = False
                n_vars = 0
                all_timestamps = set()  # of every collection: what the file's own valid times are
                # Only a file fetched again is compared with what was ingested; a sent one never is.
                digest = sha256() if origin_bucket == BucketType.SOURCES else None
                with sfm.download_to_temp(origin, file_path, digest=digest) as local_path:
                    result.read_digest = digest.hexdigest() if digest else ""
                    ctx.beat()
                    if reference_time is None and (feed := PushFeed.forecast_feed_of(catalog)) is not None:
                        try:
                            reference_time = resolve_reference_time(
                                filename=file_path,
                                local_path=local_path,
                                plugin=plugin,
                                source=feed.reference_time_source,
                            )
                        except ReferenceTimeRefused as e:
                            result.refused = True
                            result.add_error(str(e))
                            return result
                        ctx.reference_time = reference_time
                        # Before the run is recorded: run tracking reads the row (ADR 0026).
                        if ingestion_log:
                            FileIngestion.objects.filter(pk=ingestion_log.pk).update(reference_time=reference_time)
                            ingestion_log.reference_time = reference_time
                        self.logger.info("Run time %s read from the file: %s", reference_time.isoformat(), file_path)

                    for collection in collections:
                        if result.cancelled:
                            break
                        active = [v for v in collection.variables.all() if v.is_active]
                        if not active:
                            result.add_not_held(f"{collection.slug}: it has no active variables")
                            continue

                        held = self._held_times(ctx, collection, active, local_path, named_time, result)
                        found = sorted({time for times in held.values() for time in times})
                        if not found:
                            continue
                        timestamps, found_any = found, True
                        all_timestamps.update(timestamps)
                        self._note_missing_steps(collection, held, timestamps, reference_time, result)

                        self.logger.info(
                            "Found %d timestamp(s) for %s",
                            len(timestamps),
                            collection.slug,
                        )
                        result.collection_slug = collection.slug

                        progress.increment(
                            by=5,
                            state=f"{collection.slug}: {len(timestamps)} timestamps found",
                        )
                        n_vars = len(active)
                        loop = progress.create_child(represents=70, total=max(1, len(timestamps)))

                        published_times = []
                        published_items = []
                        for ts in timestamps:
                            if is_cancelled is not None and is_cancelled():
                                result.cancelled = True
                                break
                            ctx.beat()
                            ts_slot = loop.create_child(represents=1, total=max(1, n_vars))
                            here = [v for v in active if ts in held.get(v.slug, ())]
                            if not self._has_a_step(here, reference_time, ts):
                                # A statistic's lead-0 step does not exist (ADR 0051): nothing to write, not a failure.
                                nothing_to_write += 1
                                continue
                            try:
                                item, assets, clip_info, failed_vars = handler.process_timestamp(
                                    collection=collection,
                                    local_path=local_path,
                                    timestamp=ts,
                                    source_file=f"{origin_bucket}:{file_path}",
                                    progress=ts_slot,
                                    variables=here,
                                )

                                if failed_vars:
                                    result.add_loss(
                                        f"Partial failure for {collection.slug} "
                                        f"@ {ts}: variables failed: "
                                        f"{'; '.join(failed_vars)}"
                                    )

                                if item is None:
                                    continue

                                result.items_created.append(str(item.pk))
                                result.assets_created.extend([str(a.pk) for a in assets])
                                result.variables_written.update(a.variable_id for a in assets)
                                published_times.append(ts)
                                published_items.append(item)

                                if clip_info and result.original_size is None:
                                    result.original_size = clip_info.get("original_size")
                                    result.clipped_size = clip_info.get("clipped_size")

                            except LockLost:
                                raise
                            except Exception as e:
                                result.add_loss(f"Failed {collection.slug} @ {ts}: {e}")

                        self._record_published(collection, f"{origin_bucket}:{file_path}", published_times)
                        self._announce_published(collection, published_items)

                if ingestion_log:
                    FileIngestion.objects.filter(pk=ingestion_log.pk).update(not_held="\n".join(result.not_held))
                    # Before the file is recorded as completed, which is when it is first asked about.
                    # Read again: one deleted while it was written cannot be named, and must not fail the file.
                    ingestion_log.variables_written.set(Variable.objects.filter(pk__in=result.variables_written))

                if result.cancelled:
                    return result

                if not found_any and not result.incomplete:
                    result.add_loss(f"The file holds none of the variables asked of it: {'; '.join(result.not_held)}")

                # A file whose every step does not exist — a running total's
                # lead 0 alone — wrote nothing and failed nothing.
                result.success = not result.incomplete and bool(result.items_created or nothing_to_write)

                # The variables are counted in the last collection processed, the times over all.
                if all_timestamps:
                    result.variables_discovered = n_vars
                    result.timestep_count = len(all_timestamps)
                    result.valid_time_start = ensure_utc(min(all_timestamps))
                    result.valid_time_end = ensure_utc(max(all_timestamps))

            finally:
                if hasattr(plugin, "clear_cache"):
                    plugin.clear_cache()

            if result.clipped and result.size_reduction_percent:
                self.logger.info(
                    "Clipping reduced data size by %.1f%%",
                    result.size_reduction_percent,
                )

        except LockLost:
            raise
        except Exception as e:
            result.success = False
            self.logger.exception("Ingestion failed: %s", file_path)
            result.add_error(str(e))

        return result

    # =========================================================================
    # Publication
    # =========================================================================

    def _announce_published(self, collection, items: list) -> None:
        """Tell whoever listens which Items this file published, once committed."""
        if not items:
            return
        transaction.on_commit(partial(items_published.send, sender=type(self), collection=collection, items=items))

    def _record_published(self, collection, source_file: str, valid_times: list) -> None:
        """One ``ProductPublished`` per file-and-collection — never one per Item.

        Recorded for ``internal`` collections too. The event is traceability, not
        part of producing the data, so a failure to write it is logged and never
        fails the ingestion.
        """
        if not valid_times:
            return
        try:
            with ensure_context(actor="system:ingestion", organisation_id=collection.catalog.organisation_id):
                record(
                    ProductPublished,
                    collection=collection,
                    collection_slug=collection.slug,
                    catalog_slug=collection.catalog.slug,
                    visibility=collection.visibility,
                    origin=ProductPublished.Origin.INGESTED,
                    item_count=len(valid_times),
                    valid_time_start=min(valid_times),
                    valid_time_end=max(valid_times),
                    source_file=source_file,
                )
        except Exception:
            self.logger.exception("Could not record ProductPublished for %s", collection.slug)

    # =========================================================================
    # Collection Resolution
    # =========================================================================

    def _resolve_collections(
        self,
        catalog: Catalog,
        collection_slug: str = None,
    ) -> list[Collection]:
        """
        Resolve which collections to process for a given catalog.

        Variables and their sources are prefetched here to avoid N+1 queries
        later when iterating over variables per timestamp.

        Returns a single-element list if collection_slug is given,
        or all active collections if not.
        """
        # ``catalog__organisation`` is fetched here, not lazily: every asset
        # write reads ``catalog.organisation.slug`` to build its path.
        base_qs = Collection.objects.select_related("catalog__organisation").prefetch_related(
            Prefetch(
                "variables",
                queryset=Variable.objects.select_related(
                    "source_unit",
                    "unit",
                )
                .prefetch_related("styles")
                .order_by(*Variable.display_order()),
            )
        )

        if collection_slug:
            try:
                return [
                    base_qs.get(
                        catalog=catalog,
                        slug=collection_slug,
                        is_active=True,
                    )
                ]
            except Collection.DoesNotExist:
                return []

        return list(base_qs.filter(catalog=catalog, is_active=True))

    @staticmethod
    def _has_a_step(variables, reference_time, timestamp) -> bool:
        """Whether any of `variables` has a step at `timestamp` of its run (ADR 0051)."""
        run = ensure_utc(reference_time) if reference_time else None
        return any(variable.has_step(run, ensure_utc(timestamp)) for variable in variables)

    def _held_times(self, ctx, collection, variables, local_path, named_time, result) -> dict[str, set[datetime]]:
        """When the file holds each of *variables*, by slug. One it does not hold is noted; one it holds and
        whose times or field cannot be told is a loss. Neither is in the answer."""
        held: dict[str, set[datetime]] = {}
        refused: dict[str, list[str]] = {}
        for variable in variables:
            ctx.beat()
            try:
                times = ctx.extractor.valid_times(variable, local_path, named_time)
            except Exception as e:
                refused.setdefault(str(e), []).append(variable.slug)
                continue
            if times:
                held[variable.slug] = set(times)
            else:
                asked = ", ".join(file_variable(block.value) for block in variable.sources) or "it names no source"
                result.add_not_held(f"{collection.slug}/{variable.slug} ({asked})")
        for reason, slugs in refused.items():
            result.add_loss(f"Failed {collection.slug} ({', '.join(slugs)}): {reason}")
        return held

    @staticmethod
    def _note_missing_steps(collection, held, timestamps, reference_time, result) -> None:
        """Note each variable's steps that the file holds other variables at and not it, but for a
        statistic's lead 0, which does not exist (ADR 0051)."""
        run = ensure_utc(reference_time) if reference_time else None
        for variable in collection.variables.all():
            if variable.slug not in held:
                continue
            missing = [
                ts for ts in timestamps if ts not in held[variable.slug] and variable.has_step(run, ensure_utc(ts))
            ]
            if missing:
                shown = ", ".join(f"{ts:%Y-%m-%d %H:%M}" for ts in missing[:5])
                more = f" and {len(missing) - 5} more" if len(missing) > 5 else ""
                result.add_not_held(f"{collection.slug}/{variable.slug} at {shown}{more}")
