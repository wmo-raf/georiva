"""
The harvest: one run of a Harvest feed, on the run-tracking spine (ADR 0042).

It lists the feed's window of an Upstream and indexes what it finds as ordinary
Published rows whose assets point upstream. No pixel is read and no file is
fetched: the run is a `FetchRun` with no `FetchedFile` rows, and its counts are
its own.

The Upstream is items of COGs, or an Upstream store (ADR 0044). Which, is asked
in one place — `_listed` — and answered as the same list either way: a store's
Held steps become items, each carrying a Store asset per array held there.
A store's runs are kept on the model-run record (ADR 0026) by the harvest
itself, which writes no file (`runs`): a run opens on its first Held step and
closes once the store holds every step it expects, for every mapped Variable.
A closed run is not asked about again (ADR 0044 §6) — except by a re-check of
the whole window, which an operator's own run is.

A completed harvest is also a Mirror of the feed's window (ADR 0042 §6): what
is gone upstream loses its rows here, and what changed upstream is re-synced.
Both happen only once the whole window has been listed, and only within the
Mirror's Jurisdiction (§7) — the assets that bear this feed's Provenance and
are still Remote. Every other row is left exactly as it is.

It carries out its collection's forecast settings too (§14): what `core.retention`
says is not kept is not indexed, and is removed last, within the same Jurisdiction.

What the feed keeps local — its materialization window — a harvest does not
fetch: it sends those Remote assets to the ingestion queue (`materialize`),
which makes them local and so takes them out of the Jurisdiction (§8).
"""

from __future__ import annotations

import logging
import math
from dataclasses import dataclass, replace
from datetime import UTC, timedelta
from functools import partial

from django.db import transaction
from django.db.models import Exists, Min, OuterRef, Q
from django.utils import timezone

from georiva.analysis.zonal_stats.tasks import (
    computes_on_arrival,
    enqueue_harvested_boundary_stats,
    enqueue_lost_boundary_stats,
)
from georiva.core import retention
from georiva.core.extent_recalculation import item_moved, moves_asked_once
from georiva.core.grids import settle_items
from georiva.core.machine_plane.data_versions import publish_drawn_assets
from georiva.core.selection import as_dict, split_field_key
from georiva.core.storage.asset_location import remote_q, store_q
from georiva.ingestion.domain_signals import items_published
from georiva.sources.fetch_run_spine import RunResult, RunStopped, run_tracked

from . import drops, runs
from .asset_hosts import AssetHostAllowlist, PinnedBuckets, chunk_place
from .materialize import enqueue_due as enqueue_materialization
from .survey import store_fields, store_media_type
from .upstream import (
    UpstreamAsset,
    UpstreamCatalogClient,
    UpstreamItem,
    UpstreamUnreachable,
    Window,
    collection_named,
    in_window,
)

logger = logging.getLogger(__name__)

#: What a harvested asset is taken to be when the Upstream does not say (wave 1 is COGs).
COG_MEDIA_TYPE = "image/tiff; application=geotiff; profile=cloud-optimized"

#: What a Store asset is taken to be when the collection gives its store no media type.
STORE_MEDIA_TYPE = "application/vnd+zarr"

#: `Asset.media_type`'s column width.
MAX_MEDIA_TYPE_LENGTH = 100

#: `Asset.checksum`'s column width. A longer upstream checksum is left out, not cut short.
MAX_CHECKSUM_LENGTH = 64

#: Where a harvested asset keeps its upstream item's `updated`, in `extra_fields`:
#: what the next harvest compares to tell whether the item changed (ADR 0042 §6).
UPSTREAM_UPDATED = "upstream_updated"

#: Where it keeps the key of the upstream asset it was indexed from: a Variable now read from
#: another is re-synced, though its item did not change (#1077). A Store asset names its array itself.
UPSTREAM_KEY = "upstream_asset_key"

#: Rows removed, or whose CRS is corrected, per statement when there are many at once.
REMOVAL_BATCH = 500

#: What an Item says of its CRS when nothing was said: the column's default.
UNREAD_CRS = "EPSG:4326"

#: A harvest's stages, in order, as its run shows them (ADR 0031 §10).
CHECKING = "Checking upstream"
LISTING = "Listing window"
INDEXING = "Indexing items"
REMOVING = "Removing gone"
#: How often, in seconds, the loop over a window's items asks whether it was cancelled: most
#: items are unchanged and cost no query, so asking at each would be most of a harvest's work.
CANCEL_ASKED_EVERY = 2

#: A store harvest's last stage: which of its runs the store holds whole.
RECORDING = "Recording runs"


@dataclass
class HarvestResult(RunResult):
    """What one harvest came to. Counts are in assets."""

    indexed: int = 0
    updated: int = 0
    removed: int = 0
    rejected: int = 0

    def counters(self) -> dict[str, int]:
        return {
            "harvest_indexed": self.indexed,
            "harvest_updated": self.updated,
            "harvest_removed": self.removed,
            "harvest_rejected": self.rejected,
        }

    def to_dict(self) -> dict:
        return {
            "status": self.status,
            "indexed": self.indexed,
            "updated": self.updated,
            "removed": self.removed,
            "rejected": self.rejected,
            "errors": self.errors,
            "duration_seconds": self.duration_seconds,
        }


def harvest(
    feed, *, upstream: UpstreamCatalogClient | None = None, resumed_from=None, recheck: bool = False
) -> HarvestResult:
    """
    Harvest `feed`'s window of its Upstream, as one `FetchRun`.

    `upstream` is the Upstream catalog client; the feed's own when not given.
    `resumed_from` is the run this one retries: a harvest's plan is its window,
    so a retry harvests the same window again (ADR 0042 §5). `recheck` asks a
    store about every run in the window, closed ones too: how a step gone from
    a closed run is found, and the run reopened.

    An Upstream that cannot be read ends the run FAILED and due its retry, with
    no item or asset written, rewritten or removed: the whole window is listed
    before any row is touched, so an outage never reads as "everything was
    deleted". The feed's own Collection is its setup, not the Upstream's
    content, and is there from the first run however that run ends.

    At most one harvest of a feed runs at a time: while another is running,
    `FeedAlreadyRunning` is raised and nothing is harvested. Closing a run
    counts rows, and must not count those another harvest has yet to commit (#683).
    """
    upstream = upstream or feed.upstream_client()
    collection = feed.ensure_collection()
    result = HarvestResult()

    published = _Published(collection)

    def walk(fetch_run):
        try:
            with moves_asked_once():
                _index_window(feed, collection, upstream, result, published, recheck=recheck)
        except Exception:
            # Failed or cancelled. The next harvest finds what this one wrote current, and would not announce it. One
            # whose worker is stopping has no time to: the derivations sweep finds what the products are missing.
            published.announce()
            published.tell_titiler()
            raise

    return run_tracked(
        walk,
        result=result,
        data_feed=feed,
        collection=collection,
        resumed_from=resumed_from,
        exclusive=feed.runs_one_at_a_time,
        logger=logger,
    )


class _Published:
    """What one harvest wrote, told to those who read it, however the harvest ends.

    The Items whose assets it created or re-synced are announced once (``items_published``): the products reading
    the collection run on them (ADR 0066 §9). And the tile server is told of its Variables' assets: a re-sync
    rewrites them without saving a row (ADR 0043 §3, #1080)."""

    def __init__(self, collection):
        self.collection = collection
        self._item_pks: set[int] = set()
        #: The Variables whose assets may have been rewritten since the tile server was last told.
        self.variables: tuple = ()

    def tell_titiler(self) -> None:
        variables, self.variables = self.variables, ()
        for variable in variables:
            publish_drawn_assets(variable)

    def note(self, item_pk: int) -> None:
        self._item_pks.add(item_pk)

    def announce(self) -> None:
        """Send what was noted and not announced yet, as the writes commit. Never the harvest's failure."""
        from georiva.core.models import Item

        noted, self._item_pks = self._item_pks, set()
        if not noted:
            return
        try:
            items = list(Item.objects.filter(pk__in=noted).order_by("time", "pk"))
            announcing = partial(items_published.send, sender=None, collection=self.collection, items=items)
            transaction.on_commit(announcing, robust=True)
        except Exception:
            logger.exception("What was harvested into %s could not be announced", self.collection.pk)


def _index_window(
    feed, collection, upstream, result: HarvestResult, published: _Published, *, recheck: bool = False
) -> None:
    progress = result.progress
    progress.expect(CHECKING, LISTING, INDEXING, REMOVING, *([RECORDING] if feed.is_store else []))
    progress.phase(CHECKING)
    if feed.upstream_refusal:
        # A re-check found the Upstream no longer usable; its rows stand until one finds it usable again.
        raise RunStopped(f"upstream refused — {feed.upstream_refusal} Re-check the upstream once that is resolved.")
    allowlist = AssetHostAllowlist(
        feed.allowed_asset_hosts,
        allow_http=feed.allow_http,
        resolve=upstream.resolve_host,
    )
    if feed.is_store and feed.store_href:
        # The store's own address is judged as its assets will be, before anything opens it (ADR 0042 §9).
        refusal = allowlist.refusal(feed.store_href)
        if refusal:
            logger.warning("Harvest %s: store address %s refused — %s", feed.name, feed.store_href, refusal)
            raise RunStopped(f"store address refused — {refusal}")
        # So is each web place its data is pinned in: whoever reads there resolves the host anew (#828).
        for place in feed.web_places:
            judged = AssetHostAllowlist([chunk_place(place).host], allow_http=False, resolve=upstream.resolve_host)
            if why := judged.refusal(place):
                logger.warning("Harvest %s: data place %s refused — %s", feed.name, place, why)
                raise RunStopped(f"data place refused — {why}")
    reach = _Reach.of(feed)
    # Read before the mapping is, and recorded once this harvest is through: a change made meanwhile stays due.
    mapping_rows = list(feed.variable_mappings.all())
    as_harvested = {row.pk: row.read_from for row in mapping_rows}
    recheck = recheck or any(row.recheck_due for row in mapping_rows)
    by_array = feed.mapped_variables(collection)
    # A store collection's vector Variables are indexed beside the arrays they are computed from (ADR 0048).
    vectors = _vectors(collection, by_array) if reach.is_store else {}
    variables = {**by_array, **vectors}
    mapped = {variable.pk for variable in variables.values()}
    # The closed runs every mapped Variable holds whole are not asked about again
    # — unless a row still names a store address the feed has since left, or a Variable's
    # mapping has changed since the window was last harvested whole (#1077).
    whole_window = recheck or not reach.is_store or _points_elsewhere(feed, collection, reach, vectors)
    now = timezone.now()
    by_age = retention.Kept(collection, now)
    # Whole for this feed's own Variables, whoever closed them: only such a run replaces an older one (#817).
    whole = runs.settled_runs(collection, mapped, reach.runs_q(), by_age) if reach.is_store else set()
    kept = retention.Kept(collection, now, among=whole, replaced=drops.replaced_before(feed, collection, by_age.since))
    settled = set() if whole_window else whole
    # Nor is a run whose every step is past, where past steps are not kept: nothing of it would be indexed.
    ended = drops.ended_runs(feed, collection, now)
    unasked = settled if whole_window or by_age.since is None else settled | ended
    asked_since = _asked_since(feed, collection, reach, kept)
    progress.phase(LISTING)
    described, undescribed = _description(feed, upstream)
    try:
        if feed.is_store and described is None and undescribed:
            # The catalog was not reached: it was never asked what the store is (#685).
            raise RunStopped(f"source unavailable — {undescribed}")
        listed, expected, reaches, declared = _listed(
            feed, upstream, described, reach.window, list(by_array), unasked, asked_since
        )
    except UpstreamUnreachable as unreachable:
        raise RunStopped(f"source unavailable — {unreachable}") from unreachable
    # An empty window is believed only of a collection something vouched for.
    # Undescribed and unlisted, it may as well be gone, and the Mirror would
    # take that for "everything was deleted" (ADR 0042 §6).
    if described is None and not listed:
        raise RunStopped(
            f"source unavailable — upstream neither describes collection {feed.upstream_collection_id!r} "
            f"nor lists an item of it ({undescribed})"
        )

    if described is not None:
        _describe(collection, described, feed)
        _keep_own_id(feed, described)
    _fill_horizon(collection, set(reaches.values()))

    # What the store declares of each array's time statistic is compared with
    # its Variable's, and only logged where they disagree: the Variable's
    # declaration is the one that decides which steps it has (ADR 0051).
    for path, variable in by_array.items():
        variable.agrees_with(declared.get(path), source=f"array {path!r} of the store harvest {feed.name!r} reads")
    _keep_declared(feed, by_array, declared)

    # The Upstream is asked for the window and is not trusted to have kept to it.
    # Each asset is located before anything looks at it: the href that is judged,
    # compared and stored is the one a reader will open (ADR 0042 §9).
    pins = PinnedBuckets(feed.pinned_buckets)
    items = [_with_vectors(_located(item, pins), vectors) for item in listed if reach.covers(item)]
    indexed = _Index(collection, reach)
    jurisdiction = _Jurisdiction(feed, collection, reach)
    # Boundary statistics follow each Remote COG this run creates or re-syncs,
    # enqueued as it commits (#639): only what the run writes, so only what is
    # in the window, never the Upstream's depth; an unchanged asset is not
    # written and not enqueued again; and a run that stops part-way has still
    # enqueued what it wrote, which a retry would find current. Each enqueue
    # claims its asset, so the recovery below does not take a run still queued
    # for a lost one. A Store asset has no file to compute them from (ADR 0044),
    # and a Variable whose area map is off has none computed (ADR 0065).
    # Nothing renders from them.
    backfill = not reach.is_store and computes_on_arrival(collection)
    # What the Upstream still has: the times of its items — each a run, where it
    # has runs, and a valid time — and the places, a time and a Variable, its
    # mapped assets fill.
    upstream_times, upstream_places = set(), set()
    # The places in the Jurisdiction this run has already compared with the Upstream.
    judged = set()

    def counted():
        progress.count("indexed", result.indexed)
        progress.count("updated", result.updated)
        progress.count("rejected", result.rejected)

    def refused(key, asset, item) -> bool:
        refusal = allowlist.refusal(asset.href)
        if refusal:
            result.rejected += 1
            logger.warning("Harvest %s: rejected asset %r of item %s — %s", feed.name, key, item.id, refusal)
        return bool(refusal)

    published.variables = tuple(variables.values())
    progress.phase(INDEXING, total=len(items))
    counted()
    for item in items:
        if result.cancel_asked(within=CANCEL_ASKED_EVERY):
            break
        progress.advance()
        counted()
        at = (item.reference_time, item.datetime)
        upstream_times.add(at)
        admitted = []
        for key, variable in variables.items():
            asset = item.assets.get(key)
            # A statistic has no lead-0 step (ADR 0051), and nor has a vector over one: what the store
            # holds there gets no row, and a row written there before is the Mirror's to remove.
            parts = [variables[key.u], variables[key.v]] if isinstance(key, VectorKey) else []
            if asset is None or not all(v.has_step(item.reference_time, item.datetime) for v in (variable, *parts)):
                continue
            place = (*at, variable.pk)
            upstream_places.add(place)

            mine = jurisdiction.assets.get(place)
            if kept.drops(*at):
                # Not indexed, and what is here of it is removed below, once the runs are brought up to date.
                continue
            if mine is not None:
                # In the Jurisdiction: re-synced when the item changed upstream, else not written.
                # Of two upstream items at one time, the first listed speaks for the place.
                if place in judged:
                    continue
                judged.add(place)
                jurisdiction.compare_crs(mine, item)
                if mine.is_current(item, asset, key, store=reach.is_store) or refused(key, asset, item):
                    continue
                rewritten = jurisdiction.resync(mine, asset, item, key)
                result.updated += rewritten
                if rewritten:
                    published.note(mine.item_pk)
                if rewritten and backfill and variable.has_area_map:
                    enqueue_harvested_boundary_stats(mine.pk)
            elif kept.dropped(*at):
                # Of a run a newer one replaced, which is open again: what is left stays, what went stays away.
                continue
            elif not indexed.has_asset(at, variable) and not refused(key, asset, item):
                admitted.append((key, variable, asset))

        # An item none of whose assets we index is not indexed either.
        if not admitted:
            continue

        with transaction.atomic():
            row, created = indexed.item_for(item, feed)
            for key, variable, asset in admitted:
                created_pk = _create_asset(row, variable, asset, item, key, feed, reach.format)
                if created_pk is not None:
                    result.indexed += 1
                    published.note(row.pk)
                    if backfill and variable.has_area_map:
                        enqueue_harvested_boundary_stats(created_pk)
                indexed.note_asset(at, variable)
            if created:
                # With the item, not after the loop: a run that dies later leaves the item, and no
                # other run writes it again (#1077).
                collection.widen_extent(row.time, row.time, row.bounds)

    jurisdiction.correct_crs()
    # Before any run is closed, which runs the products made per run.
    published.announce()

    counted()

    # Cancelled: what was indexed stays, and nothing is withdrawn, for a listing read in
    # part says nothing of what is gone.
    result.stop_if_cancelled()

    # Last, and only here: the window was listed whole and indexed (ADR 0042 §6).
    progress.phase(REMOVING)
    drops.strike_held(collection)
    result.removed += jurisdiction.remove_gone(upstream_times, upstream_places, mapped, unasked, asked_since)

    found = runs.Judged(set(), set())
    if reach.is_store:
        progress.phase(RECORDING)
        fixed = feed.fixed_fields()
        for _steps, by_array in expected.values():
            by_array.update(_fixed_steps(by_array, fixed))
            by_array.update(_vector_steps(by_array, vectors, variables))
        expected = {
            run: runs.Expected(
                steps,
                {
                    variables[path].pk: variables[path].expected_leads(leads)
                    for path, leads in by_array.items()
                    if path in variables
                },
            )
            for run, (steps, by_array) in expected.items()
            if reach.covers_run(run)
        }
        over = {run: _ends(run, reaches, listed) for run in expected}
        over = {run: end for run, end in over.items() if kept.is_past(end)}
        drops.note_ends(feed, collection, over)
        # One asked about with a step to come, or in a collection that keeps past steps now, is as any other run.
        drops.clear_ends(feed, collection, (ended & expected.keys()) - over.keys())
        ended = (ended - expected.keys()) | over.keys()
        found = runs.keep_runs(
            collection, mapped, reach.runs_q(), expected=expected, settled=settled, ended=ended, kept=kept
        )
        if reach.rolls:
            runs.forget_aged_out(collection, reach.window[0])
        drops.note_ends(
            feed, collection, {run: end for run, end in runs.last_steps(found.over).items() if run not in ended}
        )

    # After the runs are brought up to date: an older run goes once a newer one is complete (#817).
    if not result.cancel_asked():
        result.removed += _drop_what_is_not_kept(collection, jurisdiction, now, found)

    published.tell_titiler()

    _keep_harvested_as(as_harvested)

    # The window the feed keeps local goes to the ingestion queue, as the run's
    # writes commit (ADR 0042 §8): what is already local, and what has left the
    # Jurisdiction, is no longer Remote and not sent. Bookkeeping of the run's,
    # never its failure.
    try:
        enqueue_materialization(feed, collection)
    except Exception:
        logger.exception("Harvest %s: its local window could not be sent to be fetched", feed.name)

    # A run lost since an earlier harvest enqueued it is enqueued again, however
    # old its item: the sweep reaches back only days, and an archive is older
    # (#716). Only the Jurisdiction's, in the window — what this feed governs.
    # Last, and never the harvest's failure: it is bookkeeping.
    if backfill:
        try:
            enqueue_lost_boundary_stats(collection, jurisdiction.judged_rows(), window=reach.window)
        except Exception:
            logger.exception("Harvest %s: lost boundary statistics could not be re-enqueued", feed.name)


def _asked_since(feed, collection, reach: _Reach, kept):
    """The run whose older ones the store is not asked about, for the collection's
    settings drop them; `None` when they drop no run. One a newer run replaced,
    and that is open again now, is asked about while this feed has rows of it."""
    if kept.replaced_before is None:
        return None
    left = _feed_rows(feed).filter(reach.judged_q("item__"), item__collection=collection)
    left = left.filter(item__reference_time__lt=kept.replaced_before)
    if kept.latest_run is not None:
        left = left.filter(item__reference_time__gte=kept.latest_run)
    oldest = left.aggregate(oldest=Min("item__reference_time"))["oldest"]
    return oldest or kept.replaced_before


def _ends(run, reaches: dict, listed: list):
    """The valid time of the last step of `run` the store expects or holds."""
    held = (item.datetime for item in listed if item.reference_time == run)
    return max([run + reaches.get(run, timedelta(0)), *held])


def _drop_what_is_not_kept(collection, jurisdiction: _Jurisdiction, now, found: runs.Judged) -> int:
    """Remove what the collection's forecast settings do not keep, of what this
    harvest may remove (ADR 0042 §14). Returns how many assets went.

    `found` says which runs this harvest found whole for its own Variables: only
    such a one replaces an older run's rows, whoever closed it. The settings are read again, so one
    ticked back while the harvest ran is heeded."""
    collection.refresh_from_db(fields=["is_forecast", "is_active", "retain_past_forecasts", "retain_latest_run_only"])
    kept = retention.Kept(collection, now, among=found.whole)
    removed = jurisdiction.remove_not_kept(kept)
    if kept.latest_run is not None:
        runs.forget_aged_out(collection, kept.latest_run)
    runs.settle_over(collection, found)
    return removed


def _keep_harvested_as(as_harvested: dict) -> None:
    """Keep on each mapping row what it said when this harvest, now through, began: no re-check of it is due."""
    from georiva.harvest.models import VariableMapping

    for pk, said in as_harvested.items():
        VariableMapping.objects.filter(pk=pk).exclude(harvested_as=said).update(harvested_as=said)


def _points_elsewhere(feed, collection, reach: _Reach, vectors: dict) -> bool:
    """Whether a Store asset the Mirror judges — the feed's, in its window —
    names a store other than the one the feed names now: a confirmed new
    address the window has not yet been re-synced to, closed runs included.
    Or names an array though its Variable is one of `vectors`, which was once
    mapped to it and is computed from two others (#1077).
    A row outside the window is never re-synced, so it is not asked about."""
    from georiva.core.models import Asset

    return (
        Asset.objects.filter(store_q(), reach.judged_q("item__"), harvested_by_id=feed.pk, item__collection=collection)
        .filter(~Q(href=feed.store_href) | (Q(variable__in=vectors.values()) & ~Q(store_array="")))
        .exists()
    )


def _description(feed, upstream):
    """The Upstream's own description of the feed's collection, and when it has
    none to give, why: `(described, None)` or `(None, why)`.

    Describing is best effort. A catalog may list a collection's items soundly
    while its collection pages do not answer, and its items are what a harvest
    is for. A catalog that does answer and has no such collection is believed.
    """
    try:
        described = collection_named(upstream.list_collections(), feed.upstream_collection_id, feed.store_href)
    except UpstreamUnreachable as unreachable:
        logger.warning("Harvest %s: the upstream collection could not be described — %s", feed.name, unreachable)
        return None, str(unreachable)
    if described is None:
        raise RunStopped(f"source unavailable — upstream has no collection {feed.upstream_collection_id!r}")
    return described, None


def _keep_own_id(feed, described) -> None:
    """Hold the feed's collection by the id it now has, where the one the feed
    has came to be shared: the other could be all that is left of that id one
    day, and would be taken for it (#1077). An id with no other is left alone,
    whatever else the catalog calls the collection."""
    longer = len(described.id) > len(feed.upstream_collection_id)
    if not longer or len(described.id) > feed._meta.get_field("upstream_collection_id").max_length:
        return
    logger.info("Harvest %s: %r is now %r upstream", feed.name, feed.upstream_collection_id, described.id)
    feed.upstream_collection_id = described.id
    type(feed).objects.filter(pk=feed.pk).update(upstream_collection_id=described.id)


def _keep_declared(feed, by_array, declared) -> None:
    """Keep what the store said of each array it was asked about on its mapping,
    so the admin can show where it disagrees with the Variable (ADR 0062). An
    array the store was not asked about, or said nothing of, keeps what it had."""
    from georiva.harvest.models import VariableMapping

    for key, said in declared.items():
        variable = by_array.get(key)
        if variable is None:
            continue
        kept = {"statistic": said.statistic, "window": said.window}
        VariableMapping.objects.filter(feed=feed, variable=variable).exclude(store_declared=kept).update(
            store_declared=kept
        )


def _listed(
    feed,
    upstream,
    described,
    window: Window,
    mapped: list[str],
    settled: set = frozenset(),
    asked_since=None,
) -> tuple[list[UpstreamItem], dict, dict, dict]:
    """What the Upstream has in `window`, as items with their assets, how
    many steps a store expects of each run it holds a step of, how far ahead
    those runs reach, and what each
    of its arrays declares of its time statistic: the one place a harvest asks
    which shape its Upstream is (ADR 0044 §1).

    A store has no items. It is asked which steps it holds for the mapped
    arrays, of every run but the `settled` ones and those before `asked_since`, and each Held step is an item:
    at its valid time, of its run where the store has runs, with a Store asset
    — the store's address, the array's path and its Selection (#830) — for each
    mapped field held there. A
    step that is in the store's coordinates and not held is not in the answer,
    and gets no row (§6).
    """
    if not feed.is_store:
        return list(upstream.list_items(feed.upstream_collection_id, window)), {}, {}, {}

    # Which of an array's axes is its run, its step or its time is the
    # collection's to say, so a store whose collection is not described cannot be listed.
    if described is None or described.cube is None:
        raise RunStopped(
            f"source unavailable — upstream does not describe the data store of collection "
            f"{feed.upstream_collection_id!r}"
        )
    if not feed.store_href:
        raise RunStopped("source unavailable — the feed names no upstream store to read")
    fields = store_fields(described.cube, mapped)
    missing = sorted(set(mapped) - {field.key for field in fields})
    if missing:
        # Believed, this would read as "every step of it was deleted". An array
        # that is truly gone is the operator's to unmap.
        raise RunStopped(
            f"source unavailable — upstream no longer describes as a map: {', '.join(repr(path) for path in missing)}"
        )
    # Only where every array has runs: of one that has none, the window is on valid time.
    if asked_since is not None and all("run" in field.axes for field in fields):
        window = (asked_since if window[0] is None else max(window[0], asked_since), window[1])
    held = (
        list(
            upstream.list_held_steps(
                feed.store_href,
                fields,
                window,
                skip_runs=frozenset(settled),
                allow_http=feed.allow_http,
                web_places=feed.web_places,
            )
        )
        if fields
        else []
    )
    media_type = store_media_type(described)
    if not media_type or len(media_type) > MAX_MEDIA_TYPE_LENGTH:
        # One too long for its column is left out, not cut short, like a checksum.
        media_type = STORE_MEDIA_TYPE
    # Each run: the steps the store expects of it, and of each array it holds a step of.
    expected: dict = {}
    declared: dict = {}
    for step in held:
        declared.update(step.declared)
        if step.reference_time and step.run_steps:
            _steps, by_array = expected.setdefault(step.reference_time, (step.run_steps, {}))
            by_array.update(step.array_steps)
    items = [
        UpstreamItem(
            id="/".join(f"{when:%Y%m%dT%H%M%S}" for when in (step.reference_time, step.time) if when),
            datetime=step.time,
            reference_time=step.reference_time,
            bbox=described.bbox,
            assets={
                key: UpstreamAsset(href=feed.store_href, media_type=media_type, array=path, selection=selection)
                for key in sorted(step.arrays)
                for path, selection in [split_field_key(key)]
            },
        )
        for step in held
    ]
    reaches = {step.reference_time: step.run_reach for step in held if step.run_reach is not None}
    return items, expected, reaches, declared


@dataclass(frozen=True)
class VectorKey:
    """Where a vector Variable stands among a harvest's asset keys: it is no
    array of the store, so no path can be mistaken for it (ADR 0048)."""

    variable_pk: int
    u: str
    v: str


def _vectors(collection, by_array: dict) -> dict:
    """The collection's vector Variables whose u and v are both mapped arrays, by :class:`VectorKey`.

    One over an array the feed does not map is left out: its parts are not
    asked of the store, so it would read as gone at every step."""
    from georiva.core.models.variable import VECTOR_TRANSFORMS

    found = {}
    for variable in collection.variables.filter(transform_type__in=VECTOR_TRANSFORMS):
        vector = variable.vector_components
        if vector is None:
            continue
        if not vector.one_selection:
            logger.warning(
                "Harvest of %s: vector Variable %s is over %r and %r, which are read at different selections",
                collection.slug,
                variable.slug,
                vector.u,
                vector.v,
            )
            continue
        if vector.u not in by_array or vector.v not in by_array:
            logger.warning(
                "Harvest of %s: vector Variable %s is over %r and %r, which the feed does not both map",
                collection.slug,
                variable.slug,
                vector.u,
                vector.v,
            )
            continue
        found[VectorKey(variable.pk, vector.u, vector.v)] = variable
    return found


def _with_vectors(item: UpstreamItem, vectors: dict) -> UpstreamItem:
    """`item` with a Store asset for each vector whose u and v it holds: the
    store, and no array — its Variable names two (ADR 0048)."""
    added = {
        key: replace(item.assets[key.u], array="") for key in vectors if key.u in item.assets and key.v in item.assets
    }
    return replace(item, assets={**item.assets, **added}) if added else item


def _fixed_steps(by_array: dict, fixed: frozenset[str]) -> dict:
    """The step of a run each Fixed field is expected at: its first Held one
    only, the store's coordinates giving it the run's every lead time (#782)."""
    return {path: frozenset({min(steps)}) for path, steps in by_array.items() if path in fixed and steps}


def _vector_steps(by_array: dict, vectors: dict, variables: dict) -> dict:
    """The steps of a run each vector is expected at: those both its parts are,
    each by its own time statistic, whatever the vector's is (ADR 0048 §6, #1077)."""
    return {
        key: variables[key.u].expected_leads(by_array[key.u]) & variables[key.v].expected_leads(by_array[key.v])
        for key in vectors
        if key.u in by_array and key.v in by_array
    }


@dataclass(frozen=True)
class _Reach:
    """What one harvest reads and judges: the kind of asset its feed writes,
    and the feed's window as it stood when the harvest began — a Rolling
    window moves, and one harvest must list and judge by the same one."""

    window: Window
    format: str
    #: Whether rows carry a run: a store's may, and a COG harvest's never do.
    is_store: bool = False
    #: Whether the window rolls: then what has aged out of it is the Mirror's too (ADR 0044 §7).
    rolls: bool = False

    @classmethod
    def of(cls, feed) -> _Reach:
        from georiva.core.models import Asset

        return cls(
            window=feed.window,
            format=Asset.Format.ZARR if feed.is_store else Asset.Format.COG,
            is_store=feed.is_store,
            rolls=bool(feed.is_store and feed.rolling_window_days),
        )

    def covers(self, item: UpstreamItem) -> bool:
        """Whether an upstream item is in the window: by its run's time where it
        has a run, so a run inside keeps every step however far ahead."""
        return item.datetime is not None and self.covers_step(item.reference_time, item.datetime)

    def covers_run(self, run) -> bool:
        return self.covers_step(run, run)

    def covers_step(self, run, when) -> bool:
        return in_window(run or when, self.window)

    def has_left(self, run) -> bool:
        """Whether a Rolling window has left `run` behind."""
        return self.rolls and run < self.window[0]

    def runs_q(self) -> Q:
        """The runs in the window, by `reference_time`."""
        return _window_q(self.window, "reference_time")

    def written_q(self, prefix: str = "") -> Q:
        """The item rows a harvest of this kind could have written, at any time."""
        return Q() if self.is_store else Q(**{f"{prefix}reference_time__isnull": True})

    def judged_q(self, prefix: str = "") -> Q:
        """The item rows the Mirror judges: those in the window and, under a
        Rolling window, those that were in it once and have aged out."""
        start, end = self.window
        window = (None if self.rolls else start, end)
        on_time = Q(**{f"{prefix}reference_time__isnull": True}) & _window_q(window, f"{prefix}time")
        if not self.is_store:
            return on_time
        on_run = Q(**{f"{prefix}reference_time__isnull": False}) & _window_q(window, f"{prefix}reference_time")
        return on_time | on_run


def _located(item: UpstreamItem, pins: PinnedBuckets) -> UpstreamItem:
    """`item` with every asset's href as it may be stored here."""
    return replace(
        item,
        assets={key: replace(asset, href=pins.locate(asset.href)) for key, asset in item.assets.items()},
    )


class _Index:
    """What the collection already holds, read once: a second harvest of an
    unchanged window asks the database nothing per item."""

    def __init__(self, collection, reach: _Reach):
        from georiva.core.models import Asset

        self.collection = collection
        self.reach = reach
        # An item of COGs is an observation at a valid time: no reference time.
        self._assets = set(
            Asset.objects.filter(
                reach.written_q("item__"), item__collection=collection, format=reach.format
            ).values_list("item__reference_time", "item__time", "variable_id")
        )

    def has_asset(self, at, variable) -> bool:
        """Whether an asset for `variable` is already there at `at` — a run, or
        none, and a valid time. A harvested one, a Materialized one, or one that
        was never ours: none is created over; only one in the Mirror's
        Jurisdiction is ever written again."""
        return (*at, variable.pk) in self._assets

    def note_asset(self, at, variable) -> None:
        """Two upstream items at one time share an item row here; the first to
        bring a Variable's asset has it."""
        self._assets.add((*at, variable.pk))

    def item_for(self, item: UpstreamItem, feed):
        """The item row at this upstream item's time, created with the feed's
        Provenance if the collection has none there yet. Returns `(row, created)`."""
        from georiva.core.models import Item

        row, created = Item.objects.get_or_create(
            collection=self.collection,
            time=item.datetime,
            reference_time=item.reference_time,
            defaults={
                "bounds": item.bbox,
                "geometry": item.geometry,
                "harvested_by": feed,
                # Empty where the Upstream does not say: nobody has read the file. A store's field is read
                # in longitude and latitude, the default.
                **({} if self.reach.is_store else {"crs": item.crs}),
            },
        )
        return row, created


@dataclass
class _Mine:
    """One asset in the Jurisdiction, as it stood when the harvest began."""

    pk: int
    extra_fields: dict
    href: str = ""
    store_array: str = ""
    store_selection: dict | None = None
    item_pk: int | None = None
    item_crs: str = ""

    def is_current(self, item: UpstreamItem, asset: UpstreamAsset, key, *, store: bool = False) -> bool:
        """Whether this asset was last written from the item's asset under `key`,
        as the item's `updated` has it now. An Upstream that changes an item and
        not its `updated` is not re-synced (ADR 0042, consequences); a Variable
        mapped to another key since is (#1077).

        An asset indexed before its key was kept is current while its href is the
        one listed. Where links are signed anew at each listing it is not: it is
        rewritten once, which keeps its key, and then compared by that.

        A step of a store has no `updated`. Its Store asset says where the
        store is and which array it means — a vector one, none (ADR 0048) — at
        which Selection (#830), and is current while all of it still holds: a store the feed now names at another
        address is followed there."""
        if store or asset.array:
            mine = (self.href, self.store_array, self.store_selection or {})
            return mine == (asset.href, asset.array, as_dict(asset.selection))
        if UPSTREAM_KEY in self.extra_fields:
            same_asset = self.extra_fields[UPSTREAM_KEY] == key
        else:
            same_asset = self.href == asset.href
        return same_asset and self.extra_fields.get(UPSTREAM_UPDATED) == _updated_stamp(item)


def _feed_rows(feed):
    """The assets in the Jurisdiction of `feed`, of any time: its own, and still Remote (ADR 0042 §7)."""
    from georiva.core.models import Asset

    return Asset.objects.filter(remote_q(), harvested_by_id=feed.pk)


class _Jurisdiction:
    """The feed's Jurisdiction within its window: the assets its Mirror may
    rewrite or remove (ADR 0042 §7).

    Mine, and still Remote — both, always. The two conditions pick the rows
    read here, once, and are applied again when a row is written: a rewrite is
    one guarded statement, and a removal locks the rows that still pass before
    deleting them. A row Materialized since the read is no longer the Mirror's.
    """

    def __init__(self, feed, collection, reach: _Reach):
        self.feed = feed
        self.collection = collection
        self.reach = reach
        #: By place: the asset's run, or none, its valid time and its Variable's pk.
        self.assets = {
            (run, when, variable_pk): _Mine(pk, extra_fields, href, store_array, store_selection, item_pk, item_crs)
            for pk, run, when, variable_pk, extra_fields, href, store_array, store_selection, item_pk, item_crs in (
                self.judged_rows().values_list(
                    "pk",
                    "item__reference_time",
                    "item__time",
                    "variable_id",
                    "extra_fields",
                    "href",
                    "store_array",
                    "store_selection",
                    "item_id",
                    "item__crs",
                )
            )
        }
        #: The Items whose CRS was compared with the Upstream's, and those to correct,
        #: by the CRS recorded and the one to record.
        self._crs_compared: set[int] = set()
        self._crs_to_correct: dict[tuple[str, str], list[int]] = {}

    def judged_rows(self):
        """The Jurisdiction's rows the Mirror judges: mine, still Remote, of the
        harvest's kind, in this collection and in the window."""
        return self._rows().filter(
            self.reach.judged_q("item__"), item__collection=self.collection, format=self.reach.format
        )

    def _rows(self):
        """Mine, and still Remote: the test every read, rewrite and delete goes through."""
        return _feed_rows(self.feed)

    def resync(self, mine: _Mine, asset, item: UpstreamItem, key) -> int:
        """Rewrite one asset from what the Upstream now says of it. Returns how
        many rows that rewrote: 1, or 0 when it left the Jurisdiction meanwhile.
        Of `extra_fields` only the keys a harvest owns are rewritten: what another
        hand put there since `mine` was read stays."""
        from .extra_fields import rewritten

        lifted = _lifted(asset, item, key)
        lifted["extra_fields"] = rewritten(drop=_LIFTED_EXTRA, put=lifted["extra_fields"])
        count = self._rows().filter(pk=mine.pk).update(**lifted, modified=timezone.now())
        if count:
            self._replace_placement(mine, item)
        return count

    def compare_crs(self, mine: _Mine, item: UpstreamItem) -> None:
        """Note the Item of an asset, changed upstream or not, whose recorded CRS is not the one the Upstream
        states (#1074): one indexed before a CRS was read says the column's default, and an unchanged one is
        never re-synced. Where the Upstream states none, that default is nobody's word and is taken back;
        any other CRS was stated once, and stands. Of the items at one time, the first listed speaks.

        A step of a store is read in longitude and latitude, as its Item says."""
        if self.reach.is_store or mine.item_pk in self._crs_compared:
            return
        self._crs_compared.add(mine.item_pk)
        if mine.item_crs != item.crs and (item.crs or mine.item_crs == UNREAD_CRS):
            self._crs_to_correct.setdefault((mine.item_crs, item.crs), []).append(mine.item_pk)

    def correct_crs(self) -> None:
        """Record what :meth:`compare_crs` noted: on this feed's Items only, and only where no asset is a
        raster written here, for its CRS was read from the file. No Asset changes."""
        from georiva.core.models import Asset, Item

        for (recorded, stated), pks in self._crs_to_correct.items():
            for start in range(0, len(pks), REMOVAL_BATCH):
                correctable = Item.objects.filter(
                    ~Exists(Asset.objects.filter(~remote_q(), item=OuterRef("pk"))),
                    pk__in=pks[start : start + REMOVAL_BATCH],
                    crs=recorded,
                    harvested_by_id=self.feed.pk,
                    width__isnull=True,
                )
                with transaction.atomic():
                    # Asked again of the rows locked: a materialization records its asset with the Item locked.
                    locked = list(correctable.select_for_update(of=("self",)).values_list("pk", flat=True))
                    correctable.filter(pk__in=locked).update(crs=stated)

    def _replace_placement(self, mine: _Mine, item: UpstreamItem) -> None:
        """Give the Item of a re-synced asset the CRS and the area the Upstream now states, each if it
        states one, and widen the collection to hold it (#1074). Only this feed's Item, and only while it
        says no grid of a raster ingested here. What it holds of files copied here it goes on covering
        (``core.grids``)."""
        from georiva.core.models import Item

        with transaction.atomic():
            unread = Item.objects.filter(pk=mine.item_pk, harvested_by_id=self.feed.pk, width__isnull=True)
            row = unread.select_for_update(of=("self",)).first()
            if row is None:
                return
            was, changed = row.bounds, {}
            if item.crs and item.crs != row.crs:
                changed["crs"] = item.crs
            if item.bbox and item.bbox != row.bounds:
                changed |= {"bounds": item.bbox, "geometry": item.geometry}
            if not changed:
                return
            Item.objects.filter(pk=row.pk).update(**changed)
            settle_items([row.pk])
            if "bounds" not in changed:
                return
            row.refresh_from_db(fields=["bounds"])
            row.collection = self.collection
            self.collection.widen_extent(item.datetime, item.datetime, row.bounds)
            item_moved(row, was)

    def remove_gone(
        self, upstream_times: set, upstream_places: set, mapped: set, settled: set = frozenset(), asked_since=None
    ) -> int:
        """Remove the assets that are gone upstream, and then every item of this
        feed's in the window that is left with no asset of any kind. Returns how
        many assets went.

        An asset is gone when the Upstream has no item at its time, or has one
        that no longer carries the asset its (still `mapped`) Variable is
        indexed from. For a store that is a step no longer held, and — nothing
        being listed of a run outside the window — every step of a run that has
        aged out of a Rolling one. A `settled` run was not asked about, nor was
        one in the window before `asked_since`, and what they hold stands. Call
        it only with a window that was listed whole.
        """

        def gone(at, variable_pk) -> bool:
            if at[0] is not None and at[0] in settled:
                return False
            if at[0] is not None and asked_since is not None and at[0] < asked_since and self.reach.covers_step(*at):
                return False
            if variable_pk in mapped:
                return at not in upstream_times or (*at, variable_pk) not in upstream_places
            # A Variable no longer mapped is not asked about. Of items, the
            # Upstream still says whether its time is there; a store is asked
            # only about mapped arrays, so its row stays until its run ages out.
            return not self.reach.covers_step(*at) if self.reach.is_store else at not in upstream_times

        leaving = [(at, mine.pk) for (*at, variable_pk), mine in self.assets.items() if gone(tuple(at), variable_pk)]
        leaving.sort(key=lambda row: (row[0][1], row[1]))
        # What the Rolling window has left behind was not wrong: it is noted, for the window may be widened.
        aged_out = [pk for (run, _when), pk in leaving if run is not None and self.reach.has_left(run)]
        removed = self._remove(aged_out, noted=True) if aged_out else 0
        aged = set(aged_out)
        return removed + self._remove([pk for _at, pk in leaving if pk not in aged])

    def remove_not_kept(self, kept) -> int:
        """Remove the assets of Items `kept` (`retention.Kept`) does not keep, and the
        Items left empty. Returns how many assets went."""
        is_kept = kept.q("item__")
        if is_kept is None:
            return 0
        leaving = self.judged_rows().exclude(is_kept).order_by("item__time", "pk").values_list("pk", flat=True)
        return self._remove(list(leaving), noted=True, replaced_by=kept.latest_run)

    def _remove(self, pks: list[int], *, noted=False, replaced_by=None) -> int:
        """Remove those of `pks` still in the Jurisdiction, then every Item left empty. Those dropped by a
        rule, and not gone upstream, are `noted` as they go (`drops`): for the run `replaced_by`, if older.

        Give them by valid time. They go in batches, and a product asked between two of them tells a
        window that is being let go of by its first steps (`processing.products.forecast_windows`)."""
        from georiva.core.models import Asset

        removed = 0
        for start in range(0, len(pks), REMOVAL_BATCH):
            with transaction.atomic():
                # Locked as they are judged: a Materialize under way either lands
                # first and the row is no longer here, or waits and finds it gone.
                still_mine = list(
                    self._rows()
                    .filter(pk__in=pks[start : start + REMOVAL_BATCH])
                    .select_for_update(of=("self",))
                    .values_list("pk", flat=True)
                )
                leaving = Asset.objects.filter(pk__in=still_mine)
                if noted:
                    steps = leaving.values_list("item__reference_time", "item__time", "variable_id")
                    drops.note_steps(self.feed, self.collection, list(steps), replaced_by=replaced_by)
                _, by_model = leaving.delete()
            removed += by_model.get(Asset._meta.label, 0)

        self._remove_empty_items()
        return removed

    def _remove_empty_items(self) -> None:
        """An Item goes when it bears the feed's Provenance and no asset of any
        kind is left on it (ADR 0042 §7)."""
        from georiva.core.models import Asset, Item

        empty = Item.objects.filter(
            self.reach.judged_q(),
            ~Exists(Asset.objects.filter(item=OuterRef("pk"))),
            collection=self.collection,
            harvested_by_id=self.feed.pk,
        )
        with transaction.atomic():
            locked = list(empty.select_for_update(of=("self",)).values_list("pk", flat=True))
            # Emptiness is asked again by the delete itself, so an asset that
            # arrived while the items were being locked keeps its item.
            empty.filter(pk__in=locked).delete()


def _window_q(window, field: str) -> Q:
    start, end = window
    q = Q()
    if start is not None:
        q &= Q(**{f"{field}__gte": start})
    if end is not None:
        q &= Q(**{f"{field}__lte": end})
    return q


def _updated_stamp(item: UpstreamItem) -> str | None:
    return item.updated.astimezone(UTC).isoformat() if item.updated else None


#: The keys of `extra_fields` a harvest owns: on a re-sync, only these are rewritten.
_LIFTED_EXTRA = ("nodata", UPSTREAM_UPDATED, UPSTREAM_KEY)


def _lifted(asset, item: UpstreamItem, key) -> dict:
    """The fields of an `Asset` a harvest takes from the Upstream: written at
    creation, and written again on a re-sync — of `extra_fields`, only the keys
    in `_LIFTED_EXTRA`."""
    stats = asset.statistics
    # A Store asset says which array it is of itself, below; a vector's key is no upstream name.
    extra = {} if isinstance(key, VectorKey) or asset.array else {UPSTREAM_KEY: key}
    if asset.nodata is not None:
        extra["nodata"] = asset.nodata
    if item.updated is not None:
        extra[UPSTREAM_UPDATED] = _updated_stamp(item)
    return {
        "href": asset.href,
        "media_type": asset.media_type or COG_MEDIA_TYPE,
        # What a Store asset's slice is of; empty for any other (ADR 0044 §3).
        "store_array": asset.array,
        # Which value of each extra axis it is read at; empty for an array with none (#830).
        "store_selection": as_dict(asset.selection),
        "file_size": asset.file_size,
        "checksum": asset.checksum if len(asset.checksum) <= MAX_CHECKSUM_LENGTH else "",
        "bands": asset.bands or 1,
        # Lifted from upstream metadata or left null; nothing reads pixels (ADR 0042 §10).
        "stats_min": stats.minimum if stats else None,
        "stats_max": stats.maximum if stats else None,
        "stats_mean": stats.mean if stats else None,
        "stats_std": stats.stddev if stats else None,
        "extra_fields": extra,
    }


def _create_asset(row, variable, asset, item: UpstreamItem, key, feed, format: str) -> int | None:
    """Index one Remote asset — of a store, a Store asset — in `format`. Returns
    the pk of the row it created, or None when another asset took its place since
    the collection was read."""
    from georiva.core.models import Asset

    row_asset, created = Asset.objects.get_or_create(
        item=row,
        variable=variable,
        format=format,
        defaults={**_lifted(asset, item, key), "roles": [Asset.Role.DATA], "harvested_by": feed},
    )
    return row_asset.pk if created else None


def _describe(collection, described, feed) -> None:
    """Give a collection this feed created the Upstream's own title, description
    and extent, wherever it still holds the placeholder it was created with.
    Anything an operator has since written is theirs."""
    if collection.harvested_by_id != feed.pk:
        return
    changes = {}
    if described.title and collection.name == feed.upstream_collection_id[:200]:
        changes["name"] = described.title[:200]
    if described.description and not collection.description:
        changes["description"] = described.description
    if described.bbox and not collection.bounds:
        # Only into a row that still has none: another writer may have given it one since it was read.
        type(collection).objects.filter(pk=collection.pk, bounds__isnull=True).update(bounds=described.bbox)
        collection.refresh_from_db(fields=["bounds"])
    if changes:
        for name, value in changes.items():
            setattr(collection, name, value)
        collection.save(update_fields=list(changes))


def _fill_horizon(collection, reaches: set) -> None:
    """Give a forecast collection with no horizon the furthest lead time its
    runs are expected at, as the store lists them (#851): of `reaches`, the furthest of each
    run over every mapped array, held yet or not. One already set —
    by an earlier harvest or by hand — is left as it stands. In whole hours, a
    part of one counted as one: a run reaching 2h20 has a horizon of 3 (#1079)."""
    if not collection.is_forecast or collection.forecast_horizon_hours is not None:
        return
    if not reaches:
        return
    collection.forecast_horizon_hours = math.ceil(max(reaches) / timedelta(hours=1))
    collection.save(update_fields=["forecast_horizon_hours"])
