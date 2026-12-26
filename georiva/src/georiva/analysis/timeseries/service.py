"""

TimeseriesService — point and area time series, by Direct read (ADR 0058).

A series is read from each readable asset in the requested window through
``core.values``: a local COG from our assets bucket, a Remote asset (ADR 0042)
from upstream, both by range, in one reading session (ADR 0046 §12). There is
no index to consult and no build to wait for, so a series is always current.

Of several forecast runs' assets at one valid time, the newest run's is read,
unless the caller selects one run (``reference_time``): then that run's assets
only. :func:`selected_run` turns what was asked (an ISO time or ``latest``) into
the run's reference time, or says why it cannot.
A Variable of Upstream Store assets (ADR 0044), a vector one included (ADR 0048),
is read from its store: each step is one whole field decoded, two for a vector.
The store is one this process may have open already, if it was opened since the
newest of the assets was written.

A Collection on the Full Zarr route keeps a Timeseries store (ADR 0058,
``georiva.timeseries_store``). A point or area series is stitched: the steps
of runs the store has committed are read from it, every other step by Direct
read, and the newest run wins (or ``reference_time`` selects) across both. A
Collection without runs is stitched by calendar period: the periods its store
has committed from it, the current one (and any not yet written) by Direct
read. Only the Direct-read part counts toward the step cap. A store that is
unbuilt, behind or unreadable answers fewer runs, never an error: one that
fails while it is read is given up for the request, and every step is read
directly — under the step cap like any other Direct read.

A range over a cap is refused, unless the caller of a point series names a time
to stay ``around``: then the steps nearest it that fit are read (#1084).
"""

from __future__ import annotations

import logging
from bisect import bisect_left
from contextlib import contextmanager
from datetime import datetime
from typing import TYPE_CHECKING

import pandas as pd

if TYPE_CHECKING:
    from georiva.core.models import Variable

logger = logging.getLogger(__name__)


class RangeTooLarge(Exception):
    """Raised rather than read more timesteps than one request may. Its message
    is for the caller, and says how to narrow the request."""


class RemoteRangeTooLarge(RangeTooLarge):
    """Raised when a request spans more Remote assets than one request may read.

    Every Remote timestep is its own upstream read, made while the caller
    waits. The bound is ``GEORIVA_TIMESERIES_MAX_REMOTE_ASSETS``.
    """


class DirectRangeTooLarge(RangeTooLarge):
    """Raised when a request would read more local timesteps by Direct read than
    one request may (#902). Each is its own COG read, made while the caller
    waits. The bound is ``GEORIVA_TIMESERIES_MAX_DIRECT_ASSETS``, counted after
    the newest run wins.
    """


class UpstreamStoreRangeTooLarge(RangeTooLarge):
    """Raised when a request would read more steps of an Upstream store than one
    request may (#780). Each is a whole field fetched and decoded while the caller
    waits. The bound is ``GEORIVA_TIMESERIES_MAX_STORE_STEPS``, counted after the
    newest run wins.
    """


class Busy(Exception):
    """Raised rather than read one more series from an Upstream store while as many
    as may be, ``GEORIVA_TIMESERIES_MAX_CONCURRENT_STORE``, are being read. Its
    message is for the caller."""


class RunNotSelectable(Exception):
    """Raised when ``reference_time`` names no run the Collection can answer from.
    Its message is for the caller."""


#: How long a series read from an Upstream store may hold its slot, in seconds: as
#: long as the web server lets a request run. A slower one no longer counts.
STORE_HOLD_SECONDS = 300

#: The ``reference_time`` that asks for the Collection's newest closed run.
LATEST = "latest"


def selected_run(collection, asked: str) -> datetime:
    """The reference time of the run ``asked`` selects on ``collection``.

    ``asked`` is an ISO 8601 time naming one of the Collection's runs, or
    ``latest``: its newest *closed* run, the runs API's ``latest_complete``
    (ADR 0026) — an open or reopened run is not complete. A run is a reference
    time the Collection's items carry.

    Raises RunNotSelectable when the Collection has no runs, when the time names
    none of them, or when ``latest`` is asked before any run has closed.
    """
    from georiva.core.models import Item
    from georiva.core.utils import parse_time
    from georiva.ingestion.models import RunIngestion

    runs = Item.objects.filter(collection=collection, reference_time__isnull=False)
    if not runs.exists():
        raise RunNotSelectable(
            f"{collection.slug} has no forecast runs, so there is no run to select. Leave out reference_time."
        )
    if asked.strip().lower() == LATEST:
        latest = RunIngestion.latest_closed(collection)
        if latest is None:
            raise RunNotSelectable(
                f"{collection.slug} has no complete run yet. "
                "Name a run by its reference time, or leave out reference_time."
            )
        return latest.reference_time
    wanted = parse_time(asked.strip())
    if wanted is None:
        raise RunNotSelectable(f"Unparseable reference_time: {asked!r}. Expected an ISO 8601 time or 'latest'.")
    if not runs.filter(reference_time=wanted).exists():
        raise RunNotSelectable(f"{collection.slug} has no run with reference time {asked}.")
    return wanted


class TimeseriesService:
    """Point and area time series of a Variable, read directly from its assets."""

    # -------------------------------------------------------------------------
    # Public API
    # -------------------------------------------------------------------------

    def point(
        self,
        variable: Variable,
        lat: float,
        lon: float,
        time_start: datetime | None = None,
        time_end: datetime | None = None,
        reference_time: datetime | None = None,
        around: datetime | None = None,
    ) -> pd.Series:
        """
        The value of the cell containing (lat, lon) at each valid time.

        Parameters
        ----------
        variable : Variable
            The Variable model instance to query.
        lat, lon : float
            WGS84 coordinates of the point.
        time_start, time_end : datetime, optional
            Inclusive time range filter.  If omitted, the full archive is
            returned.
        reference_time : datetime, optional
            The run to read, as :func:`selected_run` resolved it. If omitted,
            each valid time is read from the newest run holding it.
        around : datetime, optional
            Where the range holds more timesteps than one request may read, read
            the ones nearest this time that fit, rather than raise RangeTooLarge.

        Returns
        -------
        pd.Series
            Index: UTC datetime.  Values: float, in the variable's served unit.
            Name: variable.slug.  ``attrs["narrowed_to"]``: the first and last
            time read, where ``around`` narrowed the range; None otherwise.
        """
        logger.debug("Point query: %s @ (%.4f, %.4f)", variable.slug, lat, lon)
        return self._series(
            variable,
            time_start,
            time_end,
            name=variable.slug,
            reference_time=reference_time,
            around=around,
            read=lambda session, assets: session.point_series(assets, lon, lat),
        )

    def area(
        self,
        variable: Variable,
        geometry: dict,
        aggregation: str = "mean",
        time_start: datetime | None = None,
        time_end: datetime | None = None,
        reference_time: datetime | None = None,
    ) -> pd.Series:
        """
        ``aggregation`` over the cells whose centres fall inside a GeoJSON
        polygon, at each valid time.

        Parameters
        ----------
        variable : Variable
            The Variable model instance to query.
        geometry : dict
            GeoJSON geometry (Polygon or MultiPolygon).
        aggregation : str
            One of ``mean``, ``sum``, ``min``, ``max``, ``std``.
        time_start, time_end : datetime, optional
            Inclusive time range filter.
        reference_time : datetime, optional
            The run to read, as for :meth:`point`.

        Returns
        -------
        pd.Series
            Index: UTC datetime.  Values: float (aggregated), in the variable's served unit.
            Name: ``{variable.slug}_{aggregation}``.

        Raises
        ------
        ValueError
            If ``aggregation`` is not one of the supported values.
        """
        from georiva.core.values.session import AGGREGATIONS

        if aggregation not in AGGREGATIONS:
            raise ValueError(f"Unsupported aggregation {aggregation!r}. Choose from: {sorted(AGGREGATIONS)}")
        return self._series(
            variable,
            time_start,
            time_end,
            name=f"{variable.slug}_{aggregation}",
            reference_time=reference_time,
            read=lambda session, assets: session.area_series(assets, geometry, aggregation),
        )

    # -------------------------------------------------------------------------
    # Private helpers
    # -------------------------------------------------------------------------

    def _series(self, variable, time_start, time_end, *, name, reference_time, read, around=None) -> pd.Series:
        """One series over the range: the value of each readable asset in the window —
        a COG, local or Remote, or a Store asset — read in one reading session (ADR 0046 §12) and joined in time
        order — from the Collection's Timeseries store where it has committed the
        run (ADR 0058), by Direct read otherwise. ``read(session, assets)`` answers one value per
        asset, in the order given. ``reference_time``, when given, narrows the
        window to that run's assets. ``around``, when given, narrows a window over
        a cap to the steps nearest it that fit, where it would be refused.

        There is no index to consult and nothing to build: a Variable with
        nothing readable in the range answers empty.
        """
        from georiva.core import values
        from georiva.core.models import Asset

        window = (time_start, time_end, reference_time)
        local = self._local_assets(variable, *window)
        remote = self._remote_assets(variable, *window, refuse_too_many=around is None)
        upstream = self._store_assets(variable, *window)
        # Of one step held as several assets the last listed is read: our own copy before an upstream's.
        rows = self._newest_run_per_time(upstream + remote + local)
        asked = len(rows)
        reads = self._from_timeseries_store(variable, rows, local)
        if around is not None:
            rows, reads = self._nearest_that_fit(rows, reads, around)
        in_stores = [asset for _, asset in rows if asset.location.is_store]
        self._refuse_too_many_store_reads(in_stores)
        # A store opened since the newest of its assets was written holds them all.
        opened_since = max((asset.modified for asset in in_stores), default=None)
        direct = {asset.pk for asset in reads if isinstance(asset, Asset)}
        self._refuse_too_many_direct_reads(rows, [asset for asset in local if asset.pk in direct])
        if not rows:
            return pd.Series([], index=pd.DatetimeIndex([]), name=name, dtype="float64")
        with self._a_store_slot(needed=bool(in_stores)), values.session(stores_opened_since=opened_since) as session:
            try:
                read_values = read(session, reads)
            except values.TimeseriesStoreUnreadable:
                # A store that cannot answer costs speed, never an answer (ADR 0058).
                logger.warning("Timeseries store of %s unreadable; reading directly", variable, exc_info=True)
                # Now every local row is a Direct read, and the cap counts them all.
                if around is not None:
                    rows, _ = self._nearest_that_fit(rows, [asset for _, asset in rows], around)
                self._refuse_too_many_direct_reads(rows, local)
                read_values = read(session, [asset for _, asset in rows])
        series = self._as_series(rows, read_values, name)
        series.attrs["narrowed_to"] = (rows[0][0], rows[-1][0]) if len(rows) < asked else None
        return series

    @staticmethod
    def _nearest_that_fit(rows: list, reads: list, around: datetime) -> tuple[list, list]:
        """The unbroken stretch of ``rows`` (``(time, asset)``, in time order), and of
        what to read for each, that grows from ``around`` to the nearest step on
        either side until a cap stops it there. Steps read from a Timeseries store
        are not counted, as no cap counts them.
        """
        from django.conf import settings

        from georiva.core.models import Asset

        left_to_read = {
            "local": settings.GEORIVA_TIMESERIES_MAX_DIRECT_ASSETS,
            "remote": settings.GEORIVA_TIMESERIES_MAX_REMOTE_ASSETS,
            "store": settings.GEORIVA_TIMESERIES_MAX_STORE_STEPS,
        }

        def fits(i) -> bool:
            if not isinstance(reads[i], Asset):
                return True
            location = reads[i].location
            kind = "store" if location.is_store else "remote" if location.is_remote else "local"
            left_to_read[kind] -= 1
            return left_to_read[kind] >= 0

        # rows[start:end] is kept; `first` and `last` are how far each side may still grow.
        start = end = bisect_left([time for time, _ in rows], around)
        first, last = 0, len(rows)
        while start > first or end < last:
            earlier = start > first and (end >= last or around - rows[start - 1][0] <= rows[end][0] - around)
            if earlier:
                if fits(start - 1):
                    start -= 1
                else:
                    first = start
            elif fits(end):
                end += 1
            else:
                last = end
        if start == end:
            return rows, reads  # not one step fits: refused as any range over a cap is
        return rows[start:end], reads[start:end]

    @staticmethod
    @contextmanager
    def _a_store_slot(*, needed: bool):
        """Hold one of the instance's slots for reading a series from an Upstream
        store, where one is ``needed``. Raises Busy when none is free."""
        from django.conf import settings

        from georiva.core.concurrency import a_slot

        if not needed:
            yield
            return
        slots = settings.GEORIVA_TIMESERIES_MAX_CONCURRENT_STORE
        with a_slot("timeseries-store-slot", slots=slots, seconds=STORE_HOLD_SECONDS) as free:
            if not free:
                raise Busy("Other time series are being read from upstream just now. Try again in a moment.")
            yield

    @staticmethod
    def _from_timeseries_store(variable, rows: list, local: list) -> list:
        """What to read for each of ``rows`` (``(time, asset)``): a
        ``values.TimeseriesStoreStep`` where the Collection's Timeseries store
        has committed the asset's run (ADR 0058), the asset itself otherwise.

        Only a local asset of a run the store holds at the run's current
        revision, still closed, is read from the store: an open, reopened or
        unwritten run and a Remote asset are read directly. Of a Collection
        without runs, whose store is written by calendar period (#909), a local
        asset of no run is read from the store when its period is committed;
        the current period is read directly. A run or period whose assets
        changed since it was written — revised, or removed by retention or
        deletion — is read directly until it is rewritten or dropped (#912).
        A Collection on Direct, or whose store has committed nothing, reads
        every row directly; so does a Variable left out of the store, or kept
        but not yet backfilled (#911).
        """
        from georiva.core import values
        from georiva.timeseries_store import periods, writer
        from georiva.timeseries_store.layout import period_start
        from georiva.timeseries_store.models import TimeseriesStore

        assets = [asset for _, asset in rows]
        collection = variable.collection
        if not collection.keeps_timeseries_store:
            return assets
        store = TimeseriesStore.objects.filter(collection=collection).first()
        if store is None or not store.committed_snapshot_id:
            return assets
        if not variable.in_timeseries_store or variable.slug not in store.held_variables:
            return assets
        local_ids = {asset.pk for asset in local}
        candidates = [asset for asset in assets if asset.pk in local_ids]
        runs = writer.answerable_runs(
            store, {asset.item.reference_time for asset in candidates if asset.item.reference_time is not None}
        )
        held_periods = (
            periods.answerable_periods(
                store,
                {
                    period_start(asset.item.time, store.period)
                    for asset in candidates
                    if asset.item.reference_time is None
                },
            )
            if store.period
            else set()
        )

        def stored(asset) -> bool:
            if asset.pk not in local_ids:
                return False
            if asset.item.reference_time is None:
                return bool(held_periods) and period_start(asset.item.time, store.period) in held_periods
            return asset.item.reference_time in runs

        return [
            values.TimeseriesStoreStep(
                repo_path=store.repo_path,
                snapshot_id=store.committed_snapshot_id,
                array=variable.slug,
                reference_time=asset.item.reference_time,
                time=asset.item.time,
                variable_id=asset.variable_id,
            )
            if stored(asset)
            else asset
            for asset in assets
        ]

    @staticmethod
    def _assets(variable, time_start, time_end, reference_time=None):
        from georiva.core import values
        from georiva.core.models import Asset

        assets = values.readable(Asset.objects.filter(variable=variable))
        if reference_time is not None:
            assets = assets.filter(item__reference_time=reference_time)
        if time_start is not None:
            assets = assets.filter(item__time__gte=time_start)
        if time_end is not None:
            assets = assets.filter(item__time__lte=time_end)
        return assets

    @staticmethod
    def _rows(assets, limit: int | None = None) -> list:
        """At most ``limit`` of ``assets``, in time order. Rows, not locations: a
        row names its Variable, which is what its values are converted by (ADR 0046 §11)."""
        rows = (
            assets.order_by("item__time", "item__reference_time")
            .select_related("item")
            .only(
                "href",
                "format",
                "variable_id",
                "store_array",
                "store_selection",
                "harvested_by_id",
                "modified",
                "item__time",
                "item__reference_time",
            )
        )
        return list(rows if limit is None else rows[:limit])

    def _local_assets(self, variable, time_start, time_end, reference_time) -> list:
        """The local COG assets in the range, in time order. Uncapped here: the
        bound applies once the newest run has won (``_refuse_too_many_direct_reads``)."""
        from georiva.core.storage.asset_location import local_q

        return self._rows(self._assets(variable, time_start, time_end, reference_time).filter(local_q()))

    def _store_assets(self, variable, time_start, time_end, reference_time) -> list:
        """The Store assets in the range, in time order. Uncapped here, as the
        local ones are (``_refuse_too_many_store_reads``)."""
        from georiva.core.storage.asset_location import store_q

        rows = self._rows(self._assets(variable, time_start, time_end, reference_time).filter(store_q()))
        for row in rows:
            # A vector's row is read by its Variable's u and v: the one in hand, not a query each.
            row.variable = variable
        return rows

    def _remote_assets(self, variable, time_start, time_end, reference_time, *, refuse_too_many: bool = True) -> list:
        """The Remote COGs in the range, in time order.

        Raises RemoteRangeTooLarge rather than start more upstream reads than
        one request may make, unless told not to ``refuse_too_many``.
        """
        from django.conf import settings

        from georiva.core.storage.asset_location import remote_q, store_q

        limit = settings.GEORIVA_TIMESERIES_MAX_REMOTE_ASSETS
        remote = self._assets(variable, time_start, time_end, reference_time).filter(remote_q()).exclude(store_q())
        if not refuse_too_many:
            return self._rows(remote)
        rows = self._rows(remote, limit + 1)
        if len(rows) > limit:
            raise RemoteRangeTooLarge(
                f"This time range spans more than {limit} remote timesteps, each read from upstream "
                "while you wait. Narrow the time range with time_start and time_end."
            )
        return rows

    @staticmethod
    def _refuse_too_many_direct_reads(rows: list, local: list) -> None:
        """Raises DirectRangeTooLarge if more of ``rows`` (``(time, asset)``, after
        the newest run wins) are among ``local``, the local assets to read
        directly, than one request may.

        Only the Direct-read part counts: Remote assets have their own, smaller
        bound, and a part answered from a Timeseries store is not capped.
        """
        from django.conf import settings

        limit = settings.GEORIVA_TIMESERIES_MAX_DIRECT_ASSETS
        local_ids = {asset.pk for asset in local}
        if sum(1 for _, asset in rows if asset.pk in local_ids) > limit:
            raise DirectRangeTooLarge(
                f"This time range spans more than {limit} timesteps, each read from its file while you wait. "
                "Narrow the time range with time_start and time_end, or ask an admin to turn on Full Zarr "
                "for this collection."
            )

    @staticmethod
    def _refuse_too_many_store_reads(in_stores: list) -> None:
        """Raises UpstreamStoreRangeTooLarge if there are more Store assets to
        read, after the newest run wins, than one request may."""
        from django.conf import settings

        limit = settings.GEORIVA_TIMESERIES_MAX_STORE_STEPS
        if len(in_stores) > limit:
            raise UpstreamStoreRangeTooLarge(
                f"This time range spans more than {limit} timesteps, each read from an upstream data store "
                "while you wait. Narrow the time range with time_start and time_end, or name one run with "
                "reference_time."
            )

    @staticmethod
    def _newest_run_per_time(rows: list) -> list:
        """One asset per valid time, as ``(time, asset)`` in time order: of several
        runs' assets at one time, the newest run's. An asset of no run is older
        than any run's."""

        def run(row):
            reference_time = row.item.reference_time
            return (reference_time is not None, reference_time)

        newest: dict = {}
        for row in sorted(rows, key=lambda row: (row.item.time, run(row))):
            newest[row.item.time] = row
        return [(time, row) for time, row in sorted(newest.items(), key=lambda pair: pair[0])]

    @staticmethod
    def _as_series(rows: list, read: list[float], name: str) -> pd.Series:
        """The value read from each asset, as a series; a cell with no value is dropped.

        A read that fails raises, and fails the request: nothing is marked,
        retried or repaired here (ADR 0043 §5).
        """
        index = pd.DatetimeIndex([pd.Timestamp(time).tz_convert("UTC").tz_localize(None) for time, _ in rows])
        return pd.Series(read, index=index, name=name, dtype="float64").dropna()
