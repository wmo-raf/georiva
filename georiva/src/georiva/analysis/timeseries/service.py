"""

TimeseriesService — point and area time series, by Direct read (ADR 0058).

A series is read from each COG asset in the requested window through
``core.values``: a local COG from our assets bucket, a Remote asset (ADR 0042)
from upstream, both by range, in one reading session (ADR 0046 §12). There is
no index to consult and no build to wait for, so a series is always current.

Of several forecast runs' assets at one valid time, the newest run's is read.
A Variable whose data is Upstream Store assets (ADR 0044) is not offered.
"""

from __future__ import annotations

import logging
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


class NotOfferedOverStore(Exception):
    """Raised when a Variable's data is Store assets: a time series is not read
    from an Upstream store (ADR 0044, out of scope). Its message is for the caller."""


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

        Returns
        -------
        pd.Series
            Index: UTC datetime.  Values: float, in the variable's served unit.
            Name: variable.slug.
        """
        logger.debug("Point query: %s @ (%.4f, %.4f)", variable.slug, lat, lon)
        return self._series(
            variable,
            time_start,
            time_end,
            name=variable.slug,
            read=lambda session, assets: session.point_series(assets, lon, lat),
        )

    def area(
        self,
        variable: Variable,
        geometry: dict,
        aggregation: str = "mean",
        time_start: datetime | None = None,
        time_end: datetime | None = None,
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
            read=lambda session, assets: session.area_series(assets, geometry, aggregation),
        )

    # -------------------------------------------------------------------------
    # Private helpers
    # -------------------------------------------------------------------------

    def _series(self, variable, time_start, time_end, *, name, read) -> pd.Series:
        """One series over the range, by Direct read: the value of each COG in
        the window, local or Remote, read in one reading session (ADR 0046 §12)
        and joined in time order. ``read(session, assets)`` answers one value per
        asset, in the order given.

        There is no index to consult and nothing to build: a Variable with
        nothing readable in the range answers empty.
        """
        from georiva.core import values
        from georiva.core.models import Asset
        from georiva.core.storage.asset_location import store_q

        # Asked first: a Variable of Store assets has no COG to read.
        if (
            not self._assets(variable, None, None).exists()
            and Asset.objects.filter(store_q(), variable=variable).exists()
        ):
            raise NotOfferedOverStore(
                "Time series are not available for this collection yet: its data is read from an upstream "
                "data store, which serves maps only."
            )

        local = self._local_assets(variable, time_start, time_end)
        rows = self._newest_run_per_time(local + self._remote_assets(variable, time_start, time_end))
        self._refuse_too_many_direct_reads(rows, local)
        if not rows:
            return pd.Series([], index=pd.DatetimeIndex([]), name=name, dtype="float64")
        with values.session() as session:
            read_values = read(session, [asset for _, asset in rows])
        return self._as_series(rows, read_values, name)

    @staticmethod
    def _assets(variable, time_start, time_end):
        from georiva.core.models import Asset

        assets = Asset.objects.filter(variable=variable, format=Asset.Format.COG)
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
            .only("href", "format", "variable_id", "item__time", "item__reference_time")
        )
        return list(rows if limit is None else rows[:limit])

    def _local_assets(self, variable, time_start, time_end) -> list:
        """The local COG assets in the range, in time order. Uncapped here: the
        bound applies once the newest run has won (``_refuse_too_many_direct_reads``)."""
        from georiva.core.storage.asset_location import local_q

        return self._rows(self._assets(variable, time_start, time_end).filter(local_q()))

    def _remote_assets(self, variable, time_start, time_end) -> list:
        """The Remote assets in the range, in time order.

        Raises RemoteRangeTooLarge rather than start more upstream reads than
        one request may make.
        """
        from django.conf import settings

        from georiva.core.storage.asset_location import remote_q

        limit = settings.GEORIVA_TIMESERIES_MAX_REMOTE_ASSETS
        rows = self._rows(self._assets(variable, time_start, time_end).filter(remote_q()), limit + 1)
        if len(rows) > limit:
            raise RemoteRangeTooLarge(
                f"This time range spans more than {limit} remote timesteps, each read from upstream "
                "while you wait. Narrow the time range with time_start and time_end."
            )
        return rows

    @staticmethod
    def _refuse_too_many_direct_reads(rows: list, local: list) -> None:
        """Raises DirectRangeTooLarge if more of ``rows`` (``(time, asset)``, after
        the newest run wins) are local assets to read directly than one request may.

        Only the Direct-read part counts: Remote assets have their own, smaller
        bound, and a part answered from a Timeseries store will not count either.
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
