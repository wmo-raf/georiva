"""

Point and area timeseries API views.

Point  — GET  /api/analysis/timeseries/point/
Area   — POST /api/analysis/timeseries/area/

Both endpoints resolve the variable from the natural key
``catalog_slug/collection_slug/variable_slug`` and delegate
extraction to TimeseriesService.

The key carries no organisation: like STAC and EDR, each host is one
organisation's whole analysis root (#271). Both views therefore hand the request
to their serializer, which is where the variable is resolved *within* the
organisation the host resolved to.
"""

from __future__ import annotations

import logging

from drf_spectacular.utils import extend_schema
from rest_framework import status
from rest_framework.request import Request
from rest_framework.response import Response
from rest_framework.views import APIView

from georiva.core.values import StoreNotAnswering, StoreUnreadable

from .serializers import (
    AreaRequestSerializer,
    AreaResponseSerializer,
    PointRequestSerializer,
    PointResponseSerializer,
)
from .service import Busy, RangeTooLarge, TimeseriesService

logger = logging.getLogger(__name__)


#: When whoever was told to try again may, in seconds.
RETRY_AFTER_SECONDS = 5


def _try_again(detail: str) -> Response:
    return Response(
        {"detail": detail},
        status=status.HTTP_503_SERVICE_UNAVAILABLE,
        headers={"Retry-After": str(RETRY_AFTER_SECONDS)},
    )


def _store_failed(variable, why: StoreUnreadable | StoreNotAnswering) -> Response:
    """The answer when an Upstream store could not be read. The reason is logged,
    not answered, as it may name an address.

    One that did not answer may, asked again; one that no longer holds what our
    rows name, or keeps it where its feed may not read, is the feed's to put right.
    """
    logger.warning("Timeseries of %s: its upstream store could not be read: %s", variable.slug, why)
    if isinstance(why, StoreNotAnswering):
        return _try_again("The upstream source of these values did not answer. Try again in a moment.")
    return Response(
        {"detail": "The upstream source of these values could not be read. An administrator can re-check its feed."},
        status=status.HTTP_502_BAD_GATEWAY,
    )


def _series_to_data(series) -> list[dict]:
    """Convert a pandas Series to the [{time, value}] response format."""
    return [{"time": ts.isoformat() + "Z", "value": None if v != v else float(v)} for ts, v in series.items()]


class PointTimeseriesView(APIView):
    """
    A point time series, read directly from the variable's assets.

    GET /api/analysis/timeseries/point/
        ?variable=chirps/chirps-monthly/precipitation
        &lat=-1.286389
        &lon=36.817223
        &time_start=2020-01-01        (optional)
        &time_end=2024-12-31          (optional: included; a day with no time is the whole of that day)
        &reference_time=latest        (optional: a run's ISO reference time, or latest)
        &around=2024-06-01T00:00:00Z  (optional: over a step cap, answer the steps nearest this time that fit)

    Returns the full time series for the nearest grid cell to (lat, lon).
    """

    @extend_schema(parameters=[PointRequestSerializer], responses={200: PointResponseSerializer})
    def get(self, request: Request) -> Response:
        serializer = PointRequestSerializer(
            data=request.query_params,
            context={"request": request},
        )
        if not serializer.is_valid():
            return Response(
                serializer.errors,
                status=status.HTTP_400_BAD_REQUEST,
            )

        data = serializer.validated_data
        variable = data["variable"]
        lat = data["lat"]
        lon = data["lon"]
        time_start = data.get("time_start")
        time_end = data.get("time_end")
        reference_time = data.get("reference_time")

        try:
            service = TimeseriesService()
            series = service.point(
                variable=variable,
                lat=lat,
                lon=lon,
                time_start=time_start,
                time_end=time_end,
                reference_time=reference_time,
                around=data.get("around"),
            )
        except (StoreUnreadable, StoreNotAnswering) as exc:
            return _store_failed(variable, exc)
        except Busy as exc:
            return _try_again(str(exc))
        except RangeTooLarge as exc:
            return Response(
                {"detail": str(exc)},
                status=status.HTTP_400_BAD_REQUEST,
            )
        except Exception as exc:
            logger.exception(
                "Point timeseries failed for %s @ (%.4f, %.4f)",
                variable.slug,
                lat,
                lon,
            )
            return Response(
                {"detail": "Timeseries extraction failed.", "error": str(exc)},
                status=status.HTTP_500_INTERNAL_SERVER_ERROR,
            )

        narrowed_to = series.attrs.get("narrowed_to")
        payload = {
            "variable": variable.slug,
            "units": variable.unit.symbol if variable.unit else "",
            "lat": lat,
            "lon": lon,
            "reference_time": reference_time,
            "time_start": series.index.min().isoformat() + "Z" if len(series) else None,
            "time_end": series.index.max().isoformat() + "Z" if len(series) else None,
            "narrowed_to": dict(zip(("time_start", "time_end"), narrowed_to, strict=True)) if narrowed_to else None,
            "count": len(series),
            "data": _series_to_data(series),
        }

        return Response(
            PointResponseSerializer(payload).data,
            status=status.HTTP_200_OK,
        )


class AreaTimeseriesView(APIView):
    """
    Zonal statistics over an arbitrary GeoJSON polygon.

    POST /api/analysis/timeseries/area/
    {
        "variable":    "chirps/chirps-monthly/precipitation",
        "geometry":    { "type": "Polygon", "coordinates": [...] },
        "aggregation": "mean",
        "time_start":  "2020-01-01",
        "time_end":    "2024-12-31",
        "reference_time": "latest"     (optional: a run's ISO reference time, or latest)
    }

    Runs synchronously.  For large areas or long time ranges, wrap this
    in a Celery task and return a task_id instead (see tasks.py).
    """

    @extend_schema(request=AreaRequestSerializer, responses={200: AreaResponseSerializer})
    def post(self, request: Request) -> Response:
        serializer = AreaRequestSerializer(
            data=request.data,
            context={"request": request},
        )
        if not serializer.is_valid():
            return Response(
                serializer.errors,
                status=status.HTTP_400_BAD_REQUEST,
            )

        data = serializer.validated_data
        variable = data["variable"]
        geometry = data["geometry"]
        aggregation = data["aggregation"]
        time_start = data.get("time_start")
        time_end = data.get("time_end")
        reference_time = data.get("reference_time")

        try:
            service = TimeseriesService()
            series = service.area(
                variable=variable,
                geometry=geometry,
                aggregation=aggregation,
                time_start=time_start,
                time_end=time_end,
                reference_time=reference_time,
            )
        except (StoreUnreadable, StoreNotAnswering) as exc:
            return _store_failed(variable, exc)
        except Busy as exc:
            return _try_again(str(exc))
        except RangeTooLarge as exc:
            return Response(
                {"detail": str(exc)},
                status=status.HTTP_400_BAD_REQUEST,
            )
        except ValueError as exc:
            return Response(
                {"detail": str(exc)},
                status=status.HTTP_400_BAD_REQUEST,
            )
        except Exception as exc:
            logger.exception("Area timeseries failed for %s", variable.slug)
            return Response(
                {"detail": "Timeseries extraction failed.", "error": str(exc)},
                status=status.HTTP_500_INTERNAL_SERVER_ERROR,
            )

        payload = {
            "variable": variable.slug,
            "units": variable.unit.symbol if variable.unit else "",
            "aggregation": aggregation,
            "reference_time": reference_time,
            "time_start": series.index.min().isoformat() + "Z" if len(series) else None,
            "time_end": series.index.max().isoformat() + "Z" if len(series) else None,
            "count": len(series),
            "data": _series_to_data(series),
        }

        return Response(
            AreaResponseSerializer(payload).data,
            status=status.HTTP_200_OK,
        )
