"""
Small real files for tests that need a format plugin to read one.

``wrf_like`` copies the shape of KMD's WRF daily NetCDF output: a scalar
``forecast_reference_time`` variable, the same instant as a global attribute, and
a ``time`` axis whose units are "hours since 1970" — an epoch, not the run.
"""

from datetime import UTC, datetime
from pathlib import Path

import eccodes
import numpy as np
import pandas as pd
import xarray as xr

RUN = datetime(2026, 11, 4, 6, tzinfo=UTC)
EPOCH_UNITS = "hours since 1970-01-01 00:00:00"


def _datetime64(value: datetime) -> np.datetime64:
    return np.datetime64(value.astimezone(UTC).replace(tzinfo=None), "ns")


def wrf_like(
    path: Path,
    *,
    variable=RUN,
    standard_name=True,
    attributes=None,
    time_units=EPOCH_UNITS,
    other_times: dict[str, datetime] | None = None,
) -> Path:
    """A small daily-mean NetCDF file shaped like a KMD WRF one.

    ``variable`` is the scalar forecast_reference_time (a list for several, None for
    none); ``attributes`` the global attributes; ``other_times`` more scalar time
    variables, by name, that are not marked as the run.
    """
    times = pd.to_datetime(["2026-11-05", "2026-11-06"])
    ds = xr.Dataset(
        {"t2_mean": (("time", "lat", "lon"), np.ones((2, 2, 2), dtype="float32"))},
        coords={"time": times, "lat": [0.0, 1.0], "lon": [0.0, 1.0]},
        attrs=attributes or {},
    )
    ds["time"].encoding["units"] = time_units
    if variable is not None:
        values = np.array([_datetime64(v) for v in np.atleast_1d(variable)])
        ds["forecast_reference_time"] = ((), values[0]) if values.size == 1 else (("run",), values)
        if standard_name:
            ds["forecast_reference_time"].attrs["standard_name"] = "forecast_reference_time"
        ds["forecast_reference_time"].encoding["units"] = EPOCH_UNITS
    for name, value in (other_times or {}).items():
        ds[name] = ((), _datetime64(value))
        ds[name].encoding["units"] = EPOCH_UNITS
    ds.to_netcdf(path)
    return path


def grib_of_runs(path: Path, *runs: datetime) -> Path:
    """A GRIB2 file of one small 2 m temperature message per run, each 6 h ahead of it."""
    with open(path, "wb") as out:
        for run in runs:
            handle = eccodes.codes_grib_new_from_samples("regular_ll_sfc_grib2")
            try:
                for key, value in {
                    "Ni": 3,
                    "Nj": 3,
                    "latitudeOfFirstGridPointInDegrees": 1.0,
                    "latitudeOfLastGridPointInDegrees": -1.0,
                    "longitudeOfFirstGridPointInDegrees": 0.0,
                    "longitudeOfLastGridPointInDegrees": 2.0,
                    "iDirectionIncrementInDegrees": 1.0,
                    "jDirectionIncrementInDegrees": 1.0,
                    "shortName": "2t",
                    "dataDate": int(run.strftime("%Y%m%d")),
                    "dataTime": int(run.strftime("%H%M")),
                    "forecastTime": 6,
                }.items():
                    eccodes.codes_set(handle, key, value)
                eccodes.codes_set_values(handle, np.ones(9))
                eccodes.codes_write(handle, out)
            finally:
                eccodes.codes_release(handle)
    return path


def grib_fields(path: Path, *fields: dict) -> Path:
    """A GRIB2 file of one message per field, in the order given, over a 3 by 3 grid (1N to 1S, 0 to 2E).

    A field is its ecCodes keys — ``shortName``, ``step`` or ``startStep`` and ``endStep``, ``level``... — with
    ``run`` (``RUN`` when not given) and ``value``, which every cell of it holds. ``member`` makes it one of an
    ensemble."""
    with open(path, "wb") as out:
        for field in fields:
            keys = {**field}
            run, value, member = keys.pop("run", RUN), keys.pop("value"), keys.pop("member", None)
            short_name = keys.pop("shortName")
            if member is not None:
                keys = {
                    "productDefinitionTemplateNumber": 1,
                    "numberOfForecastsInEnsemble": 50,
                    "perturbationNumber": member,
                    **keys,
                }
            handle = eccodes.codes_grib_new_from_samples("regular_ll_sfc_grib2")
            try:
                for key, setting in {
                    "Ni": 3,
                    "Nj": 3,
                    "latitudeOfFirstGridPointInDegrees": 1.0,
                    "latitudeOfLastGridPointInDegrees": -1.0,
                    "longitudeOfFirstGridPointInDegrees": 0.0,
                    "longitudeOfLastGridPointInDegrees": 2.0,
                    "iDirectionIncrementInDegrees": 1.0,
                    "jDirectionIncrementInDegrees": 1.0,
                    "dataDate": int(run.strftime("%Y%m%d")),
                    "dataTime": int(run.strftime("%H%M")),
                    # The template a statistic needs comes first, and the name after it: some names set a level.
                    **{k: v for k, v in keys.items() if k in ("productDefinitionTemplateNumber", "stepType")},
                    "shortName": short_name,
                    **{k: v for k, v in keys.items() if k not in ("productDefinitionTemplateNumber", "stepType")},
                }.items():
                    eccodes.codes_set(handle, key, setting)
                eccodes.codes_set_values(handle, np.full(9, float(value)))
                eccodes.codes_write(handle, out)
            finally:
                eccodes.codes_release(handle)
    return path
