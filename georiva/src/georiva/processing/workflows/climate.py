"""GeoRiva's climate processes (ADR 0066 §17, §24): what a normal and an anomaly are made with.

A normal is computed per **calendar slot** (``georiva.geoprocessing.slots``): one
value per place for every 11–20 June of a baseline, not one per year. The slot is a
variant of the product, so each slot is one unit and one output Item.

An anomaly compares each period with the normal of its own slot. A normal collection
is loaded with a ``slot`` coordinate (its Items' ``georiva:slot``) and the slots'
resolution in ``slot_resolution``: the match is on the slot, never on the year the
normal's Item is filed under.
"""

from __future__ import annotations

from typing import Literal

import numpy as np

from georiva.geoprocessing import slots

from .load import on_grid_of
from .processes import Field, Group, Kind, StatisticRule, UnitRule, process
from .standard import same_label

#: A ramp diverging from zero, laid evenly about it (``products.display``): drier in browns, wetter in blues —
#: how a departure from a normal of rain is read.
DRY_TO_WET = ["#8c510a", "#d8b365", "#f6e8c3", "#f5f5f5", "#c7eae5", "#5ab4ac", "#01665e"]
#: A ramp diverging from zero for any quantity: less in blues, more in reds — a trend, a change.
DIVERGING = ["#2166ac", "#67a9cf", "#d1e5f0", "#f7f7f7", "#fddbc7", "#ef8a62", "#b2182b"]


@process(
    label="Calendar normal",
    group=Group.CLIMATE,
    palette=True,
    units=UnitRule.SAME,
    version="1",
    fields={"slot": Field.SLOT},
    labels={"slot": "Calendar slot", "min_count": "Fewest values for a normal"},
)
def slot_normal(data, slot: dict, min_count: int = 1):
    """The mean of each place over the time steps of one calendar slot.

    ``slot`` is a month, dekad or pentad of the year (``{"resolution": "dekad",
    "index": 17}``); the time steps in it are chosen by their dates before any is
    read. A place with fewer than ``min_count`` values, missing ones not counted, has
    no normal: a mean of too few years is a weak reference to compare against.
    """
    resolution, _ = slots.parse(slot)
    times = data.indexes["t"]
    chosen = np.flatnonzero(slots.indices(times, resolution) == slot["index"])
    selected = data.isel(t=chosen)
    count = selected.notnull().sum("t")
    normal = selected.mean("t", skipna=True).where(count >= max(int(min_count), 1))
    normal.attrs = dict(data.attrs)
    return normal


#: The coordinate and attribute ``load_collection`` gives a collection of calendar-slot Items.
SLOT_COORD = "slot"
SLOT_RESOLUTION = "slot_resolution"


@process(
    label="Anomaly against a normal",
    group=Group.CLIMATE,
    palette=True,
    accepts=Kind.RASTER,
    units=UnitRule.DIFFERENCE,
    version="2",
    fields={"normal": Field.STEP},
    display={"": {"diverging": DRY_TO_WET}},
    labels={"relative": "Relative: a fraction of the normal"},
)
def slot_anomaly(data, normal, relative: bool = False):
    """Each period's departure from the normal of its own calendar slot.

    ``normal`` is a collection of calendar-slot normals (a ``slot_normal`` product's
    output); each time step of ``data`` is compared with the normal whose slot holds
    it, whatever year that normal is filed under, and only that normal is read. The
    anomaly is ``data - normal``, in the difference unit of the data's unit; with
    ``relative`` it is ``(data - normal) / normal``, without a unit, and has no value
    where the normal is zero. A normal on another grid than the data's is refused.
    """
    from georiva.core.unit_utils import difference_unit
    from georiva.geoprocessing.algebra import safe_divide

    if not _by_slot(normal):
        raise ValueError("The normal is not a collection of calendar slot normals: it has no slot to match on")
    units = data.attrs.get("units")
    if not same_label(normal.attrs.get("units") or "", units or ""):
        raise ValueError(f"The normal is in {normal.attrs.get('units')!r}, the data in {units!r}: one unit, please")
    matched, missing = _matched_by_slot(normal, data)
    if missing:
        raise ValueError(f"The normal has no {missing[0]}")
    matched = on_grid_of(data, matched, names=("the data", "the normal"))
    difference = data - matched
    if relative:
        result = safe_divide(difference, matched)
        result.attrs = {**data.attrs, "units": "dimensionless"}
    else:
        result = difference
        result.attrs = {**data.attrs, "units": difference_unit(units)}
    return result


def _by_slot(cube) -> bool:
    """Whether ``cube`` is a collection of calendar-slot Items, with a slot to match on."""
    return SLOT_COORD in cube.coords and bool(cube.attrs.get(SLOT_RESOLUTION))


def _matched_by_slot(slotted, data):
    """``slotted`` (one step per calendar slot) laid along ``data``'s time steps, each step given the
    slot holding it, whatever year that slot is filed under; and the slots it lacks, in words. A step
    whose slot it lacks has no value. Only the slots matched are read."""
    resolution = slotted.attrs[SLOT_RESOLUTION]
    held = [int(i) for i in np.asarray(slotted[SLOT_COORD].values)]
    positions, found, missing = [], [], []
    for index in slots.indices(data.indexes["t"], resolution):
        index = int(index)
        found.append(index in held)
        positions.append(held.index(index) if index in held else 0)
        if index not in held:
            missing.append(slots.label({"resolution": resolution, "index": index}))
    matched = slotted.isel(t=positions).drop_vars(SLOT_COORD).assign_coords(t=data["t"])
    if missing:
        import xarray as xr

        matched = matched.where(xr.DataArray(found, dims="t", coords={"t": data["t"]}))
    return matched, missing


def xclim_stats():
    """``xclim.compute.stats``, imported without letting xclim take over pint's application registry.

    Importing xclim sets pint's application registry to its own, which holds none of the
    units and contexts GeoRiva adds to it (``core.unit_utils``). GeoRiva's conversions hold
    theirs and are not touched; whatever else asks pint for the registry would get xclim's.
    It is put back as it was.
    """
    import pint

    registry = pint.get_application_registry().get()
    try:
        from xclim.compute import stats
    finally:
        pint.set_application_registry(registry)
    return stats


#: The dimension a result of several fields holds them along, in openEO's name.
BANDS = "bands"
#: What ``spi_fit`` fits, as its result's bands: the gamma distribution's shape and scale, fitted to the
#: totals above nothing, and the share of totals that are nothing.
SPI_PARAMETERS = ("alpha", "beta", "prob_zero")
#: Each of them in words: what a list of fields or a step card shows for it.
SPI_PARAMETER_LABELS = {
    "alpha": "Shape of the distribution",
    "beta": "Scale of the distribution",
    "prob_zero": "Share of dry totals",
}
#: How far a standardized index goes: a probability of 0 or 1 is this far from the mean, not infinitely.
SPI_LIMIT = 8.21

#: How SPI is drawn by default: dry in browns and reds, wet in greens and blues, ±3 the ends of the scale.
SPI_STOPS = [
    [-3.0, "#7f2704"],
    [-2.0, "#d7301f"],
    [-1.0, "#fdae61"],
    [0.0, "#f7f7f7"],
    [1.0, "#a6d96a"],
    [2.0, "#1a9850"],
    [3.0, "#2166ac"],
]
#: A sequential palette for a fit's parameters, laid over the values first fitted.
SEQUENTIAL = ["#fff7ec", "#fdd49e", "#fc8d59", "#d7301f", "#7f0000"]

#: The fewest totals above nothing a place's distribution is fitted to, by default: a gamma fitted to a
#: handful of wet years is no reference to measure a new total against.
MIN_WET = 10

#: The largest shape a fitted distribution may have. A shape is about the square of the totals' mean over
#: their spread: 100 is totals differing by a tenth of themselves from year to year, less than any rainfall
#: record does. CHIRPS holds such places — a dry season's trickle of a few hundredths of a millimetre to a
#: millimetre, nearly the same every year — and a distribution that narrow puts any total off by a hair
#: at the end of the scale, ±8.21.
MAX_SHAPE = 100.0


@process(
    label="Fit a distribution for SPI",
    group=Group.CLIMATE,
    palette=True,
    units=UnitRule.DIMENSIONLESS,
    statistic=StatisticRule.INSTANT,
    bands={"alpha": UnitRule.DIMENSIONLESS, "beta": UnitRule.SAME, "prob_zero": UnitRule.DIMENSIONLESS},
    fields={"slot": Field.SLOT},
    labels={
        "slot": "Calendar slot",
        "method": "How the distribution is fitted",
        "min_wet": "Fewest wet totals for a distribution",
        **SPI_PARAMETER_LABELS,
    },
    choices={"method": {"ML": "Maximum likelihood", "APP": "Thom's approximation (quicker)"}},
    display={
        "alpha": {"colours": SEQUENTIAL},
        "beta": {"colours": SEQUENTIAL},
        "prob_zero": {"stops": [[0.0, SEQUENTIAL[0]], [1.0, SEQUENTIAL[-1]]]},
    },
    version="3",
)
def spi_fit(data, slot: dict, method: Literal["ML", "APP"] = "ML", min_wet: int = MIN_WET):
    """The distribution of each place's totals in one calendar slot, over a calibration period: what SPI
    compares each new total with.

    ``data`` holds totals over the index's time scale (three months for SPI-3, a
    rolling total); the time steps in ``slot`` are chosen by their dates. A gamma
    distribution is fitted to the totals above nothing — by maximum likelihood (``ML``)
    or Thom's approximation (``APP``) — and the share of totals that are nothing is
    kept beside it (McKee et al., 1993). The result is three fields along ``bands``:
    ``alpha`` (the shape, no unit), ``beta`` (the scale, in the data's unit) and
    ``prob_zero`` (no unit). A place with fewer than ``min_wet`` totals above nothing
    (ten by default), or whose totals barely change from year to year (a shape beyond
    ``MAX_SHAPE``), has no distribution, and no SPI; one never observed has nothing.
    """
    import xarray as xr

    resolution, _ = slots.parse(slot)
    chosen = np.flatnonzero(slots.indices(data.indexes["t"], resolution) == slot["index"])
    if not len(chosen):
        raise ValueError(f"The data has no time step in {slots.label(slot)}")
    totals = data.isel(t=chosen)
    if totals.chunks is not None:
        totals = totals.chunk({"t": -1})
    gamma = xr.apply_ufunc(
        _gamma_fit,
        totals,
        kwargs={"method": method, "min_wet": int(min_wet)},
        input_core_dims=[["t"]],
        output_core_dims=[["dparams"]],
        vectorize=True,
        dask="parallelized",
        output_dtypes=[float],
        dask_gufunc_kwargs={"output_sizes": {"dparams": 2}},
    )
    observed = totals.notnull().sum("t")
    dry = (totals <= 0).sum("t")
    fields = [
        gamma.isel(dparams=0),
        gamma.isel(dparams=1),
        (dry / observed).where(observed > 0),
    ]
    result = xr.concat(fields, dim=xr.DataArray(list(SPI_PARAMETERS), dims=BANDS, name=BANDS))
    result = result.transpose(BANDS, *[d for d in data.dims if d != "t"])
    result.name = data.name
    units = data.attrs.get("units", "")
    result.attrs = {
        **data.attrs,
        "units": "dimensionless",
        "band_units": {"alpha": "dimensionless", "beta": units, "prob_zero": "dimensionless"},
        "band_labels": dict(SPI_PARAMETER_LABELS),
    }
    return result


#: How far apart a place's wet totals must be, as ``log(mean) - mean(log)`` (about half the square of their
#: spread over their mean), for a gamma distribution to fit them: totals differing by less than about a
#: thousandth of themselves are no rainfall record — CHIRPS holds such places over the Sahara, a few
#: hundredths of a millimetre that barely change — and their fit has a shape in the millions, or never
#: finishes. Rain anywhere has a shape below a few hundred.
SPREAD_FLOOR = 1e-6


def _gamma_fit(totals, method="ML", min_wet=MIN_WET):
    """``(shape, scale)`` of a gamma distribution fitted to one place's totals above nothing, NaN for a
    place without one.

    Computed in float64 whatever the data's type: in float32, ``log(mean) - mean(log)`` of totals a hair
    apart comes out nothing or below it, and the fit's starting shape with it is endless or negative. The
    start is Thom's approximation (1958), which ``APP`` keeps; ``ML`` refines it by maximum likelihood,
    and keeps Thom's where that finds none. No place stops the fit of the others. Fewer than ``min_wet``
    totals above nothing, or a shape beyond ``MAX_SHAPE``, is no distribution.
    """
    from scipy import stats

    values = np.asarray(totals, dtype="float64")
    wet = values[np.isfinite(values) & (values > 0)]
    if len(wet) < max(int(min_wet), 2):
        return np.array([np.nan, np.nan])
    mean = wet.mean()
    spread = np.log(mean) - np.log(wet).mean()
    if not spread > SPREAD_FLOOR:
        return np.array([np.nan, np.nan])
    shape = (1 + np.sqrt(1 + 4 * spread / 3)) / (4 * spread)
    scale = mean / shape
    if method == "ML":
        try:
            with np.errstate(all="ignore"):
                fitted, _, fitted_scale = stats.gamma.fit(wet, shape, floc=0, scale=scale, method="MLE")
        except (ValueError, RuntimeError, FloatingPointError, OverflowError):
            fitted = fitted_scale = np.nan
        if np.isfinite(fitted) and np.isfinite(fitted_scale) and fitted > 0 and fitted_scale > 0:
            shape, scale = fitted, fitted_scale
    if not (np.isfinite(shape) and np.isfinite(scale) and 0 < shape <= MAX_SHAPE and scale > 0):
        return np.array([np.nan, np.nan])
    return np.array([shape, scale])


@process(
    label="SPI",
    group=Group.CLIMATE,
    palette=True,
    units=UnitRule.DIMENSIONLESS,
    statistic=StatisticRule.INSTANT,
    fields={"alpha": Field.STEP, "beta": Field.STEP, "prob_zero": Field.STEP},
    labels={"alpha": "Shape of the fit", "beta": "Scale of the fit", "prob_zero": "Share of dry totals"},
    display={"": {"stops": SPI_STOPS}},
    version="1",
)
def spi(data, alpha, beta, prob_zero):
    """The Standardized Precipitation Index of each total: how unusual it is for its calendar slot, in
    standard deviations of a normal distribution.

    ``data`` holds totals over the index's time scale, as the fit's were; ``alpha``,
    ``beta`` and ``prob_zero`` are the bands of an ``spi_fit`` product's output, a
    collection of calendar slots. Each total is compared with the distribution of its
    own slot: the probability of a total no larger — the share of dry totals, then the
    gamma distribution over the rest — is turned into the normal distribution's
    deviate, between -8.21 and 8.21. A step whose slot has no parameters has no index,
    nor has a place where the fit found no rain at all.
    """
    import xarray as xr
    from scipy import stats

    parameters = {"alpha": alpha, "beta": beta, "prob_zero": prob_zero}
    if not all(_by_slot(band) for band in parameters.values()):
        raise ValueError("The parameters are not a collection of calendar slot fits: they have no slot to match on")
    units = data.attrs.get("units")
    if not same_label(beta.attrs.get("units") or "", units or ""):
        raise ValueError(f"The fit is in {beta.attrs.get('units')!r}, the data in {units!r}: one unit, please")
    matched = {}
    for name, band in parameters.items():
        matched[name], missing = _matched_by_slot(band, data)
        if len(missing) == data.sizes["t"]:
            raise ValueError(f"The fit has no {missing[0]}")
        matched[name] = on_grid_of(data, matched[name], names=("the data", "the fit"))
    shape, scale, dry = matched["alpha"], matched["beta"], matched["prob_zero"]

    def cdf(x, a, b):
        return stats.gamma.cdf(x, a, loc=0, scale=b)

    def ppf(p):
        return stats.norm.ppf(p)

    wet = xr.apply_ufunc(cdf, data.where(data > 0), shape, scale, dask="parallelized", output_dtypes=[float])
    probability = xr.where(data > 0, dry + (1 - dry) * wet, dry).where(data.notnull())
    index = xr.apply_ufunc(ppf, probability, dask="parallelized", output_dtypes=[float])
    index = index.clip(-SPI_LIMIT, SPI_LIMIT).where(shape.notnull())
    index = index.transpose(*data.dims)
    index.name = data.name
    index.attrs = {**data.attrs, "units": "dimensionless"}
    return index


def decimal_years(times) -> np.ndarray:
    """Each of ``times`` (a pandas ``DatetimeIndex``) as a year and the fraction of it gone: 1 July 2001 is 2001.496."""
    import pandas as pd

    starts = pd.to_datetime({"year": times.year, "month": 1, "day": 1})
    ends = pd.to_datetime({"year": times.year + 1, "month": 1, "day": 1})
    gone = (times - pd.DatetimeIndex(starts)) / (pd.DatetimeIndex(ends) - pd.DatetimeIndex(starts))
    return np.asarray(times.year, dtype="float64") + np.asarray(gone, dtype="float64")


@process(
    label="Linear trend",
    group=Group.CLIMATE,
    palette=True,
    units=UnitRule.DIFFERENCE,
    statistic=StatisticRule.INSTANT,
    display={"": {"diverging": DIVERGING}},
    labels={"min_count": "Fewest values for a trend"},
    version="2",
)
def linear_trend(data, min_count: int = 3):
    """The change of each place per year: the slope of a straight line fitted to its values over time.

    The line is fitted by least squares against each step's date, in years, missing
    values left out. A trend of the years' means is fitted to a cube aggregated to
    years first; a trend of the months themselves, to a monthly cube. A place with fewer
    than ``min_count`` values, missing ones not counted, has no trend; it is two at the
    least, as one value has no slope. Its unit is a difference of the input's, per year.
    """
    from georiva.core.unit_utils import difference_unit

    fewest = max(int(min_count), 2)
    if data.sizes["t"] < fewest:
        raise ValueError(f"A trend is fitted to {fewest} or more time steps, and the data holds {data.sizes['t']}")
    dated = data.assign_coords(t=decimal_years(data.indexes["t"]))
    if dated.chunks is not None:
        dated = dated.chunk({"t": -1})
    slope = dated.polyfit(dim="t", deg=1, skipna=True).polyfit_coefficients.sel(degree=1, drop=True)
    slope = slope.where(dated.notnull().sum("t") >= fewest)
    slope.attrs = {**data.attrs, "units": difference_unit(data.attrs.get("units", ""))}
    slope.name = data.name
    return slope
