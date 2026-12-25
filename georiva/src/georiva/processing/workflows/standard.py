"""openEO's standard processes GeoRiva runs: openEO's descriptions, GeoRiva's implementations (ADR 0066 §2).

Arithmetic (``subtract``, ``divide``) takes a field or a number on each side and
says the unit of its result (ADR 0046 §7): a difference of two fields in one unit
is in that unit's difference unit, a ratio of them has none. Two fields are
combined only on the same grid (to within the rounding of its coordinates) and in the
same unit for a difference; nothing is regridded or converted on the way.

A reducer (``mean``, ``sum``, ``min``, ``max``) is called inside
``reduce_dimension``'s callback and reduces the dimension that callback names.
Attributes, ``units`` among them, are kept: each is in the unit of what it reduces.
"""

from __future__ import annotations

import re

import numpy as np

from .load import on_grid_of
from .processes import Field, Group, StatisticRule, UnitRule, process


@process(
    standard=True,
    label="Reduce a dimension",
    group=Group.ARITHMETIC,
    # Offered through its reducers: "Mean over time" is a reduction over t by the mean.
    palette=False,
    statistic=StatisticRule.REDUCER,
    fields={"dimension": Field.HIDDEN, "context": Field.HIDDEN},
)
def reduce_dimension(data, reducer, dimension, context=None):
    """``reducer`` applied along ``dimension``, which goes.

    The reducer is a callback graph whose ``data`` parameter is the values along the
    dimension; it is handed the whole cube and the dimension's name, and reduces
    that dimension only.
    """
    if dimension not in data.dims:
        raise ValueError(f"The cube has no dimension {dimension!r}; it has {list(data.dims)}")
    reduced = reducer(named_parameters={"data": data, "context": context, "dimension": dimension})
    reduced.attrs = dict(data.attrs)
    return reduced


def _reduce(data, method: str, ignore_nodata: bool, dimension):
    if dimension is None:
        raise ValueError(f"{method} reduces a cube along a dimension; call it inside reduce_dimension")
    # A sum of nothing is no value, not nought: a place missing every step stays missing.
    extra = {"min_count": 1} if method == "sum" and ignore_nodata else {}
    return getattr(data, method)(dim=dimension, skipna=ignore_nodata, keep_attrs=True, **extra)


@process(standard=True, reducer=True, label="Mean", group=Group.ARITHMETIC, palette=True)
def mean(data, ignore_nodata=True, dimension=None):
    return _reduce(data, "mean", ignore_nodata, dimension)


@process(id="sum", standard=True, reducer=True, label="Sum", group=Group.ARITHMETIC, palette=True, version="2")
def sum_(data, ignore_nodata=True, dimension=None):
    return _reduce(data, "sum", ignore_nodata, dimension)


@process(id="min", standard=True, reducer=True, label="Minimum", group=Group.ARITHMETIC, palette=True)
def min_(data, ignore_nodata=True, dimension=None):
    return _reduce(data, "min", ignore_nodata, dimension)


@process(id="max", standard=True, reducer=True, label="Maximum", group=Group.ARITHMETIC, palette=True)
def max_(data, ignore_nodata=True, dimension=None):
    return _reduce(data, "max", ignore_nodata, dimension)


def _fields(x, y):
    """``x`` and ``y``, and their units (``None``: a number), with two fields checked to lie on one grid and
    given one set of coordinates."""
    import xarray as xr

    x_units = x.attrs.get("units", "") if isinstance(x, xr.DataArray) else None
    y_units = y.attrs.get("units", "") if isinstance(y, xr.DataArray) else None
    if x_units is not None and y_units is not None:
        y = on_grid_of(x, y)
        for dim in set(x.dims) & set(y.dims):
            if not x[dim].equals(y[dim]):
                raise ValueError(f"The two fields do not hold the same steps along {dim}")
    return x, y, x_units, y_units


def _with_attrs(result, x, y, units):
    import xarray as xr

    if not isinstance(result, xr.DataArray):
        return result
    source = x if isinstance(x, xr.DataArray) else y
    result.attrs = {**source.attrs, "units": units}
    return result


@process(
    standard=True,
    label="Subtract",
    group=Group.ARITHMETIC,
    palette=True,
    units=UnitRule.DIFFERENCE,
    fields={"x": Field.STEP, "y": Field.STEP},
)
def subtract(x, y):
    from georiva.core.unit_utils import difference_unit

    x, y, x_units, y_units = _fields(x, y)
    if x_units is not None and y_units is not None and not same_label(x_units, y_units):
        raise ValueError(f"A field in {y_units} cannot be subtracted from one in {x_units}")
    result = x - y
    if x_units is not None and y_units is not None:
        return _with_attrs(result, x, y, difference_unit(x_units))
    return _with_attrs(result, x, y, x_units if x_units is not None else y_units)


@process(
    standard=True,
    label="Divide",
    group=Group.ARITHMETIC,
    palette=True,
    units=UnitRule.DIMENSIONLESS,
    fields={"x": Field.STEP, "y": Field.STEP},
)
def divide(x, y):
    """openEO's division, but for a division by zero: a raster holds no infinity, so it is no value (null)."""
    x, y, x_units, y_units = _fields(x, y)
    with np.errstate(divide="ignore", invalid="ignore"):
        result = x / y
    if hasattr(result, "where"):
        result = result.where(np.isfinite(result))
    return _with_attrs(result, x, y, ratio_unit(x_units, y_units))


def ratio_unit(x_units, y_units) -> str:
    """The unit of ``x / y``, given each side's (``None``: a number). A divisor's own factor
    ("0.1 mm") divides with it, and so does each of its terms: K over kg m-2 is K/(kg m-2)."""
    from georiva.core.unit_utils import has_factor

    if y_units is None:
        return x_units or ""
    whole = "/" in y_units or has_factor(y_units) or _divides_in_part(y_units)
    denominator = f"({y_units})" if whole else y_units
    if x_units is None:
        return f"1/{denominator}" if y_units else ""
    return "dimensionless" if same_label(x_units, y_units) else f"{x_units}/{denominator}"


def _divides_in_part(divisor: str) -> bool:
    """Whether ``divisor``, written after a slash without brackets, is not read as one: "1/kg m-2" is m-2 per kg.
    Not for one that names no unit: its label stays as it is."""
    from georiva.core.unit_utils import NotAUnit, StatedUnit

    try:
        return StatedUnit.of(f"1/{divisor}") != StatedUnit.of(f"1/({divisor})")
    except NotAUnit:
        return False


#: A divisor in brackets, which ratio_unit once wrote without them. One with a slash always had them.
_BRACKETED_DIVISOR = re.compile(r"/\(([^()/]+)\)")


def once_labelled(units: str, label: str) -> bool:
    """Whether ``label`` is what a ratio now labelled ``units`` was labelled before its divisor was put in
    brackets ("K/kg m-2" for K/(kg m-2), #1079): it reads as another unit, but was written for this one."""
    return len(label) < len(units) and _unbracketed(label) == _unbracketed(units)


def _unbracketed(label: str) -> str:
    return _BRACKETED_DIVISOR.sub(r"/\1", label)


def same_label(a: str, b: str) -> bool:
    """Whether two fields' units are one: the same symbol, or one ratio's as it is labelled now and as an
    output Variable made before still has it (:func:`once_labelled`)."""
    return a == b or once_labelled(a, b) or once_labelled(b, a)
