"""openEO's standard processes GeoRiva runs: openEO's descriptions, GeoRiva's implementations (ADR 0066 §2).

A reducer (``mean``, ``sum``, ``min``, ``max``) is called inside
``reduce_dimension``'s callback and reduces the dimension that callback names.
Attributes, ``units`` among them, are kept: each is in the unit of what it reduces.
"""

from __future__ import annotations

from .processes import Group, process


@process(
    standard=True,
    label="Reduce a dimension",
    group=Group.ARITHMETIC,
    palette=True,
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
    return getattr(data, method)(dim=dimension, skipna=ignore_nodata, keep_attrs=True)


@process(standard=True, reducer=True, label="Mean", group=Group.ARITHMETIC, palette=True)
def mean(data, ignore_nodata=True, dimension=None):
    return _reduce(data, "mean", ignore_nodata, dimension)


@process(id="sum", standard=True, reducer=True, label="Sum", group=Group.ARITHMETIC, palette=True)
def sum_(data, ignore_nodata=True, dimension=None):
    return _reduce(data, "sum", ignore_nodata, dimension)


@process(id="min", standard=True, reducer=True, label="Minimum", group=Group.ARITHMETIC, palette=True)
def min_(data, ignore_nodata=True, dimension=None):
    return _reduce(data, "min", ignore_nodata, dimension)


@process(id="max", standard=True, reducer=True, label="Maximum", group=Group.ARITHMETIC, palette=True)
def max_(data, ignore_nodata=True, dimension=None):
    return _reduce(data, "max", ignore_nodata, dimension)
