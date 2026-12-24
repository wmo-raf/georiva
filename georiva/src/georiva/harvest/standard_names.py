"""What a harvested or uploaded Variable measures, as a CF standard name (ADR 0066 §19).

A harvest's Variables come from an Upstream's arrays or assets, and an upload's from
the fields of a file, not from a plugin's collection spec, so nothing declared what
they measure and no product was suggested for them. A Variable is given the
``standard_name`` its array or file declares, where it declares one; otherwise the one
a well-known short name says — ECMWF's ``tp`` or ``2t``, GFS's ``temperature_2m``,
WeatherNext's ``10m_u_component_of_wind``, WRF's ``T2``. A name not known gets none: a
wrong standard name suggests products that make no sense. So does an amount's for a field that only
mentions precipitation: its type, its probability, a quality flag.

:func:`standard_name_for` is asked when a Variable is created; :func:`fill_standard_names`
fills those made before, from what was stored (its mapping's key, or its field's name in
the files; its unit), once, by a data migration. An operator's standard name is never changed.
"""

from __future__ import annotations

import re

#: Short names, as Upstreams spell their arrays and assets, and what each measures.
#: Precipitation is told apart by its unit (:func:`_precipitation`).
_KNOWN = {
    "air_temperature": ("2t", "t2", "t2m", "tmp2m", "temperature_2m", "2m_temperature", "air_temperature_2m", "tas"),
    # The ground's own temperature, as a model's surface energy balance has it: ECMWF's skin temperature.
    "surface_temperature": ("skt", "skin_temperature", "skin_temperature_surface", "tmpsfc", "ts"),
    "dew_point_temperature": ("2d", "d2m", "dpt2m", "dew_point_temperature_2m", "2m_dewpoint_temperature"),
    "relative_humidity": ("r2", "rh2m", "relative_humidity_2m", "2m_relative_humidity", "hurs"),
    "specific_humidity": ("q", "q2m", "specific_humidity_2m", "2m_specific_humidity", "huss"),
    "eastward_wind": ("10u", "u10", "ugrd10m", "wind_u_10m", "10m_u_component_of_wind", "uas"),
    "northward_wind": ("10v", "v10", "vgrd10m", "wind_v_10m", "10m_v_component_of_wind", "vas"),
    "wind_speed": ("10si", "si10", "wind_speed_10m", "10m_wind_speed", "sfcwind"),
    "wind_speed_of_gust": ("10fg", "fg10", "i10fg", "gust", "wind_gust_surface", "wind_gust_10m"),
    "air_pressure_at_mean_sea_level": (
        "msl",
        "prmsl",
        "mslp",
        "mean_sea_level_pressure",
        "pressure_reduced_to_mean_sea_level",
        "psl",
    ),
    "surface_air_pressure": ("sp", "pres_surface", "pressure_surface", "surface_pressure", "ps"),
    "cloud_area_fraction": ("tcc", "total_cloud_cover", "total_cloud_cover_atmosphere", "clt"),
    "atmosphere_mass_content_of_water_vapor": (
        "tcwv",
        "pwat",
        "precipitable_water",
        "precipitable_water_atmosphere",
        "total_column_water_vapour",
        "prw",
    ),
    "sea_surface_temperature": ("sst", "sea_surface_temperature"),
}
_BY_NAME = {name: standard for standard, names in _KNOWN.items() for name in names}

#: Precipitation, whatever window or level its name carries: ECMWF's ``tp``, GFS's
#: ``precipitation_surface``, WeatherNext's ``total_precipitation_6hr``, CHIRPS's ``precip``.
_PRECIPITATION = re.compile(r"^(tp|apcp|prate|pr|precip|precipitation|rain|rainfall|total_precipitation)(_.*)?$")

#: The part of precipitation a model's convection scheme makes: ECMWF's ``cp``, GFS's ``acpcp``.
_CONVECTIVE = re.compile(r"^(cp|acpcp|cprat|convective_precipitation|convective_rain)(_.*)?$")

#: What a field that only mentions precipitation says of it, and so holds instead: its kind, how likely
#: or how certain it is, or how it compares, none of them how much fell (#1077).
_ABOUT_IT = frozenset(
    (
        "type ptype category class code flag flags mask quality status source index count "
        "probability prob frequency freq fraction frac percent percentage pct ratio rank "
        "error uncertainty stddev std spread anomaly anomalies departure"
    ).split()
)

#: A unit per time: a rate, not an amount.
_RATE = re.compile(r"(/\s*(s|sec|h|hr|hour|d|day)\b)|((s|h|d|day)\s*\*?\*?\s*-1)|(s\^-1)")


def _short(key: str) -> str:
    """An array's or asset's key as its short name: its last path part, before any Selection."""
    key = str(key or "").split("[", 1)[0].split("?", 1)[0]
    return key.rstrip("/").rsplit("/", 1)[-1].strip().lower().replace("-", "_").replace(" ", "_")


#: The dimensions an amount of precipitation is in; a rate's are these per time.
_WATER = ("[length]", "[mass] / [length] ** 2")


def _measures_water(unit: str) -> bool:
    """Whether ``unit`` can be an amount or a rate of precipitation: a depth, a mass per area, or either
    per time. True when none is stated, or none GeoRiva can read: then the name alone is gone by."""
    from georiva.core.unit_utils import UNITLESS, ureg

    unit = str(unit or "").strip()
    if unit.lower() in ("", "-", "none"):
        return True
    if unit.lower() in UNITLESS:
        return False
    # "mm/3h" is per three hours, which pint reads as a third, times hours.
    unit = re.sub(r"/\s*\d+\s*(?=[A-Za-z])", "/", unit)
    try:
        stated = ureg(unit)
        return any(stated.check(kind) or stated.check(f"{kind} / [time]") for kind in _WATER)
    except Exception:  # Whatever pint raises for text that is no unit, a syntax error's among them.
        return True


def _precipitation(short: str, unit: str, kind: str = "precipitation") -> str:
    """The standard name of precipitation called ``short``, in ``unit``; empty for a field that holds
    something about it rather than how much there is."""
    if _ABOUT_IT & set(short.split("_")) or not _measures_water(unit):
        return ""
    return f"{kind}_flux" if _RATE.search(str(unit or "").lower()) else f"{kind}_amount"


def guess(key: str, unit: str = "") -> str:
    """The standard name a well-known short name ``key`` says, in ``unit``; empty when it says none."""
    short = _short(key)
    if not short:
        return ""
    if short in _BY_NAME:
        return _BY_NAME[short]
    if _CONVECTIVE.match(short):
        return _precipitation(short, unit, "convective_precipitation")
    if _PRECIPITATION.match(short):
        return _precipitation(short, unit)
    return ""


def standard_name_for(key: str, *, declared: str = "", unit: str = "", transform: str = "", components=()) -> str:
    """What a harvested or uploaded Variable measures: the standard name its array or file declares, else
    the one its short name says. A vector's (ADR 0048) is its two winds' speed or direction, when both are
    winds."""
    declared = str(declared or "").strip()
    if declared and re.fullmatch(r"[a-z][a-z0-9_]*", declared):
        return declared
    if components:
        winds = {guess(part) for part in components}
        if winds == {"eastward_wind", "northward_wind"}:
            return "wind_speed" if transform == "vector_magnitude" else "wind_from_direction"
        return ""
    return guess(key, unit)


def fill_standard_names(variable_model, mapping_model) -> int:
    """Give each Variable without a standard name the one its name says — a harvested one's mapping key,
    another's field in the files (its primary source), else its slug; for a vector, its two components —
    and how many were filled. The models are given so a migration passes its historical ones; nothing is
    fetched."""
    filled = 0
    keys = dict(mapping_model.objects.values_list("variable_id", "asset_key"))
    blank = variable_model.objects.filter(standard_name="")
    for variable in blank.select_related("source_unit"):
        components = _components(variable.sources)
        unit = variable.source_unit.symbol if variable.source_unit_id else ""
        name = standard_name_for(
            keys.get(variable.pk) or _primary(variable.sources) or variable.slug,
            unit=unit,
            transform=variable.transform_type,
            components=components,
        )
        if name:
            variable.standard_name = name
            variable.save(update_fields=["standard_name"])
            filled += 1
    return filled


def _primary(sources) -> str:
    """The name of a Variable's one field in the files, as its primary source says; empty for none."""
    for source in sources or []:
        kind = getattr(source, "block_type", None) or (source.get("type") if isinstance(source, dict) else None)
        value = getattr(source, "value", None) if not isinstance(source, dict) else source.get("value")
        if kind == "primary" and value:
            return str(value.get("source_name") or "")
    return ""


def _components(sources) -> tuple:
    """A vector Variable's u and v, by their names in the store; empty for any other Variable."""
    named = {}
    for source in sources or []:
        kind = getattr(source, "block_type", None) or (source.get("type") if isinstance(source, dict) else None)
        value = getattr(source, "value", None) if not isinstance(source, dict) else source.get("value")
        if kind in ("u_component", "v_component") and value:
            named[kind] = str(value.get("source_name") or "")
    return (named["u_component"], named["v_component"]) if len(named) == 2 else ()
