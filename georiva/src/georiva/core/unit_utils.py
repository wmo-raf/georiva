# This file is heavily inspired by the MetPy (metpy.units) library, which is licensed under the BSD 3-Clause License.

import contextlib
import math
import re
from dataclasses import dataclass
from functools import lru_cache

import numpy as np
import pint
from django.core.exceptions import ValidationError
from django.utils.translation import gettext_lazy as _
from pint.util import ParserHelper

_base_unit_of_dimensionality = {
    "[pressure]": "Pa",
    "[temperature]": "K",
    "[dimensionless]": "",
    "[length]": "m",
    "[speed]": "m s**-1",
}


def _fix_udunits_powers(string):
    """Replace UDUNITS-style powers (m2 s-2) with exponent symbols (m**2 s**-2)."""
    return _UDUNIT_POWER.sub("**", string)


def _fix_udunits_div(string):
    return "s**-1" if string == "/s" else string


def _fix_zero_to_one(string):
    """GRIB's unit of a fraction, "(0 - 1)", is a range: not a subtraction, which would be a factor of -1."""
    return "dimensionless" if _ZERO_TO_ONE.fullmatch(string) else string


_ZERO_TO_ONE = re.compile(r"\s*(0\s*-\s*1|\(\s*0\s*-\s*1\s*\))\s*")

# Fix UDUNITS-style powers, percent signs, and ill-defined units
_UDUNIT_POWER = re.compile(
    r"(?<=[A-Za-z\)])(?![A-Za-z\)])"
    r"(?<![0-9\-][eE])(?<![0-9\-])(?=[0-9\-])"
)
_unit_preprocessors = [
    _fix_zero_to_one,
    _fix_udunits_powers,
    lambda string: string.replace("%", "percent"),
    _fix_udunits_div,
]


def setup_registry(reg):
    """Set up a given registry with MetPy's default tweaks and settings."""
    reg.autoconvert_offset_to_baseunit = True

    # For Pint 0.18.0, need to deal with the fact that the wrapper isn't forwarding on setting
    # the attribute.
    with contextlib.suppress(AttributeError):
        reg.get().autoconvert_offset_to_baseunit = True

    for pre in _unit_preprocessors:
        if pre not in reg.preprocessors:
            reg.preprocessors.append(pre)

    # Define commonly encountered units not defined by pint
    reg.define("degrees_north = degree = degrees_N = degreesN = degree_north = degree_N = degreeN")
    reg.define("degrees_east = degree = degrees_E = degreesE = degree_east = degree_E = degreeE")
    reg.define("dBz = 1e-18 m^3; logbase: 10; logfactor: 10 = dBZ")

    # Alias geopotential meters (gpm) to just meters
    reg.define("@alias meter = gpm")

    # Geopotential decametre (gpdam) — the unit ECMWF charts plot geopotential
    # height in (1 gpdam = 10 gpm). Defined explicitly because pint has no
    # decametre alias to hang it off.
    reg.define("gpdam = 10 * meter")

    # Geopotential Φ is a specific energy (J/kg = m²/s²). Naming the dimension
    # lets the geopotential context below bridge it to [length].
    reg.define("[specific_enthalpy] = [energy] / [mass]")

    # custom contexts

    # Define a context for precipitation
    precipitation = pint.Context("precipitation")

    # Precipitation amount
    # 1 mm of rainfall = 1 kg/m² for water
    # Forward transformation (mm -> kg/m²)
    precipitation.add_transformation("[length]", "[mass] / [length] ** 2", lambda reg, x: x * reg("kg/m^2") / reg("mm"))

    # Reverse transformation (kg/m² -> mm)
    precipitation.add_transformation("[mass] / [length] ** 2", "[length]", lambda reg, x: x * reg("mm") / reg("kg/m^2"))

    # Precipitation Rate
    # Forward transformation (mm/h -> kg/m²/h)
    precipitation.add_transformation(
        "[length] / [time]", "[mass] / [length] ** 2 / [time]", lambda reg, x: x * reg("kg/m^2/h") / reg("mm/h")
    )

    # Reverse transformation (kg/m²/h -> mm/h)
    precipitation.add_transformation(
        "[mass] / [length] ** 2 / [time]", "[length] / [time]", lambda reg, x: x * reg("mm/h") / reg("kg/m^2/h")
    )

    reg.add_context(precipitation)

    # Define a context for geopotential <-> geopotential height
    geopotential = pint.Context("geopotential")

    # Geopotential height Z = Φ / g, with g = standard gravity (9.80665 m/s²).
    # This bridges specific energy ([length]²/[time]²) to length, which pint
    # otherwise refuses as dimensionally inconsistent. Combined with the gpdam
    # unit, m²/s² → gpdam divides by g then by 10 in a single conversion.
    geopotential.add_transformation("[length] ** 2 / [time] ** 2", "[length]", lambda reg, x: x / reg("9.80665 m/s**2"))
    geopotential.add_transformation("[length]", "[length] ** 2 / [time] ** 2", lambda reg, x: x * reg("9.80665 m/s**2"))

    reg.add_context(geopotential)

    # Geopotential height conversion is physically unambiguous (it only ever
    # fires for m²/s² <-> length), so enable it globally — callers of
    # affine_conversion need not name the context. Precipitation stays
    # opt-in because mm <-> kg/m² is genuinely ambiguous.
    reg.enable_contexts("geopotential")

    return reg


# Make our modifications using pint's application registry--which allows us to better
# interoperate with other libraries using Pint. It is held itself, not through pint's wrapper,
# which stands for whatever registry was set last: xclim sets its own while it is imported,
# and a conversion in another thread meanwhile would find none of ours (#1077).
ureg = setup_registry(pint.get_application_registry().get())


class NotAUnit(ValueError):
    """A symbol no value can be in. ``str()`` of it is an operator-readable reason."""


@dataclass(frozen=True)
class StatedUnit:
    """What a unit symbol says: a value ``x`` in it is ``x · factor`` in ``unit``.

    CF and UDUNITS allow a factor in a unit, as in "0.1 mm" or "1e-3 kg m-2". It is
    kept apart from the pint unit, never multiplied into a Quantity: with an offset
    unit (°C) pint would go through kelvin.
    """

    factor: float
    unit: pint.Unit

    @classmethod
    def of(cls, symbol: str) -> "StatedUnit":
        """What ``symbol`` says; :class:`NotAUnit` when it names no unit, or has a
        factor that is not a positive number."""
        try:
            text = symbol
            for preprocessor in ureg.preprocessors:
                text = preprocessor(text)
            parsed = ParserHelper.from_string(text, ureg.non_int_type)
            if parsed.scale == 1:
                unit = ureg.parse_units(symbol)
            else:
                unit = ureg.parse_units(" * ".join(f"({name}) ** ({power})" for name, power in parsed.items()))
        except Exception as e:  # Whatever pint and Python's tokenizer raise for text that is no unit.
            raise NotAUnit(f"'{symbol}' is not a unit pint knows ({e}).") from None
        factor = float(parsed.scale)
        if not (factor > 0 and math.isfinite(factor)):
            raise NotAUnit(f"'{symbol}' has a factor of {factor:g}; only a positive factor makes a unit.")
        return cls(factor, unit)

    def __str__(self):
        return str(self.unit) if self.factor == 1 else f"{significant(self.factor):.12g} {self.unit}"


def validate_unit(unit):
    """Check if a unit is valid."""
    try:
        StatedUnit.of(unit)
    except NotAUnit as e:
        raise ValidationError(
            _("'%(unit)s' cannot be used as a unit: %(why)s"), params={"unit": unit, "why": str(e)}
        ) from None


TEMPERATURE_UNITS = [
    "degree_Celsius",
    "celsius",
    "degC",
    "degreeC",
    "°C",
    "degree_Fahrenheit",
    "fahrenheit",
    "degF",
    "degreeF",
    "°F",
    "degree_Kelvin",
    "kelvin",
    "degK",
    "degreeK",
    "K",
    "°K",
    "degree_Rankine",
    "rankine",
    "degR",
    "degreeR",
    "°R",
]


class ConversionRefused(ValueError):
    """A conversion a Variable may not be served through (ADR 0046 §4, §6).

    ``str()`` of it is an operator-readable reason.
    """


#: How closely ``f(2)`` must match ``offset + 2·scale`` for a conversion to count as affine.
_AFFINE_TOLERANCE = 1e-9

#: The significant digits a converted number people read is rounded to.
SIGNIFICANT_DIGITS = 12


def significant(value: float) -> float:
    """``value`` without the float dust of a conversion: 300 K reads 26.85 °C,
    not 26.850000000000023 — rounded to :data:`SIGNIFICANT_DIGITS` significant digits."""
    return float(f"{value:.{SIGNIFICANT_DIGITS}g}")


@dataclass(frozen=True)
class Conversion:
    """``value · scale + offset``: raw values (in a source unit) into ``unit``.

    The one place a conversion's arithmetic lives (ADR 0046 §4, §5): a number
    people read goes :meth:`forward` and comes back :meth:`inverse`, a spread
    (a standard deviation) by :meth:`spread`, and an array by :meth:`apply`.
    """

    scale: float = 1.0
    offset: float = 0.0
    #: The unit the converted values are in; empty when nobody stated one.
    unit: str = ""

    @classmethod
    def between(cls, source_symbol: str, unit_symbol: str, *, water: bool = False) -> "Conversion":
        """Values in ``source_symbol`` into ``unit_symbol``; see :func:`affine_conversion`."""
        return affine_conversion(source_symbol, unit_symbol, water=water)

    @property
    def is_identity(self) -> bool:
        return self.scale == 1.0 and self.offset == 0.0

    def forward(self, value):
        """A raw number converted; ``None`` stays ``None``."""
        if value is None:
            return None
        return significant(value * self.scale + self.offset)

    def inverse(self, value):
        """A converted number as raw; ``None`` stays ``None``."""
        if value is None:
            return None
        return significant((value - self.offset) / self.scale)

    def spread(self, value):
        """A difference of raw values — a standard deviation — converted: by the
        scale alone, which is positive (ADR 0046 §7); ``None`` stays ``None``."""
        if value is None:
            return None
        return significant(value * abs(self.scale))

    def apply(self, data):
        """An array of raw values (numpy, xarray, lazy or not) converted, unrounded."""
        if self.is_identity:
            return data
        return data * self.scale + self.offset

    def array(self, data: np.ndarray) -> np.ndarray:
        """A float32 numpy array converted, still float32."""
        if self.is_identity:
            return data
        return (data * np.float32(self.scale) + np.float32(self.offset)).astype(np.float32)

    @property
    def cf_attributes(self) -> dict:
        """The conversion as CF attributes on an array of raw values (ADR 0046
        §18): a CF reader decodes ``raw · scale_factor + add_offset`` into ``units``."""
        return {"scale_factor": self.scale, "add_offset": self.offset, "units": self.unit}


def affine_conversion(source_symbol: str, served_symbol: str, *, water: bool = False) -> Conversion:
    """The :class:`Conversion` such that ``served = raw·scale + offset`` (ADR 0046 §4).

    Computed with pint as ``offset = f(0)`` and ``scale = f(1) − f(0)``, and
    checked with ``f(2) = offset + 2·scale``, between the units without their
    factors; a factor in either symbol ("0.1 mm") then scales the result. Refused — :class:`ConversionRefused`
    — when the units are of different dimensions, when the conversion is not
    affine (dBZ), when the scale is not positive, and when it is ``kg m-2 ↔ mm``
    (or a rate of them) and ``water`` is not set. ``water`` enables the
    ``precipitation`` context for this computation only.
    """
    if source_symbol == served_symbol:
        return Conversion(1.0, 0.0, served_symbol)
    try:
        source, served = StatedUnit.of(source_symbol), StatedUnit.of(served_symbol)
    except NotAUnit as e:
        raise ConversionRefused(str(e)) from None

    def f(x):
        return float(ureg.Quantity(x, source.unit).to(served.unit).magnitude)

    def at_0_1_2():
        return f(0), f(1), f(2)

    try:
        if water:
            with ureg.context("precipitation"):
                at = at_0_1_2()
        else:
            at = at_0_1_2()
    except pint.errors.DimensionalityError:
        if not water and _converts_as_water(f):
            raise ConversionRefused(
                f"{source_symbol} → {served_symbol} holds only for water. "
                "Set the water flag if this Variable's values are water."
            ) from None
        raise ConversionRefused(
            f"Cannot convert from {source_symbol} to {served_symbol}: incompatible dimensions."
        ) from None
    except pint.errors.PintError as e:
        raise ConversionRefused(f"Cannot convert from {source_symbol} to {served_symbol}: {e}.") from None

    offset, scale = at[0], at[1] - at[0]
    expected = offset + 2 * scale
    if abs(at[2] - expected) > _AFFINE_TOLERANCE * max(1.0, abs(at[2]), abs(expected)):
        raise ConversionRefused(
            f"{source_symbol} → {served_symbol} is not a linear conversion (a scale and an offset), "
            "so it cannot be served."
        )
    if not scale > 0:
        raise ConversionRefused(
            f"{source_symbol} → {served_symbol} has a scale of {scale:g}; only a positive scale can be served."
        )
    scale, offset = scale * source.factor / served.factor, offset / served.factor
    # Rounded where it is made, so every reader — the read module, Titiler,
    # Martin's SQL, STAC and CF — gets 1.8 and 32 rather than 1.7999999999999972.
    return Conversion(significant(scale), significant(offset), served_symbol)


@lru_cache(maxsize=8)
def unit_kinds(symbols: tuple[str, ...]) -> dict[str, str]:
    """``{symbol: kind}``: two units of one kind can be shown as each other, for a list of units to be cut to
    those that fit. Water's bridge counts, ticked or not: the list offers mm for a kg m-2, and the save says
    what the tick is for. A unit that converts to no other is a kind of its own."""
    kinds: dict[str, str] = {}
    for symbol in symbols:
        found = dict.fromkeys(kinds.values())
        kinds[symbol] = next((kind for kind in found if _converts_both_ways(kind, symbol)), symbol)
    return kinds


def _converts_both_ways(one: str, other: str) -> bool:
    try:
        affine_conversion(one, other, water=True)
        affine_conversion(other, one, water=True)
    except ConversionRefused:
        return False
    return True


def units_offered() -> list:
    """Every unit by name, each with its ``kind`` (:func:`unit_kinds`), for a form to offer."""
    from georiva.core.models import Unit

    units = list(Unit.objects.order_by("name"))
    kinds = unit_kinds(tuple(unit.symbol for unit in units))
    for unit in units:
        unit.kind = kinds[unit.symbol]
    return units


def units_offered_json() -> list[dict]:
    """:func:`units_offered`, for a page's script."""
    return [{"id": unit.pk, "name": unit.name, "symbol": unit.symbol, "kind": unit.kind} for unit in units_offered()]


def same_quantity_conversion(source_symbol: str, unit_symbol: str, *, water: bool = False) -> Conversion:
    """:func:`affine_conversion`, refused also when the two units are of
    different dimensions — the only bridge between quantities it crosses is
    water's, mm ↔ kg m-2 (and their rates), and only with ``water`` set.

    The registry's global geopotential context makes every m²/s² a length
    through standard gravity, which serves geopotential in gpdam. But J/kg is
    m²/s² too, so that bridge also makes CAPE a depth (#809): a conversion
    between two units chosen for their *look* — a Style template's onto a
    Variable's — must not cross it.
    """
    try:
        source, served = StatedUnit.of(source_symbol).unit, StatedUnit.of(unit_symbol).unit
    except NotAUnit:
        source = served = None  # affine_conversion says why
    if source is not None and source.dimensionality != served.dimensionality:
        across = (source / served).dimensionality
        if across not in (_WATER_DENSITY.dimensionality, (1 / _WATER_DENSITY).dimensionality):
            raise ConversionRefused(
                f"{source_symbol} and {unit_symbol} measure different quantities, so one cannot be shown as the other."
            )
    return affine_conversion(source_symbol, unit_symbol, water=water)


#: Water's mass per volume: what divides a depth from a mass per area.
_WATER_DENSITY = ureg("kg/m^3").units


def _converts_as_water(f) -> bool:
    try:
        with ureg.context("precipitation"):
            f(1)
    except pint.errors.PintError:
        return False
    return True


#: What a field's own name says when its values are water (ADR 0046 §6): precipitation,
#: snowfall or runoff water equivalent, or column water. kg m-2 is also an aerosol's or
#: ozone's column load, so only a name like these proposes the flag.
_WATER_WORDS = re.compile(
    r"\b(precipitation|precip|rain|rainfall|snowfall|runoff|water equivalent|column (integrated )?water)\b"
)


def proposes_water(*names: str) -> bool:
    """Whether any of a field's names — its key or path, title, standard name —
    says its values are water: the Water flag every creation path proposes, for
    the operator to confirm (ADR 0046 §6)."""
    return any(_WATER_WORDS.search(re.sub(r"[_/.\-]+", " ", name.lower())) for name in names if name)


def is_angle(symbol) -> bool:
    """Whether ``symbol`` is a plain angle's: degrees or radians. GRIB's "Degree true", clockwise from
    north, is one; a latitude's or longitude's own degrees (``degrees_north``) are not."""
    said = re.sub(r"[\s_]+true$", "", str(symbol or "").strip().lower())
    try:
        return StatedUnit.of(said).unit in (ureg.degree, ureg.radian)
    except NotAUnit:
        return False


#: Symbols of a quantity with no unit: a legend or a summary prints nothing for them.
UNITLESS = frozenset({"", "1", "-", "dimensionless", "none", "unitless"})


def shown_unit(symbol) -> str:
    """``symbol`` as a legend or a summary prints it beside a value: nothing for a quantity with no unit
    ("≤ -1.5", not "≤ -1.5 dimensionless")."""
    symbol = str(symbol or "").strip()
    return "" if symbol.lower() in UNITLESS else symbol


def same_unit(a: str, b: str) -> bool:
    """Whether two unit symbols name the same unit ('kelvin' and 'K' do; '0.1 mm' and 'mm' do not)."""
    try:
        one, other = StatedUnit.of(a), StatedUnit.of(b)
        return one.unit == other.unit and math.isclose(one.factor, other.factor)
    except NotAUnit:
        return a.strip().lower() == b.strip().lower()


def has_factor(symbol: str) -> bool:
    """Whether a unit symbol carries a factor, as "0.1 mm" does; not for one that names no unit."""
    try:
        return StatedUnit.of(symbol).factor != 1
    except NotAUnit:
        return False


def differ_in_size(a: str, b: str) -> bool:
    """Whether two symbols are units of one quantity in different sizes: Mm and mm, but not K and kelvin,
    nor two symbols of which either is no unit or which measure different things."""
    try:
        conversion = affine_conversion(a, b)
    except ConversionRefused:
        return False
    return not math.isclose(conversion.scale, 1.0)


def difference_unit(symbol: str) -> str:
    """The unit a difference of values in ``symbol`` is in (ADR 0046 §7).

    A unit with an offset from its base — °C, °F — has a delta unit of its own
    (``delta_degC``), which converts by scale alone; a factor stays ("0.1 °C"
    differs in "0.1 delta_degree_Celsius"). Any other unit is its own
    difference unit: a difference of K is K, of mm is mm. A symbol pint does not
    know is returned as it is.
    """
    try:
        stated = StatedUnit.of(symbol)
        zero = ureg.Quantity(0, stated.unit).to_base_units().magnitude
    except (NotAUnit, pint.errors.PintError):
        return symbol
    if zero == 0:
        return symbol
    if stated.factor == 1:
        return f"delta_{symbol}"
    return str(StatedUnit(stated.factor, ureg.Unit(f"delta_{stated.unit}")))
