"""Applying a Style template to a Variable (#791).

A template is levels and band colours in the unit it declares; a Variable
style is stops in the Variable's source unit (ADR 0046 §3). Applying one
writes the other once, as a stepped snapshot the operator then owns (ADR
0022): each band becomes two stops sharing its boundaries, converted through
the same positive-affine check a Variable's own units pass, water flag
included. Nothing links back — editing the style never touches the template,
and a template edited later never touches the style.

The template also recommends an encoding: a range from its first to its last
level, and a curve (#787). That is only ever a proposal here. A Variable's
range and curve are shared by all its styles, so only a default style may
propose them, and only an explicit confirmation sets them
(:func:`accept_encoding`). Whichever encoding ends up in force,
:func:`warnings` says which bands it starves of codes and which levels it
clips.
"""

from dataclasses import dataclass

from django.core.exceptions import ValidationError
from django.db import transaction
from django.utils.text import slugify
from django.utils.translation import gettext as _

from georiva.core.machine_plane.colour_table import CODES, encode, encoding_curve
from georiva.core.models import AreaStyle, Variable, VariableStyle
from georiva.core.models.visualization import AppliedStyle, band_stops
from georiva.core.unit_utils import Conversion, ConversionRefused, same_quantity_conversion
from georiva.utils.slugs import free_slug

#: A band given fewer codes than this is drawn as a sliver, or not at all.
MIN_BAND_CODES = 2

__all__ = [
    "MIN_BAND_CODES",
    "ConversionRefused",
    "Encoding",
    "accept_encoding",
    "apply_template",
    "area_style_of",
    "choose_sum_ramp",
    "conversion",
    "current_encoding",
    "drop_area_style",
    "new_style",
    "proposed_encoding",
    "save_area_edit",
    "save_edit",
    "start_area_from_ramp",
    "start_area_from_template",
    "take_edit",
    "template_stops",
    "unique_style_slug",
    "warnings",
]


@dataclass(frozen=True)
class Encoding:
    """A Variable's range and curve: stored (source-unit) bounds and a ``scale_type``.

    Shaped like the Variable fields it stands for, so
    :func:`~georiva.core.machine_plane.colour_table.encoding_curve` resolves it
    as it would the Variable.
    """

    value_min: float
    value_max: float
    scale_type: str


def conversion(template, variable) -> Conversion:
    """Values in ``template``'s unit into ``variable``'s source unit, or
    :class:`ConversionRefused` with the reason it is not offered.

    Only between units of one quantity, water's bridge aside (#809): a
    template drawn for CAPE in J/kg is no rainfall template, though the
    registry's geopotential context would carry J/kg into mm.
    """
    return same_quantity_conversion(template.unit.symbol, variable.source_unit.symbol, water=variable.water)


def template_stops(template, variable) -> list:
    """The template's bands as stepped stops in ``variable``'s source unit:
    each band two stops, at its lower and upper level, in the band's colour."""
    return band_stops(template.levels, template.colors, conversion(template, variable).forward)


def current_encoding(variable) -> Encoding:
    return Encoding(variable.value_min, variable.value_max, variable.scale_type)


def proposed_encoding(template, variable) -> Encoding:
    """The range from the template's first to its last level, converted, and
    its recommended curve — or linear, where the curve is ``log`` and the
    converted range does not start above zero, which ``log`` cannot encode."""
    convert = conversion(template, variable).forward
    value_min, value_max = convert(template.levels[0]), convert(template.levels[-1])
    scale_type = template.scale_type
    if scale_type == Variable.ScaleType.LOG and value_min <= 0:
        scale_type = Variable.ScaleType.LINEAR
    return Encoding(value_min, value_max, scale_type)


def _band_label(low, high, unit) -> str:
    return f"{low:g}–{high:g} {unit}"


def warnings(template, variable, encoding: Encoding) -> list[str]:
    """What ``encoding`` does to ``template``'s bands on ``variable``, as
    sentences naming them: bands with fewer than :data:`MIN_BAND_CODES` of the
    256 codes, and levels outside the range, which are clipped.

    A band wholly outside the range is reported by its levels only.
    """
    convert = conversion(template, variable).forward
    vmin, vmax = encoding.value_min, encoding.value_max
    curve = encoding_curve(encoding)
    unit = template.unit.symbol
    levels = template.levels

    def outside(value):
        return value < vmin or value > vmax

    starved = []
    for low, high in zip(levels, levels[1:], strict=False):
        stored_low, stored_high = convert(low), convert(high)
        if stored_high <= vmin or stored_low >= vmax:
            continue
        codes = encode(stored_high, vmin, vmax, curve) - encode(stored_low, vmin, vmax, curve)
        if codes < MIN_BAND_CODES:
            starved.append(_band_label(low, high, unit))
    clipped = [f"{level:g}" for level in levels if outside(convert(level))]

    messages = []
    if starved:
        messages.append(
            f"These bands get fewer than {MIN_BAND_CODES} of the {CODES} codes under the "
            f"{curve} encoding of this range, so they will barely show on the map: {', '.join(starved)}."
        )
    if clipped:
        messages.append(
            f"These levels fall outside the Variable's range and will be clipped: {', '.join(clipped)} {unit}."
        )
    return messages


def unique_style_slug(variable, name) -> str:
    """A slug for a new style, unique within the variable.

    The slug is the machine-plane selector (ADR 0023), so it is minted once
    from the name and never edited.
    """
    return free_slug(slugify(name) or "style", set(variable.styles.values_list("slug", flat=True)))


def new_style(variable, name, **fields) -> VariableStyle:
    """An unsaved style on ``variable``: its slug minted from ``name``, the
    default when it is the Variable's first."""
    return VariableStyle(
        variable=variable,
        name=name,
        slug=unique_style_slug(variable, name),
        is_default=variable.new_style_is_default,
        **fields,
    )


def _use_ramp(style, ramp, *, mode, steps):
    """Remake ``style`` from ``ramp``, unsaved: a ramp style whose stops are the
    ramp's. ``steps`` counts only when ``mode`` is stepped."""
    style.start_over(AppliedStyle.Origin.RAMP, ramp=ramp)
    style.mode = mode
    style.steps = steps if mode == AppliedStyle.Mode.STEPPED else None
    style.apply_ramp()


def start_from_ramp(ramp, variable, *, mode=VariableStyle.Mode.CONTINUOUS, steps=None, style=None) -> VariableStyle:
    """A new style on ``variable`` from ``ramp`` (#800): named after the ramp,
    its stops generated over the Variable's current range, the default when it
    is the Variable's first. ``steps`` counts only when ``mode`` is stepped.

    Given ``style``, that style is remade from ``ramp`` instead ("Start over",
    #807): its origin, stops and link replaced, its name, slug and default
    status kept."""
    with transaction.atomic():
        if style is None:
            style = new_style(variable, ramp.name)
        _use_ramp(style, ramp, mode=mode, steps=steps)
        style.full_clean()
        style.save()
    return style


def _use_template(style, template):
    """Give ``style`` ``template``'s bands, out-of-range settings and link,
    unsaved: what applying a template writes, and what picking another
    template in a template style's editor replaces (#807). Raises
    :class:`ConversionRefused` when the template's unit does not convert into
    the Variable's source unit."""
    style.stops = template_stops(template, style.variable)
    style.template = template
    style.mode = AppliedStyle.Mode.STEPPED
    style.steps = len(template.colors)
    style.under = template.under
    style.over = template.over


def _save_with_template(style, template, take_encoding):
    """Save ``style`` and, when ``take_encoding``, set its Variable's range and
    curve to ``template``'s proposal — together or not at all."""
    with transaction.atomic():
        style.save()
        if take_encoding:
            accept_encoding(style.variable, proposed_encoding(template, style.variable))


def take_edit(
    style, *, under, over, stops=(), ramp=None, mode=None, steps=None, reverse=False, template=None
) -> AppliedStyle:
    """Give ``style`` what its editor posted, as its origin says (#806),
    unsaved — the one place that decides what an edit does to each kind of
    style:

    * ``template``: the stops stay the template's bands. ``template`` names
      another template picked in place (#807): its bands and link replace them.
    * ``ramp``: the stops are what ``ramp``, ``mode``, ``steps`` and
      ``reverse`` give over the range it is laid over now; ``stops`` is ignored.
    * ``custom``: the stops are ``stops`` (source unit), and there must be
      some — "from scratch" opens on an empty table but never stores one.

    Every origin takes ``under`` and ``over``. Raises :class:`ValidationError`
    or :class:`ConversionRefused`; the caller then saves nothing.
    """
    if style.origin == AppliedStyle.Origin.TEMPLATE:
        if template is not None:
            _use_template(style, template)
    elif style.origin == AppliedStyle.Origin.RAMP:
        if ramp is None:
            raise ValidationError({"ramp": _("Pick a ramp.")})
        style.ramp = ramp
        style.mode = mode or AppliedStyle.Mode.CONTINUOUS
        style.steps = steps
        style.reverse = reverse
        style.apply_ramp()
    else:
        if not stops:
            raise ValidationError({"stops": _("Add at least one stop.")})
        style.stops = list(stops)
    style.under = under
    style.over = over
    style.full_clean()
    return style


def save_edit(style, *, name, template=None, take_encoding=False, **edit) -> VariableStyle:
    """Save what ``style``'s editor posted: its ``name`` and the rest by
    :func:`take_edit`. The default style takes the range and curve of a template
    picked in place when ``take_encoding``. Raises as :func:`take_edit` does,
    saving nothing."""
    style.name = name
    take_edit(style, template=template, **edit)
    # Only the default style may set the range and curve every style shares
    # (#791), and only on a switch of template.
    _save_with_template(style, template, template is not None and take_encoding and style.is_default)
    return style


def apply_template(template, variable, *, name=None, style=None, take_encoding=False) -> VariableStyle:
    """A new stepped style on ``variable`` with ``template``'s look — or, given
    ``style``, that style remade from ``template`` ("Start over", #807): its
    origin, stops and link replaced, its name, slug and default status kept.

    A new style is the default when it is the Variable's first
    (:attr:`Variable.new_style_is_default`); a later one is promoted from its
    own tab (#800). The Variable's range and curve are left alone unless
    ``take_encoding``, when they become :func:`proposed_encoding` — the
    caller offers that to the style that is or will be the default only.
    Raises :class:`ConversionRefused` when the template's unit does not
    convert into the Variable's source unit.
    """
    if style is None:
        style = new_style(variable, name or template.name)
    style.start_over(VariableStyle.Origin.TEMPLATE, template=template)
    _use_template(style, template)
    style.full_clean()
    _save_with_template(style, template, take_encoding)
    return style


def accept_encoding(variable, encoding: Encoding):
    """Set ``variable``'s range and curve to ``encoding`` — the confirmed proposal."""
    Variable.validate_value_range(encoding.value_min, encoding.value_max)
    Variable.validate_scale_type(encoding.scale_type, encoding.value_min)
    variable.value_min, variable.value_max = encoding.value_min, encoding.value_max
    variable.scale_type = encoding.scale_type
    variable.save(update_fields=["value_min", "value_max", "scale_type", "modified"])


# -------- the area map's own style (#992) --------
#
# The same rules on an AreaStyle. Nothing here writes to the Variable: the range
# is the area style's own, and a template proposes no encoding for it.


def area_style_of(variable) -> AreaStyle:
    """``variable``'s area style, or an unsaved one to fill."""
    style = AreaStyle.objects.filter(variable=variable).select_related("ramp", "template__unit", "sum_ramp").first()
    style = style or AreaStyle()
    style.variable = variable
    return style


def start_area_from_ramp(
    style, ramp, *, value_min, value_max, mode=AppliedStyle.Mode.CONTINUOUS, steps=None
) -> AreaStyle:
    """Make ``style``'s fixed half from ``ramp``, laid evenly over ``value_min``–
    ``value_max`` (source unit), in place of whatever it was. Sum's ramp stays."""
    style.value_min, style.value_max = value_min, value_max
    _use_ramp(style, ramp, mode=mode, steps=steps)
    style.full_clean()
    style.save()
    return style


def start_area_from_template(style, template) -> AreaStyle:
    """Make ``style``'s fixed half from ``template``, in place of whatever it was;
    its range is from the first to the last level. Raises
    :class:`ConversionRefused` as :func:`apply_template` does."""
    style.start_over(AppliedStyle.Origin.TEMPLATE, template=template)
    _use_template(style, template)
    return _save_over_its_stops(style)


def save_area_edit(style, *, value_min=None, value_max=None, **edit) -> AreaStyle:
    """Save what the area style's editor posted, by :func:`take_edit`. A ramp is
    laid over ``value_min``–``value_max`` (source unit); a template's bands and
    custom stops are their own range. Raises as :func:`take_edit` does, saving nothing."""
    if style.origin == AppliedStyle.Origin.RAMP:
        style.value_min, style.value_max = value_min, value_max
        take_edit(style, **edit)
        style.save()
        return style
    take_edit(style, **edit)
    return _save_over_its_stops(style)


def _save_over_its_stops(style) -> AreaStyle:
    style.value_min, style.value_max = style.min_max_from_stops()
    style.full_clean()
    style.save()
    return style


def drop_area_style(style):
    """Forget ``style``'s fixed half: the area map takes the default style again."""
    style.forget_fixed()
    _keep_if_anything_left(style)


def choose_sum_ramp(style, ramp, *, reverse=False):
    """Draw a sum with ``ramp``, or with the default style's again for ``None``.
    The fixed half stays as it is."""
    style.sum_ramp = ramp
    style.sum_reverse = reverse
    _keep_if_anything_left(style)


def _keep_if_anything_left(style):
    if style.is_fixed or style.sum_ramp is not None:
        style.save()
    elif style.pk is not None:
        style.delete()
