"""Derived (vector) variables on a push feed: wind speed and direction from a U and a V component."""

from django.utils.text import slugify
from django.utils.translation import gettext as _
from django.utils.translation import gettext_lazy

from georiva.core.models import Variable
from georiva.core.provisioning import build_source_block, resolve_unit
from georiva.formats.field_name import split_level, with_level

TRANSFORMS = {
    Variable.TransformType.VECTOR_MAGNITUDE: gettext_lazy("wind speed"),
    Variable.TransformType.VECTOR_DIRECTION: gettext_lazy("wind direction"),
}


def source_block(role: str, file_variable: str) -> dict:
    """One ``sources`` block reading a file variable, by the name the sample's scan gave it: a level
    in the name (``t (isobaricInhPa=850)``) is stored as the source's vertical dimension and value."""
    return build_source_block(role, *split_level(file_variable))


def file_variable(value) -> str:
    """The name ``source_block`` was given, from a stored source block's value."""
    return with_level(value["source_name"], value.get("vertical_dimension") or "", value.get("vertical_value"))


def derived_sources(u_source: str, v_source: str) -> list:
    """The ``sources`` value of a derived Variable: its U and V components."""
    return [source_block("u_component", u_source), source_block("v_component", v_source)]


def is_direction(transform: str) -> bool:
    return transform == Variable.TransformType.VECTOR_DIRECTION


def degree_unit():
    """Direction always comes out of the extractor in degrees, so it has one unit and nothing to convert."""
    return resolve_unit("degree")


def derived_slug(long_name: str) -> str:
    return slugify(long_name or "")


def validate_derived(spec: dict, label: str) -> list[str]:
    """Problems with a posted ``{transform, u_source, v_source}``, empty when it is sound."""
    errors = []
    if spec.get("transform") not in TRANSFORMS:
        errors.append(_("Variable '%s': choose wind speed or wind direction.") % label)
    u, v = (spec.get("u_source") or "").strip(), (spec.get("v_source") or "").strip()
    if not u or not v:
        errors.append(_("Variable '%s': choose both the U and the V component.") % label)
    elif u == v:
        errors.append(_("Variable '%s': the U and V components must be different variables.") % label)
    return errors


def read_derived(variable) -> dict | None:
    """``{transform, u_source, v_source}`` of a stored derived Variable, or None for a passthrough."""
    if variable.transform_type == Variable.TransformType.PASSTHROUGH:
        return None
    blocks = {block.block_type: file_variable(block.value) for block in variable.sources or []}
    return {
        "transform": variable.transform_type,
        "u_source": blocks.get("u_component", ""),
        "v_source": blocks.get("v_component", ""),
    }


def primary_source_name(variable) -> str:
    """The file variable a passthrough Variable reads, with its level where it names one, or ''."""
    for block in variable.sources or []:
        if block.block_type == "primary":
            return file_variable(block.value)
    return ""
