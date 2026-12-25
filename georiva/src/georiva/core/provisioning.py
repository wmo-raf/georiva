"""
Shared low-level builders for the provisioning wizards.

Both provisioning paths — the DataFeed setup path (definition-is-truth) and the
Manual Upload Setup Wizard (operator-is-truth) — and any variable editor built
on top of them create the same underlying records: Units resolved from loose
symbols, and Variable ``sources`` StreamField blocks. These helpers are that
common mechanical layer, along with the catalog-slug check both wizards run
before offering to create a Catalog.

Deliberately NOT here: the upsert semantics. The DataFeed path re-provisions
with update_or_create (the plugin definition is the source of truth); the
manual path uses get_or_create (the operator is the source of truth and
hand-tuned Variables are never clobbered). Those contracts live with their
services and must stay distinct.
"""

import logging

logger = logging.getLogger(__name__)


def catalog_slug_taken(organisation, slug):
    """Whether ``organisation`` already owns a Catalog with this slug.

    Scoped to the one organisation: catalog slugs are unique per org, so another
    institution already owning this slug is neither a conflict nor something
    this operator should be told about.
    """
    from georiva.core.models import Catalog

    return Catalog.objects.filter(organisation=organisation, slug=slug).exists()


def slug_is_valid(model, slug) -> bool:
    """Whether ``slug`` can be the slug of a new ``model`` row: not empty, and what its field allows.

    A slug is a segment of every storage key and serving address under it, and creating a
    row validates nothing, so a wizard asks here first. A name in a script ``slugify`` has
    no letters for (Amharic, Arabic) makes an empty one.
    """
    from django.core.exceptions import ValidationError

    try:
        model._meta.get_field("slug").clean(slug, None)
    except ValidationError:
        return False
    return True


def unit_with_symbol(symbol: str):
    """The Unit ``symbol`` names, or ``None``: the one with that very symbol, else one with it
    in another case ("Dimensionless"), unless the case is the unit's size (Mm is not mm)."""
    from georiva.core.models import Unit

    exact = Unit.objects.filter(symbol=symbol).first()
    return exact or _of_the_same_size(Unit.objects.filter(symbol__iexact=symbol), symbol)


def _unit_with_name(symbol: str):
    """The Unit whose display name is ``symbol``, in any case but one that is another size, or ``None``."""
    from georiva.core.models import Unit

    return _of_the_same_size(Unit.objects.filter(name__iexact=symbol), symbol)


def _of_the_same_size(units, symbol):
    from georiva.core.unit_utils import differ_in_size

    return next((unit for unit in units if not differ_in_size(symbol, unit.symbol)), None)


def resolve_unit(symbol: str):
    """
    Resolve a Unit from a loose symbol, creating it if necessary.

    Matching is deliberately forgiving: case-insensitive on symbol
    (:func:`unit_with_symbol`), then
    case-insensitive on display name (some plugins pass the name rather than
    the pint symbol). Safe under concurrent creation.
    """
    from django.db import IntegrityError

    from georiva.core.models import Unit

    unit = unit_with_symbol(symbol) or _unit_with_name(symbol)
    if unit:
        return unit

    try:
        unit = Unit.objects.create(symbol=symbol, name=symbol)
        logger.info("Created Unit: %s", symbol)
        return unit
    except IntegrityError:
        # Concurrent worker created the same unit; re-fetch it.
        return unit_with_symbol(symbol) or _unit_with_name(symbol)


def build_source_block(block_type: str, source_name: str, vertical_dimension: str = "", vertical_value=None) -> dict:
    """One Variable ``sources`` StreamField block in its canonical dict form."""
    return {
        "type": block_type,
        "value": {
            "source_name": source_name,
            "vertical_dimension": vertical_dimension,
            "vertical_value": vertical_value,
        },
    }


def passthrough_sources(source_name: str) -> list:
    """The ``sources`` value for a passthrough Variable: one primary block."""
    return [build_source_block("primary", source_name)]
