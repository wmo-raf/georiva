"""Whether the inputs of a unit changed since its output was made: the one place that is decided.

The engine asks before it runs a unit, and the sweep before it queues one. Two other questions are not this
one: whether the Item a unit writes to already holds the output of these inputs (``engine._is_current``), and
whether a failed unit has other inputs than it failed on (``DerivationRun.failed_inputs``). A recorded
``DerivationRun.input_hash`` is taken before the inputs are read, so an input written while
its unit runs is a change the next sweep finds (#1078).
"""

from __future__ import annotations

import hashlib
from enum import Enum

from .units import compute_input_hash


class InputState(Enum):
    #: As they were when the unit last ran.
    UNCHANGED = "unchanged"
    #: One was added, deleted or written again, or the product's digest changed: the unit is run again.
    CHANGED = "changed"
    #: They changed, but by retention: the output made from all of them is kept (ADR 0041).
    KEPT = "kept"


def input_state(product, run, resolved) -> InputState:
    """How ``resolved``, the inputs the unit of ``run`` has now, stand against those it last ran on."""
    if run.input_hash == compute_input_hash(resolved, product.version):
        return InputState.UNCHANGED
    if run.produced_item is not None and product.outlives_inputs(run.unit_key, resolved, run.produced_item):
        return InputState.KEPT
    return InputState.CHANGED


def mark_stale(items) -> int:
    """Have each output among ``items`` made again on its unit's next run, whatever its inputs did: an Item with no
    ``input_hash`` is current for none. The number marked."""
    marked = 0
    for item in items:
        properties = dict(item.properties or {})
        properties["derivation"] = {**(properties.get("derivation") or {}), "input_hash": ""}
        item.properties = properties
        item.save(update_fields=["properties"])
        marked += 1
    return marked


# -- outputs made before #1078, whose hash is of their inputs' checksums only


def _checksum_hash(resolved, version: str) -> str:
    checksums = sorted(asset.checksum for ri in resolved.values() for asset in ri.assets if asset.checksum)
    return hashlib.sha256(("|".join(checksums) + "|" + version).encode()).hexdigest()


def carry_over(product, run, resolved) -> bool:
    """Give the output of ``run`` the hash of its inputs as it is taken now, if it was recorded as it was
    before #1078 and its lineage shows it was made from just these inputs, none written since. Whether it did.

    An output it does not is made again. A deleted input leaves no trace in the lineage, so an output still
    holding one is carried over; ``run_product --rebuild`` makes it again.
    """
    from django.db import transaction

    from .models import DerivationLink, DerivationRun

    if run.input_hash != _checksum_hash(resolved, product.version):
        return False
    if any(ri.required and not ri.present for ri in resolved.values()):
        return False
    links = DerivationLink.objects.filter(derived_item=run.produced_item_id)
    made = dict(links.values_list("source_item_id", "created"))
    assets = [asset for ri in resolved.values() for asset in ri.assets]
    if set(made) != {asset.item_id for asset in assets}:
        return False
    if any(asset.modified > made[asset.item_id] for asset in assets):
        return False

    from georiva.core.models import Item

    current = compute_input_hash(resolved, product.version)
    with transaction.atomic():
        # A unit taken up meanwhile records its own.
        held = (
            DerivationRun.objects.select_for_update()
            .filter(pk=run.pk, input_hash=run.input_hash, status__in=DerivationRun.ENDED_WITH_OUTPUT)
            .first()
        )
        if held is None:
            return False
        item = Item.objects.select_for_update().filter(pk=run.produced_item_id).first()
        derivation = ((item.properties or {}).get("derivation") or {}) if item else {}
        # One marked stale is made again, whatever its inputs did.
        if derivation.get("input_hash") != run.input_hash:
            return False
        item.properties = {**item.properties, "derivation": {**derivation, "input_hash": current}}
        item.save(update_fields=["properties"])
        links.update(input_hash=current)
        DerivationRun.objects.filter(pk=run.pk).update(input_hash=current)
    return True
