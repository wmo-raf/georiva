"""
What the Derivation Engine runs: a unit of a derived product, its inputs and its outputs.

A ProductionUnit is an **opaque** JSON-serialisable mapping whose meaning the
product owns (``processing.products``); the engine treats it only as an
identity and idempotency key. The product resolves each unit's inputs
(:class:`ResolvedInput`), maps it onto its output Item (:class:`OutputItem`) and
computes its assets (:class:`OutputAsset`); the engine does the rest
(``engine.py``).

See docs/adr/0005-generic-derivation-engine.md and docs/adr/0066-products-are-workflows.md.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

# A ProductionUnit is any JSON-serialisable mapping of coordinates. The engine
# never interprets it; it only serialises + hashes it for the lock/idempotency.
ProductionUnit = dict


def unit_to_canonical_json(unit: ProductionUnit) -> str:
    return json.dumps(unit, sort_keys=True, default=str, separators=(",", ":"))


def unit_hash(unit: ProductionUnit) -> str:
    return hashlib.sha256(unit_to_canonical_json(unit).encode()).hexdigest()


def compute_input_hash(resolved: dict[str, ResolvedInput], version: str) -> str:
    """input_hash = sha256(sorted(input checksums) + version), the version being a product's digest."""
    checksums = sorted(c for ri in resolved.values() for c in ri.checksums if c)
    payload = "|".join(checksums) + "|" + version
    return hashlib.sha256(payload.encode()).hexdigest()


@dataclass
class ResolvedInput:
    """The Items, and their data assets, one input of a unit resolved to.

    The engine opens one reading session for the production unit and hands it to
    the product with its inputs (``session``); the product reads each input in the
    unit it names for it (ADR 0046 §13).
    """

    name: str
    required: bool
    items: list = field(default_factory=list)  # core.Item
    assets: list = field(default_factory=list)  # their data assets
    #: The production unit's reading session; set by the engine.
    session: Any = field(default=None, repr=False, compare=False)

    @property
    def present(self) -> bool:
        return len(self.items) > 0

    @property
    def checksums(self) -> list[str]:
        return [getattr(a, "checksum", "") for a in self.assets]


@dataclass
class OutputItem:
    """The Published Item a unit maps to. The product owns this mapping."""

    collection: Any  # core.Collection (the product provisions it)
    time: datetime
    reference_time: datetime | None = None
    bounds: list | None = None
    crs: str = "EPSG:4326"
    width: int | None = None
    height: int | None = None
    properties: dict = field(default_factory=dict)


@dataclass
class OutputAsset:
    """
    One asset the engine should write + register under the output Item.

    Exactly one production mode:
      - ``array`` + ``format="cog"`` (default) → engine materializes the served
                               COG via the shared AssetMaterializer, clipped
                               to the catalog boundary — the same as
                               ingestion writes
      - ``document`` + ``format="geojson"`` → engine writes the GeoJSON
                               document as it is (areas, already clipped as
                               vectors, ADR 0066 §18), keeping ``summary`` on
                               the Asset
    """

    variable: Any  # core.Variable
    roles: list = field(default_factory=lambda: ["data"])
    format: str = "cog"
    array: Any = None
    bounds: list | None = None
    crs: str = "EPSG:4326"
    width: int | None = None
    height: int | None = None
    stats: dict | None = None
    checksum: str = ""
    #: A GeoJSON document, for ``format="geojson"``.
    document: dict | None = None
    #: What a GeoJSON document holds, per level (ADR 0066 §15), kept with its Asset.
    summary: dict | None = None
