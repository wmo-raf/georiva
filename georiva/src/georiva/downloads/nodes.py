"""The nodes Download access is set on: a catalog, a collection or a variable (ADR 0057 §1)."""

from __future__ import annotations

from georiva.core.models import Catalog, Collection, Variable


def lineage(node: Catalog | Collection | Variable) -> list[Catalog | Collection | Variable]:
    """``node`` and the nodes above it, from its catalog down to ``node`` itself.

    Read through the node's own relations, so a tree wired up in memory (with
    unsaved settings) is followed as it stands. Raises ``TypeError`` for
    anything that is not a catalog, collection or variable.
    """
    if isinstance(node, Variable):
        return [*lineage(node.collection), node]
    if isinstance(node, Collection):
        return [node.catalog, node]
    if isinstance(node, Catalog):
        return [node]
    raise TypeError(f"Download access is set on a catalog, collection or variable, not {type(node).__name__}")
