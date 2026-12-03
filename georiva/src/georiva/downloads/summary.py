"""A node's download access at a glance, for the Access tab (ADR 0057 §9).

The Catalog and Collection edit pages show it read-only; changing anything is
done on the Data access page, which :attr:`AccessSummary.manage_url` opens at
the node. Every effective setting comes from
:func:`georiva.downloads.access.effective_download_access`.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from urllib.parse import urlencode

from django.db.models import Q
from django.urls import reverse
from django.utils import timezone

from georiva.core.models import Catalog, Collection, Variable

from .access import EffectiveDownloadAccess, effective_download_access
from .datasets import CATALOG, COLLECTION, VARIABLE, ref_of
from .models import RECENT_DAYS, DownloadGrant, recent_downloads

#: How far ahead a grant's end counts as "ending soon".
EXPIRING_DAYS = 30


def manage_url(node) -> str:
    """The Data access page with ``node`` selected."""
    return f"{reverse('data_access')}?{urlencode({'node': ref_of(node)})}"


def _variables_beneath(node) -> list:
    """``node``'s variables, each wired to its collection and catalog so resolving costs no query."""
    if isinstance(node, Collection):
        variables = list(node.variables.all())
        for variable in variables:
            variable.collection = node
        return variables
    if isinstance(node, Catalog):
        variables = list(Variable.objects.filter(collection__catalog=node).select_related("collection"))
        for variable in variables:
            variable.collection.catalog = node
        return variables
    raise TypeError(f"An access summary is of a catalog or a collection, not {type(node).__name__}")


def _grants_in_play(node):
    """Grants that reach ``node`` or anything beneath it."""
    if isinstance(node, Collection):
        return DownloadGrant.objects.filter(
            Q(catalog_id=node.catalog_id) | Q(collection=node) | Q(variable__collection=node)
        )
    return DownloadGrant.objects.filter(
        Q(catalog=node) | Q(collection__catalog=node) | Q(variable__collection__catalog=node)
    )


@dataclass(frozen=True)
class AccessSummary:
    node: Catalog | Collection
    effective: EffectiveDownloadAccess
    restricted_variables: int
    total_variables: int
    #: Live grants in play, keyed by where they are set: catalog, collection, variable.
    grants_by_level: dict
    #: Live grants in play that end within :data:`EXPIRING_DAYS` days, soonest first.
    expiring_soon: list
    recent_downloads: int
    manage_url: str
    recent_days: int = RECENT_DAYS
    expiring_days: int = EXPIRING_DAYS

    @property
    def source_is_self(self) -> bool:
        return self.effective.source is self.node

    @property
    def grant_count(self) -> int:
        return sum(len(grants) for grants in self.grants_by_level.values())

    @classmethod
    def of(cls, node) -> AccessSummary:
        variables = _variables_beneath(node)
        now = timezone.now()
        grants = list(
            _grants_in_play(node).live(at=now).select_related("user", "group", "catalog", "collection", "variable")
        )
        grants_by_level = {
            CATALOG: [g for g in grants if g.catalog_id],
            COLLECTION: [g for g in grants if g.collection_id],
            VARIABLE: [g for g in grants if g.variable_id],
        }
        expiring_soon = sorted(
            (g for g in grants if g.ends_at and g.ends_at <= now + timedelta(days=EXPIRING_DAYS)),
            key=lambda g: g.ends_at,
        )
        return cls(
            node=node,
            effective=effective_download_access(node),
            restricted_variables=sum(1 for v in variables if effective_download_access(v).is_restricted),
            total_variables=len(variables),
            grants_by_level=grants_by_level,
            expiring_soon=expiring_soon,
            recent_downloads=recent_downloads(node),
            manage_url=manage_url(node),
        )
