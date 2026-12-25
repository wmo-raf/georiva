"""The Datasets tree behind the Download access page (ADR 0057 §9).

One organisation's catalogs, collections and variables, loaded once per request
and wired to each other in memory, so a setting can be *tried* on them before it
is saved: what a change would newly restrict is the resolver's answer after the
change compared with its answer before, on the very objects that will be saved.

Nothing here reads a node's effective setting itself; every answer comes from
:mod:`georiva.downloads.access`.
"""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, field
from functools import cached_property

from django.core.exceptions import ValidationError
from django.db import transaction
from django.db.models import Count
from django.urls import reverse
from django.utils import timezone
from django.utils.translation import gettext_lazy

from georiva.core.models import Asset, Catalog, Collection, DownloadAccess, Variable
from georiva.core.storage.asset_location import remote_q
from georiva.organisations.ownership import scope_rows

from .access import EffectiveDownloadAccess, effective_download_access, restricted_parts, vector_parts_among
from .bucket_policy import measure_together
from .models import DownloadGrant
from .nodes import lineage
from .signals import saved_together

CATALOG, COLLECTION, VARIABLE = "catalog", "collection", "variable"
KINDS = {Catalog: CATALOG, Collection: COLLECTION, Variable: VARIABLE}
KIND_LABELS = {
    CATALOG: gettext_lazy("catalog"),
    COLLECTION: gettext_lazy("collection"),
    VARIABLE: gettext_lazy("variable"),
}

#: What a setting control posts: one of the two settings, or "inherit" (empty).
INHERIT = "inherit"
CHOICES = (INHERIT, DownloadAccess.OPEN.value, DownloadAccess.RESTRICTED.value)


def kind_of(node) -> str:
    return KINDS[type(node)]


def ref_of(node) -> str:
    """How the page names a node: ``"collection:12"``."""
    return f"{kind_of(node)}:{node.pk}"


def choices_for(node) -> tuple[str, ...]:
    """The settings ``node`` may take. A catalog has nothing above it to inherit from."""
    if isinstance(node, Catalog):
        return (DownloadAccess.OPEN.value, DownloadAccess.RESTRICTED.value)
    return CHOICES


@dataclass(frozen=True)
class GrantShown:
    """A grant as the Download access page lists it: where it is set, and whether it was inherited here."""

    grant: DownloadGrant
    inherited: bool = False

    @property
    def node(self):
        return self.grant.node

    @property
    def kind(self) -> str:
        return kind_of(self.node)

    @property
    def kind_label(self):
        return KIND_LABELS[self.kind]

    @property
    def ref(self) -> str:
        return ref_of(self.node)

    @property
    def detail_url(self) -> str:
        return reverse(f"data_access_{self.kind}", args=[self.node.pk])

    @property
    def has_ended(self) -> bool:
        return self.grant.ends_at is not None and self.grant.ends_at <= timezone.now()


def with_grant_details(grants):
    """``grants`` with what a listing of them shows: grantee and node, in one query."""
    return grants.select_related("user", "group", "catalog", "collection__catalog", "variable__collection__catalog")


def shown(grants, *, at=None) -> list[GrantShown]:
    """``grants`` ready to list, each marked inherited when set above ``at``.

    ``grants`` is a queryset, or rows already fetched through :func:`with_grant_details`
    (one page of them, say).
    """
    if hasattr(grants, "select_related"):
        grants = with_grant_details(grants)
    return [GrantShown(grant, inherited=at is not None and grant.node != at) for grant in grants]


def grants_reaching(node) -> list[GrantShown]:
    """The Download grants that reach ``node``, each with the node it is set on."""
    return shown(DownloadGrant.objects.reaching(node), at=node)


@dataclass(frozen=True)
class NodeAccess(EffectiveDownloadAccess):
    """Who may take a node's files, and why: its effective setting, or the u and v that restrict it.

    ``restricted_by`` is a vector's Restricted u and v when its own effective
    setting is Open; ``setting`` is then Restricted, with no ``source``.
    """

    restricted_by: tuple = ()


class InvalidChange(ValueError):
    """A setting a node cannot take, or one that is not a setting at all."""


class DatasetTree:
    """An organisation's datasets, each node's parent the very object in this tree."""

    def __init__(self, catalogs, collections, variables):
        self.catalogs = list(catalogs)
        by_catalog = {catalog.pk: catalog for catalog in self.catalogs}
        self.collections = [c for c in collections if c.catalog_id in by_catalog]
        for collection in self.collections:
            collection.catalog = by_catalog[collection.catalog_id]
        by_collection = {collection.pk: collection for collection in self.collections}
        self.variables = [v for v in variables if v.collection_id in by_collection]
        for variable in self.variables:
            variable.collection = by_collection[variable.collection_id]
        self._nodes = {ref_of(node): node for node in self.all_nodes()}

    @classmethod
    def for_request(cls, request) -> DatasetTree:
        """The tree of the organisation serving ``request``, and nobody else's."""
        return cls(
            scope_rows(request, Catalog.objects.order_by("name")),
            scope_rows(request, Collection.objects.order_by("sort_order", "name")),
            scope_rows(
                request,
                Variable.objects.select_related("unit", "source_unit").order_by(*Variable.display_order()),
            ),
        )

    def all_nodes(self):
        return [*self.catalogs, *self.collections, *self.variables]

    def get(self, ref: str):
        """The node named ``ref``, or ``None`` if this organisation has no such node."""
        return self._nodes.get(ref)

    def node(self, kind: str, pk: int):
        return self.get(f"{kind}:{pk}")

    def children(self, node) -> list:
        if isinstance(node, Catalog):
            return [c for c in self.collections if c.catalog is node]
        if isinstance(node, Collection):
            return [v for v in self.variables if v.collection is node]
        return []

    def beneath(self, node) -> list:
        """``node`` and every node under it."""
        found = [node]
        for child in self.children(node):
            found.extend(self.beneath(child))
        return found

    def ancestors(self, node) -> list:
        return lineage(node)[:-1]

    @cached_property
    def _vector_parts(self) -> dict[int, list]:
        return vector_parts_among(self.variables)

    @property
    def vectors(self) -> list:
        return [v for v in self.variables if v.pk in self._vector_parts]

    def restricted_parts(self, node) -> list:
        """The Restricted u and v of ``node``, a vector: whoever takes its files needs access to them too."""
        return restricted_parts(node, self._vector_parts.get(node.pk, [])) if isinstance(node, Variable) else []

    def access(self, node) -> NodeAccess:
        """Whether taking ``node``'s files depends on who asks (``access.download_asks_who``), and what makes it so."""
        effective = effective_download_access(node)
        if not effective.is_restricted and (parts := self.restricted_parts(node)):
            return NodeAccess(DownloadAccess.RESTRICTED, None, tuple(parts))
        return NodeAccess(effective.setting, effective.source)

    def is_restricted(self, node) -> bool:
        return self.access(node).is_restricted

    def search(self, query: str = "", *, restricted_only: bool = False) -> list:
        """Nodes at any level whose name holds ``query``, optionally only the restricted ones."""
        query = query.strip().lower()
        return [
            node
            for node in self.all_nodes()
            if (not query or query in node.name.lower()) and (not restricted_only or self.is_restricted(node))
        ]

    def file_counts(self, variables) -> Counter:
        """Files per variable that the gate would hold back: local ones (a Remote asset is never gated)."""
        rows = (
            Asset.objects.filter(variable__in=[v.pk for v in variables])
            .exclude(remote_q())
            .values("variable")
            .annotate(files=Count("pk"))
            .order_by()
        )
        return Counter({row["variable"]: row["files"] for row in rows})

    def file_count(self, node) -> int:
        variables = [n for n in self.beneath(node) if isinstance(n, Variable)]
        return sum(self.file_counts(variables).values())

    def propose(self, refs, setting: str) -> AccessChange:
        """``setting`` tried on the nodes named ``refs``, in memory only.

        Raises ``LookupError`` for a ref this organisation has no node for, and
        :class:`InvalidChange` for a setting a node cannot take, or for a change
        the assets bucket policy could not hold (ADR 0057 §6), measured for all
        the nodes together.
        """
        if setting not in CHOICES:
            raise InvalidChange(f"{setting!r} is not a Download access setting.")
        nodes = []
        for ref in dict.fromkeys(refs):
            node = self.get(ref)
            if node is None:
                raise LookupError(ref)
            if setting not in choices_for(node):
                raise InvalidChange(f"A catalog is Open or Restricted; {node.name} cannot inherit.")
            nodes.append(node)
        if not nodes:
            raise InvalidChange("Select at least one catalog, collection or variable.")

        # Every vector too: one is restricted with its u or v, wherever the change was made.
        affected = list(dict.fromkeys([*(n for node in nodes for n in self.beneath(node)), *self.vectors]))
        before = {ref_of(n): self.is_restricted(n) for n in affected}
        value = None if setting == INHERIT else setting
        previous = {ref_of(node): node.download_access for node in nodes}
        for node in nodes:
            node.download_access = value
        try:
            measure_together(nodes)
        except ValidationError as refused:
            for node in nodes:
                node.download_access = previous[ref_of(node)]
            raise InvalidChange(" ".join(refused.messages)) from None
        newly_restricted = [n for n in affected if self.is_restricted(n) and not before[ref_of(n)]]
        return AccessChange(
            tree=self, nodes=nodes, setting=setting, previous=previous, newly_restricted=newly_restricted
        )


@dataclass
class AccessChange:
    """A setting tried on some nodes, and what it would newly restrict."""

    tree: DatasetTree
    nodes: list
    setting: str
    previous: dict
    newly_restricted: list = field(default_factory=list)

    @property
    def restricts_anything(self) -> bool:
        return bool(self.newly_restricted)

    def summary(self) -> list[dict]:
        """Per selected node: the files beneath it that become gated, and the grants reaching it.

        Then a row for each vector beneath none of them that is gated with its u or v
        (``computed_from``).
        """
        newly = {ref_of(n) for n in self.newly_restricted}
        variables = [n for n in self.newly_restricted if isinstance(n, Variable)]
        counts = self.tree.file_counts(variables)
        rows = []
        selected = set()
        for node in self.nodes:
            beneath = self.tree.beneath(node)
            selected.update(ref_of(n) for n in beneath)
            gated = [n for n in beneath if isinstance(n, Variable) and ref_of(n) in newly]
            rows.append(
                {
                    "node": node,
                    "kind": kind_of(node),
                    "becomes_restricted": ref_of(node) in newly,
                    "files": sum(counts[v.pk] for v in gated),
                    "grants": grants_reaching(node),
                    "computed_from": [],
                }
            )
        for vector in variables:
            if ref_of(vector) not in selected:
                rows.append(
                    {
                        "node": vector,
                        "kind": VARIABLE,
                        "becomes_restricted": True,
                        "files": counts[vector.pk],
                        "grants": grants_reaching(vector),
                        "computed_from": [part.name for part in self.tree.restricted_parts(vector)],
                    }
                )
        return rows

    def vectors_lost(self) -> list[dict]:
        """Each vector some people can no longer take, because its u or v becomes Restricted and
        their grant does not reach that one: the live grants that fall short, and those ``parts``.

        Asked of a vector already Restricted too: nothing of its own changes, so :meth:`summary` has nothing to say.
        """
        newly = {ref_of(n) for n in self.newly_restricted}
        lost = []
        for vector in self.tree.vectors:
            parts = [part for part in self.tree.restricted_parts(vector) if ref_of(part) in newly]
            if not parts:
                continue
            grants = DownloadGrant.objects.live().reaching(vector)
            enough = grants
            for part in parts:
                enough = enough.filter(pk__in=DownloadGrant.objects.reaching(part))
            short = shown(grants.exclude(pk__in=enough))
            if short:
                lost.append({"node": vector, "parts": [part.name for part in parts], "grants": short})
        return lost

    def save(self) -> int:
        """Save every node whose setting changed, through the model's own save.

        Saving each node, rather than an ``update()``, is what keeps this the same
        path as any other change: whatever reacts to a saved setting (the
        bucket policy, ADR 0057 §6) sees this one too, as one change. Returns how many changed.
        """
        changed = [n for n in self.nodes if n.download_access != self.previous[ref_of(n)]]
        with transaction.atomic(), saved_together(changed):
            for node in changed:
                node.save(update_fields=["download_access"])
        return len(changed)
