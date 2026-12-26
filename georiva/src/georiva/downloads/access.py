"""Download access: who may take which files (ADR 0057).

The one module that answers, for the rest of GeoRiva:

- :func:`effective_download_access`: a catalog's, collection's or variable's
  *effective* setting and the node it comes from. Inheritance runs catalog →
  collection → variable and the most specific setting wins in either direction.
  A derived variable takes its setting from where it sits, never from its
  inputs: the chain is the containment tree and nothing else.
- :func:`is_restricted`: whether an asset's files go only through the gate,
  by :func:`is_gated`, the rule the assets bucket policy denies by too.
- :func:`may_download`: whether a user may take an asset's file.
- :func:`asset_public_url` and :func:`download_gate_path`: the address a
  consumer is given for an asset's file, the gate's when it is restricted.

Every consumer (the gate, STAC, the dataset pages, the admin) asks here and
never reads the ``download_access`` fields itself, so the rule can grow (grants,
groups, valid-time windows) in one place.

Download access is a separate axis from visibility: nothing here decides who may
*see* a collection. The gate checks visibility first, through
``Collection.objects.visible_to``, and only then asks :func:`may_download`.
"""

from __future__ import annotations

from dataclasses import dataclass

from django.urls import reverse

from georiva.core.models import Catalog, Collection, DownloadAccess, Variable
from georiva.organisations.access import resolve_org_role

from .nodes import lineage


@dataclass(frozen=True)
class EffectiveDownloadAccess:
    """A node's effective setting, and the node it was set on.

    ``source`` is ``None`` when nothing on the chain says anything, which is the
    instance default: Open, as GeoRiva always was.
    """

    setting: DownloadAccess
    source: Catalog | Collection | Variable | None

    @property
    def is_restricted(self) -> bool:
        return self.setting == DownloadAccess.RESTRICTED


def effective_download_access(node: Catalog | Collection | Variable) -> EffectiveDownloadAccess:
    """``node``'s effective Download access, with the node it comes from."""
    for source in reversed(lineage(node)):
        if source.download_access:
            return EffectiveDownloadAccess(DownloadAccess(source.download_access), source)
    return EffectiveDownloadAccess(DownloadAccess.OPEN, None)


def is_restricted(asset) -> bool:
    """Whether ``asset``'s file goes only through the Download gate.

    A Remote asset is never restricted here: its bytes are upstream's and
    GeoRiva never serves them, so gating its link would protect nothing (ADR
    0057, Consequences). Once materialized it is an ordinary local asset.
    """
    if asset.location.is_remote:
        return False
    return is_gated(asset.variable)


def is_gated(variable, parts=None) -> bool:
    """Whether ``variable``'s files are reached only through the Download gate.

    The one rule the links and the assets bucket policy share, so a link never
    points at a key the policy denies (ADR 0057 §5, §6). A variable is gated
    when:

    - its collection is denied whole (:func:`collection_is_denied`): effectively
      Restricted, not ``public``, or inactive. Even an Open variable under it (a teaser)
      links through the gate, which then lets anyone who can see it through;
    - it is effectively Restricted itself;
    - it is a vector and either of its u and v is effectively Restricted: its
      file is computed from them, so it fails closed (ADR 0057 §1).

    ``parts`` stands in for :func:`vector_parts` when the caller already holds
    them (the bucket policy, measuring unsaved state).
    """
    if collection_is_denied(variable.collection):
        return True
    parts = vector_parts(variable) if parts is None else parts
    return any(effective_download_access(node).is_restricted for node in (variable, *parts))


def collection_is_denied(collection) -> bool:
    """Whether the assets bucket denies ``collection``'s whole prefix to anonymous readers.

    When it is effectively Restricted, and when it is not ``public``: a file
    anyone may read from the bucket is public whatever the collection's
    visibility says, so a ``private`` or ``internal`` collection's files go
    through the Download gate, which asks visibility first (#1038). Its members,
    and the holders of a grant that lets them see it, still take its Open files
    there.

    When it is inactive too, or its catalog is: it is served to nobody, so neither
    are its files. The gate finds no such collection then, for members as well,
    until it is active again.

    It reads these fields itself, not through ``visible_to``: the bucket has no
    request to ask about, only whether a file may be anyone's.
    """
    if not collection.is_active or not collection.catalog.is_active:
        return True
    if collection.visibility != Collection.Visibility.PUBLIC:
        return True
    return effective_download_access(collection).is_restricted


def download_asks_who(variable, parts=None) -> bool:
    """Whether taking ``variable``'s files depends on who asks, given they can see it.

    Narrower than :func:`is_gated`: an Open variable under a Restricted
    collection goes through the gate, which lets anyone take it. ``parts`` is
    :func:`vector_parts`'s answer, as there.
    """
    return effective_download_access(variable).is_restricted or bool(restricted_parts(variable, parts))


def restricted_parts(variable, parts=None) -> list[Variable]:
    """The u and v of a vector ``variable`` that are effectively Restricted: each
    restricts it whatever its own setting, and whoever takes its files must be let
    take theirs too (ADR 0057 §1). ``parts`` is :func:`vector_parts`'s answer."""
    parts = vector_parts(variable) if parts is None else parts
    return [part for part in parts if effective_download_access(part).is_restricted]


def owning_organisation(asset):
    return asset.variable.collection.catalog.organisation


def may_download(user, asset) -> bool:
    """Whether ``user`` may take ``asset``'s file, given they can already see it.

    An Open asset: anyone. A Restricted one: members of the owning organisation
    (the instance admin included), through the same membership check every
    plane uses; anyone else through a live Download grant that reaches the
    asset's variable and, if it has a window, covers the item's valid time. A
    vector variable's file is computed from its u and v, so they must pass too
    (ADR 0057 §1).
    """
    if not is_restricted(asset):
        return True
    if resolve_org_role(owning_organisation(asset), user) is not None:
        return True
    valid_time = asset.item.time
    return all(
        _variable_passes(user, variable, valid_time) for variable in (asset.variable, *vector_parts(asset.variable))
    )


def _variable_passes(user, variable, valid_time) -> bool:
    """Whether ``user``, not a member, may take ``variable``'s file at ``valid_time``."""
    from .models import DownloadGrant

    if not effective_download_access(variable).is_restricted:
        return True
    return DownloadGrant.objects.held_by(user).live().reaching(variable).covering(valid_time).exists()


def vector_parts(variable) -> list[Variable]:
    """The Variables a vector Variable is computed from, those that exist.

    In a store collection its parts are the Variables its feed maps them to
    (ADR 0048); otherwise they are its siblings whose primary source is the band
    it names as u or v. A part no Variable stands for has no file to protect and
    is not asked about. Empty for a Variable that is not a vector.
    """
    if variable.vector_components is None:
        return []
    mapping = variable.collection.store_mapping()
    # Read as a whole, so that a caller asking for many files can prefetch them.
    siblings = variable.collection.variables.all() if mapping is None else []
    return _named_parts(variable, siblings, mapping)


def vector_parts_among(variables) -> dict[int, list[Variable]]:
    """:func:`vector_parts` of every vector in ``variables``, by its pk, in no more
    queries for many than for one.

    ``variables`` holds each of its collections whole. A part is the very object
    among them, so a setting tried on it in memory counts.
    """
    vectors = [v for v in variables if v.vector_components is not None]
    if not vectors:
        return {}
    held = {v.pk: v for v in variables}
    siblings = {}
    for variable in variables:
        siblings.setdefault(variable.collection_id, []).append(variable)
    mappings = Collection.store_mappings({v.collection_id: v.collection for v in vectors}.values())
    return {
        vector.pk: [
            held.get(part.pk, part)
            for part in _named_parts(vector, siblings[vector.collection_id], mappings.get(vector.collection_id))
        ]
        for vector in vectors
    }


def _named_parts(variable, siblings, mapping) -> list[Variable]:
    """The u and v a vector ``variable`` names, in its store's ``mapping`` or, with none, among its ``siblings``."""
    names = variable.vector_components.arrays
    if mapping is None:
        mapping = {}
        # The first made, when two read the same band, whatever order the siblings come in.
        # One being created, which the bucket policy measures before it is saved, has no pk and comes last.
        for sibling in sorted(siblings, key=lambda s: (s.pk is None, s.pk)):
            if sibling.vector_components is None:
                primary = sibling._named_sources().get("primary")
                if primary:
                    mapping.setdefault(primary, sibling)
    return [mapping[name] for name in names if name in mapping]


def download_gate_path(asset) -> str:
    """The host-relative address of the Download gate for ``asset``.

    The one place the gate's URL is built. It names the asset the way STAC does:
    catalog, collection, the item's STAC id and the asset's STAC key.
    """
    from georiva.stac.ids import stac_item_id
    from georiva.stac.serializers import data_asset_key

    collection = asset.variable.collection
    return reverse(
        "downloads:gate",
        kwargs={
            "catalog_slug": collection.catalog.slug,
            "collection_slug": collection.slug,
            "item_id": stac_item_id(asset.item),
            "asset_key": data_asset_key(asset.variable, asset.format),
        },
    )


def display_path(asset) -> str:
    """The host-relative address a page fetches ``asset``'s Shapes from, to draw them (ADR 0067).

    The one place it is built. Named as the gate names a file, it answers anyone who
    can see the collection: drawing is display, like a Titiler tile, and taking the
    file stays the gate's.
    """
    from georiva.stac.ids import stac_item_id
    from georiva.stac.serializers import data_asset_key

    collection = asset.variable.collection
    return reverse(
        "display:shapes",
        kwargs={
            "catalog_slug": collection.catalog.slug,
            "collection_slug": collection.slug,
            "item_id": stac_item_id(asset.item),
            "asset_key": data_asset_key(asset.variable, asset.format),
        },
    )


def asset_public_url(asset) -> str:
    """The URL a consumer is given for ``asset``'s file.

    The gate's when the asset is restricted (host-relative, as a path on the
    organisation's own host); otherwise where the bytes are, exactly as before.
    """
    if is_restricted(asset):
        return download_gate_path(asset)
    return asset.location.public_url()
