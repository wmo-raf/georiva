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


def download_asks_who(variable) -> bool:
    """Whether taking ``variable``'s files depends on who asks, given they can see it.

    Narrower than :func:`is_gated`: an Open variable under a Restricted
    collection goes through the gate, which lets anyone take it.
    """
    return any(effective_download_access(node).is_restricted for node in (variable, *vector_parts(variable)))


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
    vector = variable.vector_components
    if vector is None:
        return []
    mapping = variable.collection.store_mapping()
    if mapping is not None:
        return [mapping[name] for name in vector.arrays if name in mapping]
    by_source = {}
    # Read as a whole, so that a caller asking for many files can prefetch them.
    for sibling in variable.collection.variables.all():
        if sibling.pk != variable.pk and sibling.vector_components is None:
            primary = sibling._named_sources().get("primary")
            if primary:
                by_source.setdefault(primary, sibling)
    return [by_source[name] for name in vector.arrays if name in by_source]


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
