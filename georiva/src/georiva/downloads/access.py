"""Download access: who may take which files (ADR 0057).

The one module that answers, for the rest of GeoRiva:

- :func:`effective_download_access`: a catalog's, collection's or variable's
  *effective* setting and the node it comes from. Inheritance runs catalog →
  collection → variable and the most specific setting wins in either direction.
  A derived variable takes its setting from where it sits, never from its
  inputs: the chain is the containment tree and nothing else.
- :func:`is_restricted`: whether an asset's files go only through the gate.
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
    if node.download_access:
        return EffectiveDownloadAccess(DownloadAccess(node.download_access), node)
    if isinstance(node, Variable):
        return effective_download_access(node.collection)
    if isinstance(node, Collection):
        return effective_download_access(node.catalog)
    if isinstance(node, Catalog):
        return EffectiveDownloadAccess(DownloadAccess.OPEN, None)
    raise TypeError(f"Download access is set on a catalog, collection or variable, not {type(node).__name__}")


def is_restricted(asset) -> bool:
    """Whether ``asset``'s file goes only through the Download gate.

    A Remote asset is never restricted here: its bytes are upstream's and
    GeoRiva never serves them, so gating its link would protect nothing (ADR
    0057, Consequences). Once materialized it is an ordinary local asset.
    """
    if asset.location.is_remote:
        return False
    return effective_download_access(asset.variable).is_restricted


def owning_organisation(asset):
    return asset.variable.collection.catalog.organisation


def may_download(user, asset) -> bool:
    """Whether ``user`` may take ``asset``'s file, given they can already see it.

    An Open asset: anyone. A Restricted one: members of the owning organisation
    (the instance admin included), through the same membership check every
    plane uses. Grants extend this, here and nowhere else.
    """
    if not is_restricted(asset):
        return True
    return resolve_org_role(owning_organisation(asset), user) is not None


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


def asset_public_url(asset) -> str:
    """The URL a consumer is given for ``asset``'s file.

    The gate's when the asset is restricted (host-relative, as a path on the
    organisation's own host); otherwise where the bytes are, exactly as before.
    """
    if is_restricted(asset):
        return download_gate_path(asset)
    return asset.location.public_url()
