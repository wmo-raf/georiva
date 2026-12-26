"""The endpoints the Connect panel lists for one variable (#580).

A row is a protocol, the URL a client pastes, and — when we have instructions
for it — the key of a how-to the side panel can open. Every URL is spelt by
``core/machine_plane/addresses.py`` (ADR 0013); this module only chooses which
ones to show and for whom.
"""

from dataclasses import dataclass

from django.urls import reverse

from georiva.core.machine_plane.addresses import (
    WMTS_REFTIME_DIMENSION,
    WMTS_TIME_DIMENSION,
    keyed,
    wmts_capabilities_url,
    wmts_kvp_endpoint,
    wmts_rest_tile_template,
)
from georiva.core.models import Collection
from georiva.core.utils import get_full_url_by_request
from georiva.downloads.access import download_asks_who
from georiva.edr.ids import edr_collection_path
from georiva.stac.ids import stac_collection_id

#: What a non-public collection's URLs carry where the caller's own key goes.
#: Keys are stored hashed, so the server has no real one to write here.
API_KEY_PLACEHOLDER = "YOUR_KEY"

#: The WMTS grid is WebMercatorQuad, whose rows count from the top — the same
#: scheme XYZ clients use — so an XYZ template is the WMTS one renamed.
_XYZ_PLACEHOLDERS = {"{TileMatrix}": "{z}", "{TileCol}": "{x}", "{TileRow}": "{y}"}


@dataclass(frozen=True)
class ConnectRow:
    """One protocol's addresses.

    ``url`` is what a client pastes, with the key's placeholder where one is needed.
    ``open_url`` is what the row's link opens: the same address without it, because
    the visitor's own session answers there and a placeholder is refused as a bad
    key (ADR 0014). A row with none has no link.
    """

    key: str
    label: str
    url: str
    open_url: str = ""
    note: str = ""
    alt_label: str = ""
    alt_url: str = ""
    alt_open_url: str = ""
    howto: str = ""


def _stac_path(variable):
    return f"/api/stac/collections/{stac_collection_id(variable)}/"


def _placeholder(collection):
    """What ``collection``'s addresses carry as their key; ``None`` when they need none."""
    return API_KEY_PLACEHOLDER if collection.visibility != Collection.Visibility.PUBLIC else None


def connect_rows(catalog, collection, variable, has_runs, *, shapes=False):
    """The Connect rows for ``variable``, keyed for the collection's audience.

    A variable of Shapes is served by STAC alone: no tile server draws it and EDR
    describes rasters (ADR 0067). Each item's file is on its own page.
    """
    api_key = _placeholder(collection)
    stac_path = _stac_path(variable)
    stac = ConnectRow(
        key="stac",
        label="STAC",
        url=keyed(stac_path, api_key),
        open_url=stac_path,
        howto="stac",
    )
    if shapes:
        return [stac]
    organisation = catalog.organisation

    # ``time`` is required by the tile route, and a layer with runs also needs
    # ``reftime``; the WMTS template builder spells both as placeholders.
    dimensions = (WMTS_TIME_DIMENSION, WMTS_REFTIME_DIMENSION) if has_runs else (WMTS_TIME_DIMENSION,)
    xyz = wmts_rest_tile_template(variable, dimensions=dimensions, api_key=api_key)
    for wmts_name, xyz_name in _XYZ_PLACEHOLDERS.items():
        xyz = xyz.replace(wmts_name, xyz_name)

    edr_path = edr_collection_path(collection)
    return [
        stac,
        ConnectRow(
            key="wmts",
            label="WMTS",
            url=wmts_kvp_endpoint(organisation, api_key=api_key),
            open_url=wmts_kvp_endpoint(organisation),
            alt_label="Capabilities",
            alt_url=wmts_capabilities_url(organisation, api_key=api_key),
            alt_open_url=wmts_capabilities_url(organisation),
            howto="wmts",
        ),
        # A template, not an address: opening it would request the tile "{z}/{x}/{y}".
        ConnectRow(key="xyz", label="XYZ tiles", url=xyz, howto="xyz"),
        ConnectRow(
            key="edr",
            label="EDR",
            url=keyed(edr_path, api_key),
            open_url=edr_path,
            note="metadata only",
            howto="edr",
        ),
    ]


def connect_context(request, catalog, collection, variable, *, shapes=False):
    """Template context for the panel; ``None`` when there is no variable.

    ``origin`` is the Site's canonical one, the same STAC links are built on, so
    the text a visitor selects, the copy button and the snippets all hold one
    absolute URL; rows stay path-only so the template can mute the origin.
    """
    if variable is None:
        return None
    # The same question EDR and WMTS answer: do the items carry runs? Not the
    # ``is_forecast`` flag, which a hindcast or reanalysis collection leaves off.
    has_runs = collection.has_runs()
    api_key = _placeholder(collection)
    private = api_key is not None
    return {
        "origin": get_full_url_by_request(request, ""),
        "rows": connect_rows(catalog, collection, variable, has_runs, shapes=shapes),
        "has_runs": has_runs,
        "edr_url": keyed(edr_collection_path(collection), api_key),
        # With no key: the guide's example has a query of its own to put one in.
        "stac_items_url": f"{_stac_path(variable)}items/",
        "stac_root_url": "/api/stac/",
        "stac_browser_url": "/stac-browser/",
        "stac_collection_id": stac_collection_id(variable),
        "private": private,
        # A private dataset's catalogue and files need a key: its files are served only
        # by the Download gate (#1038). A public one's need one only where the gate asks who.
        "file_needs_key": private or download_asks_who(variable),
        "api_keys_url": reverse("api_keys"),
        "api_key_placeholder": API_KEY_PLACEHOLDER,
    }
