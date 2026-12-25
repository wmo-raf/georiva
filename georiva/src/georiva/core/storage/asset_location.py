"""Where an asset's bytes are (ADR 0043 §1).

An ``Asset.href`` names one of two things. Usually it is a key in our assets
bucket, written by ingestion or a derivation. For a **Remote asset** (ADR 0042)
it is an Upstream URL: the bytes were never copied, and the href is the only
way to them.

This module is the one place that tells the two apart. Everything that reads an
``Asset.href`` — the public URL, the STAC serializer, zonal statistics, virtual
Zarr, timeseries, the handoff of a Remote asset's href to Titiler
(``machine_plane.remote_assets``), the delete that follows a row out and the
orphan sweep — asks it, rather than looking at the string itself.
"Still points upstream" in
ADR 0042's jurisdiction rule is :attr:`AssetLocation.is_remote`, not a second
definition.

A **Store asset** (ADR 0044 §3) is a Remote asset whose href is a whole
Upstream store, not one raster file. It is still Remote, and
Jurisdiction, deletion and the public URL treat it as one. What it cannot be is
opened as a raster: :attr:`AssetLocation.is_store` and :func:`store_q` are how
a reader that wants a file learns there is none.

What Titiler *can* do with one is draw it, as it draws a COG.
:attr:`AssetLocation.is_drawable` and :func:`drawable_q` are the one rule for
"Titiler can draw this asset", so a next kind of drawable asset changes here.

**Shapes** are a GeoJSON in our bucket — a product's areas — which no tile
server draws: the page fetches them and draws them itself (ADR 0067). A page
shows what Titiler draws and Shapes: :attr:`AssetLocation.is_showable` and
:func:`showable_q` are that rule, and every dataset page asks it.

The test is the URL scheme. Every key we write starts with the owning
organisation's slug, and a slug cannot contain ``://``; a URL always does,
straight after its scheme. So the scheme is decisive without a column, and the
database can answer the same question the Python does (:func:`remote_q`).
"""

from __future__ import annotations

import re
from dataclasses import dataclass

from django.db.models import Q

from .manager import storage

#: An RFC 3986 scheme followed by ``://`` — what a URL opens with and no key we
#: write can. Written once for Python and for Postgres's ``~`` alike.
_REMOTE_PATTERN = r"^[A-Za-z][A-Za-z0-9+.-]*://"
_REMOTE_RE = re.compile(_REMOTE_PATTERN)


def remote_q(prefix: str = "") -> Q:
    """Rows whose asset is Remote. ``prefix`` is the path to the asset, e.g. ``"assets__"``."""
    return Q(**{f"{prefix}href__regex": _REMOTE_PATTERN})


def store_q(prefix: str = "") -> Q:
    """Rows whose asset is a Store asset: Remote, and a store rather than a file."""
    return remote_q(prefix) & Q(**{f"{prefix}format": _store_format()})


def drawable_q(prefix: str = "") -> Q:
    """Rows whose asset Titiler can draw: a COG, ours or an upstream's, or a Store asset.

    The database half of :attr:`AssetLocation.is_drawable`; the two must agree."""
    return Q(**{f"{prefix}format": _cog_format()}) | store_q(prefix)


def shapes_q(prefix: str = "") -> Q:
    """Rows whose asset is Shapes: a GeoJSON in our bucket, drawn by the page (ADR 0067).

    The database half of :attr:`AssetLocation.is_shapes`; the two must agree."""
    return Q(**{f"{prefix}format": _formats().GEOJSON}) & local_q(prefix)


def showable_q(prefix: str = "") -> Q:
    """Rows whose asset a page can show: drawn by Titiler, or Shapes the page draws (ADR 0067).

    The database half of :attr:`AssetLocation.is_showable`; the two must agree."""
    return drawable_q(prefix) | shapes_q(prefix)


def _store_format() -> str:
    return _formats().ZARR


def _cog_format() -> str:
    return _formats().COG


def _formats():
    # Late: the models import this module.
    from georiva.core.models.base import AbstractAsset

    return AbstractAsset.Format


def local_q(prefix: str = "") -> Q:
    """Rows whose asset's bytes are an object in our assets bucket."""
    return ~remote_q(prefix)


@dataclass(frozen=True)
class AssetLocation:
    """Where one asset's bytes are, and how to reach them."""

    href: str
    #: The asset's `format`, where the caller has its row. An href alone does
    #: not say whether it names a file or a store.
    format: str = ""

    @property
    def is_remote(self) -> bool:
        return bool(_REMOTE_RE.match(self.href))

    @property
    def is_store(self) -> bool:
        """Whether this is a Store asset: its bytes are an Upstream store's, and
        which of them is its item's times and its array, not its href."""
        return self.is_remote and self.format == _store_format()

    @property
    def is_drawable(self) -> bool:
        """Whether Titiler can draw this asset: a COG, local or Remote (ADR 0043),
        or a Store asset, read from its store (ADR 0044 §9). Every surface that
        offers a map, a thumbnail or a preview asks this, or :func:`drawable_q`."""
        return self.format == _cog_format() or self.is_store

    @property
    def is_shapes(self) -> bool:
        """Whether this is Shapes: a GeoJSON in our bucket, which the page fetches
        and draws itself, as no tile server does (ADR 0067)."""
        return self.format == _formats().GEOJSON and not self.is_remote

    @property
    def is_showable(self) -> bool:
        """Whether a page can show this asset: Titiler draws it, or it is Shapes (ADR 0067)."""
        return self.is_drawable or self.is_shapes

    @property
    def key(self) -> str:
        """The asset's key in the assets bucket. A Remote asset has none."""
        if self.is_remote:
            raise ValueError(f"A remote asset has no key in our storage: {self.href}")
        return self.href

    def is_stored(self) -> bool:
        """Whether the object is in our assets bucket. Raises when the bucket does not answer."""
        return storage.assets.exists(self.key)

    def fetch(self) -> None:
        """Read every byte of the object in our assets bucket and keep none: raises what the storage raises
        when it cannot serve it, which GDAL does not tell from a file it cannot decode."""
        storage.assets.digest(self.key)

    def public_url(self) -> str:
        """The URL a consumer reads the bytes at: the upstream's own, untouched, for a Remote asset."""
        if self.is_remote:
            return self.href
        return storage.assets.url(self.key)

    def open_raster(self):
        """Open the asset with rasterio for range reads — GDAL fetches only the blocks it needs.

        A Remote asset is opened at its href (GDAL's ``/vsicurl/``; upstreams are
        anonymous, so there is nothing to configure). A local one through the
        assets bucket. Neither is read into memory first (ADR 0043 §7).
        """
        import rasterio

        if self.is_store:
            raise ValueError(f"A Store asset is an upstream store, not a raster file to open: {self.href}")
        if self.is_remote:
            return rasterio.open(self.href)
        return storage.assets.open_raster(self.key)
