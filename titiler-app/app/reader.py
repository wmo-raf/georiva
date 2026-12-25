"""How this service opens a COG, and what it makes of a failure to open one.

Every raster route here — the tile factory's, the encoded texture, the point
read GetFeatureInfo goes through — reaches its bytes by opening a URL
``dependencies.resolve_source`` gave it. For an asset in our storage that URL
is built from the request path, and no Asset row is consulted on the way, so a
client is free to ask for a timestep that has not landed yet, and clients do: a
viewer prefetches the next step, a verification script follows a STAC link the
instant it appears. For a Remote asset it is the upstream's own URL, read by
range exactly as ours is (ADR 0043). For a Store asset it is no URL at all but
a :class:`app.store.StoreSlice`, and the field it names is decoded from the
upstream store into memory and read from there (ADR 0044 §9).

That is a fine thing to answer *not yet* to. What it must not do is make the
answer permanent, which is what happens when GDAL is left to cache the failed
lookup (see :mod:`app.vsicurl`). Nor may a success be: a COG rewritten at its
key is read again once Django says its data changed (:mod:`app.freshness`). So a failed open is always followed by
dropping GDAL's memory of it, and the reader here is the one place that
happens — it is the seam every route already shares.
"""

import logging

from rasterio._err import CPLE_BaseError
from rasterio.errors import RasterioIOError
from rio_tiler.constants import WGS84_CRS
from rio_tiler.errors import PointOutsideBounds
from rio_tiler.io import Reader

from app import freshness, longitudes, store, vsicurl

# Not merely a setting this module happens to read: no read below is correct
# without it, because GDAL would otherwise cache a listing of the directory
# each COG sits in and never see a sibling written afterwards — the other half
# of #400. Importing the name is how that dependency is stated, and importing
# this module is what every read in this service does.
from app.config import GDAL_DISABLE_READDIR_ON_OPEN  # noqa: F401

logger = logging.getLogger(__name__)

#: How storage spells *there is nothing at this address*. MinIO answers a
#: missing object with HTTP 404, which GDAL's ``/vsis3/`` — how our own COGs are
#: read, signed (``app.assets``) — raises as ``ObjectNotFound`` with S3's own
#: words; the local-filesystem backend the tests read through says ENOENT.
#: Matched on the whole phrase and never on the bare number, which appears in
#: perfectly ordinary asset paths — ``t_140400.tif`` contains "404" and has
#: nothing to do with one.
_NOT_FOUND_PHRASES = (
    "HTTP response code: 404",
    "The specified key does not exist",
    "No such file or directory",
    "does not exist in the file system",
)


def is_not_found(exc: Exception) -> bool:
    """Whether ``exc`` says the object is absent, rather than unreadable.

    The distinction decides both what the client is told and whether a retry
    could possibly help: absent is an honest answer to give right now, while
    anything else — a 503 from a busy MinIO, a connection reset — is a claim
    about this moment that the very next moment may contradict.
    """
    message = str(exc)
    return any(phrase in message for phrase in _NOT_FOUND_PHRASES)


class ResilientReader(Reader):
    """A rio-tiler reader that never lets a failed open become permanent.

    On failure it always drops GDAL's cached lookup for the path, so that a
    COG landing a second later is visible to the *next* request rather than
    only to the next process. Whether it also retries the open immediately
    depends on what failed:

    - **Absent** — no retry. Storage has answered, and asking twice would only
      double the cost of the very common case where a client is genuinely
      ahead of the data. The cache is still dropped, which is what turns "this
      timestep is not written yet" back into a question rather than a verdict.
    - **Anything else** — one retry. A 503 is a statement about how busy MinIO
      was a millisecond ago, and the request in hand can still be answered
      correctly; that is precisely the failure #400 was reported for.

    Opening is deliberately the whole of it. What GDAL caches per path is the
    *file property* — does this object exist, how big is it — which is settled
    at open; a range read that fails afterwards fails this request and leaves
    nothing behind to poison the next one.

    What it reads are values: a file packed as integers with a scale and an
    offset is read with them applied, after its missing cells are masked, as
    Django's own reader (``core.values``) reads it (#1077). A file declaring
    neither is read in its own dtype, as it is.

    A map kept on longitudes 0..360 is read from 180 west, so a place west of
    Greenwich is on it, and one that says no projection as latitudes and
    longitudes (:mod:`app.longitudes`).
    """

    def __attrs_post_init__(self):
        try:
            self._prepare()
        except BaseException:
            # Nobody holds a reader that failed to open, to close it.
            self._ctx_stack.close()
            raise

    def _prepare(self):
        self._open()
        view, self._from_180_west = self._ctx_stack.enter_context(longitudes.from_180_west(self.dataset))
        if view is not None:
            self.dataset = view
            super().__attrs_post_init__()
        if any(scale != 1.0 for scale in self.dataset.scales) or any(self.dataset.offsets):
            # rio-tiler's own: every read made through this reader takes it.
            self.options = {"unscale": True, **self.options}

    def _open(self):
        if isinstance(self.input, store.StoreSlice):
            # Not a file: the field is read from the store, and what is
            # tiled is that field held in memory. Nothing for GDAL to cache.
            self.dataset = self._ctx_stack.enter_context(store.open_field(self.input))
            super().__attrs_post_init__()
            return

        if isinstance(self.input, freshness.CogSource):
            source, self.input = self.input, self.input.address
            self._ctx_stack.enter_context(freshness.reading(source))

        try:
            super().__attrs_post_init__()
            return
        except RasterioIOError as exc:
            dropped = vsicurl.forget(self.input)
            if is_not_found(exc) or not dropped:
                raise
            logger.warning("Retrying %s after a transient storage failure: %s", self.input, exc)

        super().__attrs_post_init__()

    def point(self, lon, lat, coord_crs=WGS84_CRS, **kwargs):
        # Laid out from 180 west, the cell centred on 180 is the first: its western half is just short of 180 east.
        if self._from_180_west and coord_crs == WGS84_CRS and self.bounds[2] < lon <= 180:
            lon -= 360
        try:
            return super().point(lon, lat, coord_crs=coord_crs, **kwargs)
        except CPLE_BaseError as exc:
            if "outside of projection domain" not in str(exc):
                raise
            # A satellite's grid has no coordinates for the far side of the Earth: the point is off the raster.
            raise PointOutsideBounds(str(exc)) from exc
