"""What rasterio is given to open our rasters with: a filesystem whose failures it survives.

rasterio's read callback (``pyopener_read`` in 1.5.2) lets an exception out as a count of
2**64 - 1 bytes read, which on the first read of a file aborts the process (#1104). So a
read that fails is answered with no bytes here, and its error is raised once GDAL is done:
when the raster has been opened, or at the end of the ``with`` it is read in.
"""

import logging

from celery.exceptions import SoftTimeLimitExceeded
from rasterio.errors import RasterioError, RasterioIOError
from rasterio.io import DatasetReader

logger = logging.getLogger(__name__)


def open_raster_with(filesystem, path: str) -> DatasetReader:
    """``path`` opened with rasterio through ``filesystem``, an fsspec one. Read it in a ``with``.

    A read that fails is raised as ``RasterioIOError`` from the filesystem's own error, even
    where GDAL goes on without what was not read: the raster's CRS, its nodata, its mask.
    """
    import rasterio

    opener = _Opener(filesystem, path)
    try:
        raster = rasterio.open(path, opener=opener)
    except RasterioError:
        opener.raise_failure()
        raise
    if opener.failure is not None:
        raster.close()
        opener.raise_failure()
    # rasterio.open has no say in the class it answers with.
    raster.__class__ = _Raster
    raster.opener = opener
    return raster


class _Raster(DatasetReader):
    """An open raster whose ``with`` ends in the error its reads met, if they met one."""

    def __exit__(self, exc_type, exc, traceback):
        super().__exit__(exc_type, exc, traceback)
        # What the block raised came of the failed read, unless it is the task being stopped.
        if exc_type is None or issubclass(exc_type, Exception):
            self.opener.raise_failure()


class _Opener:
    """``filesystem``, for one raster, whose files are :class:`_File`."""

    def __init__(self, filesystem, path: str):
        self._filesystem = filesystem
        self._path = path
        #: The first error a read met. Nothing is served after it: GDAL ignores a mask or an
        #: overview it could not read, and would go on to give values without them.
        self.failure: BaseException | None = None

    def __getattr__(self, name):
        return getattr(self._filesystem, name)

    def open(self, path, mode="rb", **kwargs):
        return _File(self, self._filesystem.open(path, mode=mode, **kwargs))

    def failed(self, error: BaseException) -> None:
        self.failure = error
        logger.warning("Reading %s failed: %r", self._path, error)

    def raise_failure(self) -> None:
        """Raise what a read met, if one failed: as it is when it is the task being stopped, which
        Celery raises wherever the task is (ADR 0071), else as a ``RasterioIOError``."""
        error = self.failure
        if error is None:
            return
        if isinstance(error, SoftTimeLimitExceeded) or not isinstance(error, Exception):
            raise error
        raise RasterioIOError(f"{self._path} could not be read: {error!r}") from error


class _File:
    """An open file that answers a read that fails with no bytes, which GDAL takes for an I/O error."""

    def __init__(self, opener: _Opener, file):
        self._opener = opener
        self._file = file

    def __enter__(self):
        self._file.__enter__()
        return self

    def __exit__(self, *exc_info):
        return self._file.__exit__(*exc_info)

    def __getattr__(self, name):
        return getattr(self._file, name)

    def read(self, size: int = -1) -> bytes:
        if self._opener.failure is not None:
            return b""
        try:
            return self._file.read(size)
        except BaseException as error:
            self._opener.failed(error)
            return b""
