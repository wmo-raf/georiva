"""Whether what GDAL remembers of a COG is of the data it holds now (#1080).

A COG keeps its key when its data is corrected (ADR 0032), and GDAL, having
opened it once, answers from memory without asking storage again. Django
publishes each timestep's **data version** in Redis
(``core/machine_plane/data_versions.py``), and :func:`reading` compares it with
the one this worker last read under that address: another one, and GDAL is made
to forget the address first. With no version to go by — Redis was not told, or
the COG is being rewritten at this moment — it is made to forget every time.

A version is taken as seen only when nothing older is still being read in this
worker: a reader opened before may yet put an old answer in GDAL's memory, after
it was dropped. Until it is done, GDAL forgets each time and what is drawn is
not **settled**.

:data:`drawing` collects what one request draws its picture from, for
``PreviewCacheMiddleware`` to hold against the ``v`` it was asked under.
"""

import contextlib
import threading
from collections import Counter
from contextvars import ContextVar
from dataclasses import dataclass, field

from app import vsicurl


@dataclass(eq=False)
class CogSource:
    """A COG to open: its address, and the version of the data there, where one is known."""

    address: str
    version: str | None = None
    #: Set once it is opened: whether what is read is surely the data of ``version``.
    settled: bool = False


#: Addresses a worker keeps the last seen version of. Past it all are forgotten, which costs one read each.
SEEN_AT_MOST = 10_000

_lock = threading.Lock()
_seen: dict[str, str] = {}
_readers: dict[str, Counter] = {}


@contextlib.contextmanager
def reading(source: CogSource):
    """Hold ``source`` open, GDAL having first forgotten its address unless it was last read at this version."""
    address, version = source.address, source.version
    with _lock:
        readers = _readers.setdefault(address, Counter())
        if version is None or _seen.get(address) != version:
            _seen.pop(address, None)
            alone = not any(count for held, count in readers.items() if held != version)
            if vsicurl.drop(address) and alone and version is not None:
                if len(_seen) >= SEEN_AT_MOST:
                    _seen.clear()
                _seen[address] = version
        source.settled = version is not None and _seen.get(address) == version
        readers[version] += 1
    try:
        yield
    finally:
        with _lock:
            readers[version] -= 1
            if not +readers:
                _readers.pop(address, None)


@dataclass
class Drawing:
    """What a request's picture is drawn from: each Variable's render config, and its data."""

    configs: list[dict] = field(default_factory=list)
    data: list["Drawn"] = field(default_factory=list)


@dataclass
class Drawn:
    """One timestep's data: where its version is published, the version read there, and what was opened."""

    key: str
    timestep: str
    version: str | None
    source: object

    @property
    def settled(self) -> bool:
        # A store's field is decoded from the store and never held by GDAL.
        return getattr(self.source, "settled", True)


#: Set by the middleware around a request for a picture a cache may keep; unset, nothing is collected.
drawing: ContextVar[Drawing | None] = ContextVar("drawing", default=None)
