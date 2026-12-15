"""Area statistics computed because someone is looking (ADR 0065 §3 to §7).

One asset at one level, in the web request. Two limits protect the web server:
one computation per asset and level at a time, whose rows a second viewer waits
for, and a cap on computations at once across the instance. Both are Redis keys
that expire, so a request that dies holds neither for good.
"""

import logging
from contextlib import contextmanager

from django.conf import settings
from django.core.cache import cache
from django.utils.translation import gettext_lazy as _
from redis.exceptions import LockError

from .area_map import area_map
from .service import compute_asset_stats, has_current_stats, level_has_values, tiles_version

logger = logging.getLogger(__name__)

#: How long a computation may hold its lock and its slot, in seconds. One that
#: takes longer may be started a second time, harmlessly: both write the same rows.
HOLD_SECONDS = 120

#: How long a second viewer waits for the first one's rows, in seconds.
WAIT_SECONDS = 20

#: When whoever was turned away as Busy may ask again, in seconds.
RETRY_AFTER_SECONDS = 5


class Busy(Exception):
    """Not computed now: the cap is reached, or another viewer's computation is taking long."""


class Unavailable(Exception):
    """The areas asked for are not there: what to answer whoever asked, as ``detail``, ``status`` and ``headers``."""

    def __init__(self, detail, status: int, headers: dict | None = None):
        super().__init__(detail)
        self.detail = detail
        self.status = status
        self.headers = headers or {}


def have_stats(asset, levels: list[int]) -> bool:
    """Have ``asset``'s statistics at every one of ``levels`` ready for a request,
    one level after another. Returns whether any was computed for it; raises
    :class:`Unavailable` when one cannot be had."""
    try:
        return any([ensure_level_stats(asset, level) for level in levels])
    except Busy:
        raise Unavailable(
            _("Other areas are being computed just now. Try again in a moment."),
            status=503,
            headers={"Retry-After": str(RETRY_AFTER_SECONDS)},
        ) from None
    except Exception:
        logger.exception("Area statistics failed for asset %d at levels %s", asset.pk, levels)
        raise Unavailable(_("The areas could not be computed."), status=500) from None


def area_map_answer(asset, level: int, statistic: str, own) -> dict:
    """What a page drawing ``asset``'s area map at ``level`` is answered, its
    statistics computed first if need be: ``statistic`` in the colours of the
    area style ``own``, or of the default style without one. Raises
    :class:`Unavailable`."""
    return {
        "computed": have_stats(asset, [level]),
        "has_values": level_has_values(asset, level),
        "version": tiles_version(asset, level),
        **area_map(asset, level, statistic, own),
    }


def ensure_level_stats(asset, level: int) -> bool:
    """
    Have ``asset``'s statistics at ``level`` written and up to date. Returns
    whether they were computed for it, rather than already there. Raises
    :class:`Busy` when they cannot be computed now, and what the computation
    raises when it fails.
    """
    if has_current_stats(asset, [level]):
        return False
    with _held(f"area-statistics:{asset.pk}:{level}", wait=WAIT_SECONDS) as mine:
        if not mine:
            raise Busy
        # Another viewer's computation may be what was waited for.
        if has_current_stats(asset, [level]):
            return False
        with _a_slot() as free:
            if not free:
                raise Busy
            compute_asset_stats(asset, only_level=level)
    return True


@contextmanager
def _held(name, *, wait=0):
    """Hold the lock ``name``, waiting up to ``wait`` seconds for it. Yields whether it was got."""
    lock = cache.lock(name, timeout=HOLD_SECONDS)
    got = lock.acquire(blocking=bool(wait), blocking_timeout=wait or None)
    try:
        yield got
    finally:
        if got:
            try:
                lock.release()
            except LockError:
                logger.warning("%s was held longer than %d s and had expired", name, HOLD_SECONDS)


@contextmanager
def _a_slot():
    """Hold one of the instance's computation slots. Yields whether one was free."""
    for number in range(settings.GEORIVA_AREA_STATISTICS_MAX_CONCURRENT):
        with _held(f"area-statistics-slot:{number}") as got:
            if got:
                yield True
                return
    yield False
