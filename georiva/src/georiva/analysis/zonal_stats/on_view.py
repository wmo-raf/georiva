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

from .service import compute_asset_stats, has_current_stats

logger = logging.getLogger(__name__)

#: How long a computation may hold its lock and its slot, in seconds. One that
#: takes longer may be started a second time, harmlessly: both write the same rows.
HOLD_SECONDS = 120

#: How long a second viewer waits for the first one's rows, in seconds.
WAIT_SECONDS = 20

#: What whoever asked is told when they cannot be computed now, and when they could not be.
BUSY = _("Other areas are being computed just now. Try again in a moment.")
FAILED = _("The areas could not be computed.")


class Busy(Exception):
    """Not computed now: the cap is reached, or another viewer's computation is taking long."""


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
