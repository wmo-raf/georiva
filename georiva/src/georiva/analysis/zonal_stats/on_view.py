"""Area statistics computed because someone is looking (ADR 0065 §3 to §7).

One asset at one level, in the web request. Two limits protect the web server:
one computation per asset and level at a time, whose rows a second viewer waits
for, and a cap on computations at once across the instance. Both are Redis keys
that expire, so a request that dies holds neither for good.

A Store asset's field is read from its Upstream, which takes seconds where its
statistics take hundredths of one (#984): one read computes every level offered,
and such computations have a cap of their own, so a slow Upstream holds up
nobody viewing a file.
"""

import logging
from contextlib import contextmanager
from time import monotonic

from django.conf import settings
from django.core.cache import cache
from django.utils.translation import gettext_lazy as _
from redis.exceptions import LockError

from georiva.core import values

from .area_map import area_map
from .service import (
    STORE_READ_SECONDS,
    UpstreamNotAnswering,
    compute_asset_stats,
    extent_with_values,
    has_current_stats,
    tiles_version,
)

logger = logging.getLogger(__name__)

#: How long a computation may hold its lock and its slot, in seconds. One that
#: takes longer may be started a second time, harmlessly: both write the same rows.
HOLD_SECONDS = 120

#: How long a second viewer waits for the first one's rows, in seconds.
WAIT_SECONDS = 20

#: The same where the first one is reading an Upstream store: as long as that may take, and a little over.
STORE_WAIT_SECONDS = STORE_READ_SECONDS + 5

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
    except UpstreamNotAnswering as why:
        logger.warning("Area statistics: no answer from upstream for asset %d", asset.pk, exc_info=why)
        raise Unavailable(
            _("The source of these values did not answer. Try again in a moment."),
            status=503,
            headers={"Retry-After": str(RETRY_AFTER_SECONDS)},
        ) from None
    except values.StepNotHeld as why:
        logger.warning("Area statistics: upstream no longer holds asset %d: %s", asset.pk, why)
        raise Unavailable(_("The source of these values no longer has this time."), status=502) from None
    except values.StoreUnreadable as why:
        logger.warning("Area statistics: asset %d cannot be read from upstream: %s", asset.pk, why)
        raise Unavailable(
            _("These values cannot be read from their source. An administrator needs to re-check its feed."), status=502
        ) from None
    except Exception:
        logger.exception("Area statistics failed for asset %d at levels %s", asset.pk, levels)
        raise Unavailable(_("The areas could not be computed."), status=500) from None


def area_map_answer(asset, level: int, statistic: str, own) -> dict:
    """What a page drawing ``asset``'s area map at ``level`` is answered, its
    statistics computed first if need be: ``statistic`` in the colours of the
    area style ``own``, or of the default style without one. Raises
    :class:`Unavailable`."""
    computed = have_stats(asset, [level])
    bounds = extent_with_values(asset, level)
    return {
        "computed": computed,
        "has_values": bounds is not None,
        "bounds": bounds,
        "version": tiles_version(asset, level),
        **area_map(asset, level, statistic, own),
    }


def ensure_level_stats(asset, level: int) -> bool:
    """
    Have ``asset``'s statistics at ``level`` written and up to date. Returns
    whether they were computed for it, rather than already there. Raises
    :class:`Busy` when they cannot be computed now, and what the computation
    raises when it fails. A Store asset's are computed at every level its
    collection lists, from the one read.
    """
    if has_current_stats(asset, [level]):
        return False
    from_store = asset.location.is_store
    if from_store:
        lock, wait = f"area-statistics:{asset.pk}", STORE_WAIT_SECONDS
    else:
        lock, wait = f"area-statistics:{asset.pk}:{level}", WAIT_SECONDS
    asked_at = monotonic()
    with _held(lock, wait=wait) as mine:
        if not mine:
            raise Busy
        # Another viewer's computation may be what was waited for.
        if has_current_stats(asset, [level]):
            return False
        if monotonic() - asked_at > 1 and from_store:
            # It failed: a read of this viewer's own could take as long again.
            raise UpstreamNotAnswering("the read another viewer was waiting for did not succeed")
        with _a_slot(upstream=from_store) as free:
            if not free:
                raise Busy
            compute_asset_stats(asset, only_level=None if from_store else level)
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
def _a_slot(*, upstream=False):
    """Hold one of the instance's computation slots, or of those for reading
    an Upstream store. Yields whether one was free."""
    if upstream:
        slots, name = settings.GEORIVA_AREA_STATISTICS_MAX_CONCURRENT_UPSTREAM, "area-statistics-upstream-slot"
    else:
        slots, name = settings.GEORIVA_AREA_STATISTICS_MAX_CONCURRENT, "area-statistics-slot"
    for number in range(slots):
        with _held(f"{name}:{number}") as got:
            if got:
                yield True
                return
    yield False
