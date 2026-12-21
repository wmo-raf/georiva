"""Limits on what runs at once across the instance, held in Redis.

A lock, and a number of slots, that a web request takes for the length of some
costly work. Both are keys that expire, so a process that dies holds neither for
good; work that outlasts its hold may be joined by another's, so what they
protect must be safe to do twice.
"""

import logging
from contextlib import contextmanager

from django.core.cache import cache
from redis.exceptions import LockError

logger = logging.getLogger(__name__)


@contextmanager
def held(name: str, *, seconds: float, wait: float = 0):
    """Hold the lock ``name`` for at most ``seconds``, waiting up to ``wait``
    seconds for it. Yields whether it was got."""
    lock = cache.lock(name, timeout=seconds)
    got = lock.acquire(blocking=bool(wait), blocking_timeout=wait or None)
    try:
        yield got
    finally:
        if got:
            try:
                lock.release()
            except LockError:
                logger.warning("%s was held longer than %d s and had expired", name, seconds)


@contextmanager
def a_slot(name: str, *, slots: int, seconds: float):
    """Hold one of the ``slots`` called ``name`` for at most ``seconds``. Yields
    whether one was free."""
    for number in range(slots):
        with held(f"{name}:{number}", seconds=seconds) as got:
            if got:
                yield True
                return
    yield False
