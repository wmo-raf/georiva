import logging
import time

import redis
from starlette.concurrency import run_in_threadpool
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request

from app import dependencies
from app.freshness import Drawing, drawing

logger = logging.getLogger(__name__)


class RequestLoggingMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next):
        start = time.perf_counter()
        response = await call_next(request)
        elapsed_ms = (time.perf_counter() - start) * 1000
        logger.info(
            "%s %s → %d (%.1fms)",
            request.method,
            request.url.path,
            response.status_code,
            elapsed_ms,
        )
        return response


#: The URL names everything the pixels depend on, so the response never changes under it.
_IMMUTABLE = "public, max-age=31536000, immutable"

#: The pictures a cache may keep, by the last segment of their address, and which
#: of a config's tokens names what they are drawn with: a texture bakes in no palette.
_CACHEABLE = {
    "preview.webp": "style_version",
    "encoded-preview.png": "texture_version",
    "vector-preview.png": "texture_version",
}


class PreviewCacheMiddleware(BaseHTTPMiddleware):
    """Declares a preview or an encoded texture cacheable when its ``v`` names what was drawn (#1080).

    Django writes ``v`` as ``{render token}-{data version}``, for the vector
    texture u's and v's joined by a dot (``core/machine_plane/addresses.py``),
    and publishes both halves in Redis. One that names another range, style or
    data than the picture was drawn from, or names none, is ``no-store``: kept,
    it would answer that address with the wrong picture for as long as a cache
    lives. So is one whose data was rewritten meanwhile, and one drawn with a
    config or data Django has given no version. Errors are left alone.
    """

    async def dispatch(self, request: Request, call_next):
        token = _CACHEABLE.get(request.url.path.rsplit("/", 1)[-1])
        if token is None:
            return await call_next(request)
        drawn = Drawing()
        # The routes run in contexts copied from this one, and so fill in this very object.
        reset = drawing.set(drawn)
        try:
            response = await call_next(request)
        finally:
            drawing.reset(reset)
        if response.status_code == 200:
            described = await run_in_threadpool(_describes, request.query_params.get("v"), drawn, token)
            response.headers["Cache-Control"] = _IMMUTABLE if described else "no-store"
        return response


def _describes(v: str | None, drawn: Drawing, token: str) -> bool:
    """Whether ``v`` names the configs and the data ``drawn``, and the data is still that."""
    renders = [config.get(token) for config in drawn.configs]
    if not renders or not all(renders) or not all(data.version and data.settled for data in drawn.data):
        return False
    if v != ".".join(f"{render}-{data.version}" for render, data in zip(renders, drawn.data, strict=True)):
        return False
    try:
        return all(dependencies.data_version(data.key, data.timestep) == data.version for data in drawn.data)
    except redis.RedisError as exc:
        logger.warning("Not cached: its data version could not be read again: %s", exc)
        return False
