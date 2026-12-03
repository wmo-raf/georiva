"""Where this service reads our own COGs, and how storage lets it in (ADR 0057 §6).

The assets bucket lets anyone read except under a Restricted prefix, where its
policy denies anonymous reads (``Principal: *``). Tiles, previews, ``/info``,
``/statistics`` and point reads follow visibility only, so this service must
never be anonymous to the bucket: every read of our storage goes through GDAL's
``/vsis3/`` handler, signed with the MinIO credentials the service already
holds, at the internal endpoint. Which prefix is Restricted is not known here
and need not be — every read is signed alike, and who may see what was settled
by nginx before the request arrived (ADR 0015).

A Remote asset is not ours and is still read at its upstream URL, anonymously,
over ``/vsicurl/`` (ADR 0043); a Store asset is read by :mod:`app.store`.

The test harness points ``MINIO_HOST`` at a directory instead, and is read as
files.
"""

import logging
import os
from urllib.parse import urlsplit

from app import config

logger = logging.getLogger(__name__)


def _is_object_store(host: str) -> bool:
    return host.startswith(("http://", "https://"))


def address(key: str) -> str:
    """The name GDAL opens the object at ``key`` of the assets bucket by."""
    if _is_object_store(config.MINIO_HOST):
        return f"/vsis3/{config.MINIO_BUCKET_NAME}/{key}"
    return f"{config.MINIO_HOST}/{config.MINIO_BUCKET_NAME}/{key}"


def gdal_options(host: str, access_key: str, secret_key: str, region: str) -> dict[str, str]:
    """GDAL's configuration for a signed ``/vsis3/`` read of the store at ``host``.

    Without credentials the reads are made anonymously, as they were before
    #889: an Open collection still draws, and only a Restricted one is refused.
    """
    if not _is_object_store(host):
        return {}
    parts = urlsplit(host)
    options = {
        "AWS_S3_ENDPOINT": parts.netloc,
        "AWS_HTTPS": "YES" if parts.scheme == "https" else "NO",
        "AWS_VIRTUAL_HOSTING": "FALSE",
    }
    if access_key and secret_key:
        options |= {"AWS_ACCESS_KEY_ID": access_key, "AWS_SECRET_ACCESS_KEY": secret_key}
    else:
        options["AWS_NO_SIGN_REQUEST"] = "YES"
    options["AWS_REGION"] = region
    return options


def sign_reads(host: str, access_key: str, secret_key: str, region: str, environ=os.environ) -> None:
    """Put the signed-read configuration where GDAL looks for it.

    GDAL reads its configuration from the environment, and nothing else in this
    service reads these names for our storage: Upstream stores are opened with
    credentials of their own (anonymous, :mod:`app.store`). An operator's own
    setting of any of them is kept.
    """
    options = gdal_options(host, access_key, secret_key, region)
    if options.get("AWS_NO_SIGN_REQUEST") == "YES":
        logger.error(
            "MINIO_ACCESS_KEY / MINIO_SECRET_KEY are not set: our COGs are read anonymously, "
            "and every Restricted collection's tiles will fail (ADR 0057 §6)"
        )
    for name, value in options.items():
        environ.setdefault(name, value)


sign_reads(config.MINIO_HOST, config.MINIO_ACCESS_KEY, config.MINIO_SECRET_KEY, config.MINIO_REGION_NAME)
