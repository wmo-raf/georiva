"""
GeoRiva Storage Manager

Multi-bucket storage interface for GeoRiva's data pipeline.

One path grammar, no per-bucket exceptions: the first segment of every key is
the owning organisation's slug.

Bucket layout:
    georiva-incoming/  User-uploaded raw data
        {org}/{catalog}/{collection}/file.ext
    georiva-sources/   Plugin-collected data
        {org}/{catalog}/{collection}/file.ext
    georiva-archive/   Raw copy before processing
        {org}/{incoming|sources}/{catalog}/{collection}/file.ext
    georiva-assets/    Final processed datasets
        {org}/{catalog}/{collection}/{variable}/{year}/{month}/{day}/file.ext
    georiva-publications/  Data transposed for a reader that is not GeoRiva
        {org}/{publication-slug}/...
    georiva-previews/  A derived product's previews, for a day
        {org}/previews/{preview key}.json|.png

Flow:
    incoming/sources → process → assets
                     └→ archive (raw copy)
                     └→ publications (re-exported for a foreign reader)
"""

import logging
import mimetypes
from datetime import datetime
from hashlib import sha256
from typing import BinaryIO

from django.conf import settings
from django.core.files.base import ContentFile
from django.core.files.storage import storages

logger = logging.getLogger(__name__)


# =============================================================================
# Bucket Registry
# =============================================================================


#: The error codes S3 (and MinIO) answer a request about a key that does not exist with.
_MISSING_KEY_CODES = ("404", "NoSuchKey", "NotFound")

#: How ``Bucket.version_of`` marks a VersionId, telling it apart from the
#: ``ETag@LastModified`` form older FileIngestion rows hold (#773).
_VERSION_ID_PREFIX = "vid:"


#: What S3 answers when the write a request names is not there any more.
_WRITE_GONE_CODES = ("PreconditionFailed", "NoSuchVersion", *_MISSING_KEY_CODES)


def content_digest(file: BinaryIO) -> str:
    """The SHA-256 of what ``file`` holds from here on, read in chunks."""
    digest = sha256()
    while chunk := file.read(8 * 1024 * 1024):
        digest.update(chunk)
    return digest.hexdigest()


#: The GDAL options every raster in our buckets is opened with. GDAL lists no
#: folder for sidecar files: a COG has none, each listing is an S3 LIST, and a
#: listing a long-lived worker kept hid every object written into that folder
#: after it (5be93d8).
RASTER_OPEN_OPTIONS = {"GDAL_DISABLE_READDIR_ON_OPEN": "EMPTY_DIR"}


def raster_open_env():
    """The rasterio environment a raster is opened in: the one already entered on
    this thread when it sets :data:`RASTER_OPEN_OPTIONS` — a values session's,
    whose credentials are set up once for all its reads (#900) — else a new one.

    A new ``rasterio.Env`` builds a fresh credentials session (a boto3 Session)
    whenever AWS keys are in the environment, which costs more than a small read.
    """
    from contextlib import nullcontext

    import rasterio.env

    if rasterio.env.hasenv():
        active = rasterio.env.getenv()
        if all(active.get(name) == value for name, value in RASTER_OPEN_OPTIONS.items()):
            return nullcontext()
    return rasterio.Env(**RASTER_OPEN_OPTIONS)


class BucketType:
    """Known bucket types in GeoRiva."""

    INCOMING = "incoming"
    SOURCES = "sources"
    ARCHIVE = "archive"
    ASSETS = "assets"
    ZARR = "zarr"
    PUBLICATIONS = "publications"
    QUARANTINE = "quarantine"
    PREVIEWS = "previews"

    ALL = [INCOMING, SOURCES, ARCHIVE, ASSETS, ZARR, PUBLICATIONS, QUARANTINE, PREVIEWS]


def get_bucket_config() -> dict[str, str]:
    """
    Get bucket name mapping from settings.

    Falls back to defaults if not configured.
    """
    return getattr(
        settings,
        "GEORIVA_BUCKETS",
        {
            BucketType.INCOMING: "georiva-incoming",
            BucketType.SOURCES: "georiva-sources",
            BucketType.ARCHIVE: "georiva-archive",
            BucketType.ASSETS: "georiva-assets",
        },
    )


# =============================================================================
# Single Bucket Handle
# =============================================================================


class Bucket:
    """
    Interface to a single storage bucket.

    Wraps a Django storage backend and provides file operations
    scoped to one bucket.
    """

    def __init__(self, bucket_type: str, storage_name: str):
        self.bucket_type = bucket_type
        self.storage_name = storage_name
        self._storage = None

    def __repr__(self):
        return f"Bucket({self.bucket_type!r}, storage={self.storage_name!r})"

    @property
    def storage(self):
        """Lazy-load the Django storage backend."""
        if self._storage is None:
            self._storage = storages[self.storage_name]
        return self._storage

    @property
    def is_s3(self) -> bool:
        return hasattr(self.storage, "bucket")

    @property
    def is_local(self) -> bool:
        # Asked by class, not by a ``location`` attribute: S3Storage has one too (its
        # key prefix), and a bucket on S3 taken for a directory has no path to open.
        from django.core.files.storage import FileSystemStorage

        return isinstance(self.storage, FileSystemStorage)

    @property
    def bucket_name(self) -> str:
        """Return the S3 bucket name, or the local storage root."""
        if self.is_s3:
            return self.storage.bucket_name
        return getattr(self.storage, "location", self.storage_name)

    # ---- Core file operations -----------------------------------------------

    def exists(self, path: str) -> bool:
        return self.storage.exists(path)

    def save(self, path: str, content) -> str:
        """
        Save content to a path in this bucket.

        Args:
            path: Destination path relative to bucket root.
            content: bytes, file-like object, or Django File.

        Returns:
            The actual saved path.
        """
        if isinstance(content, bytes):
            content = ContentFile(content)

        return self.storage.save(path, content)

    def read_bytes(self, path: str) -> bytes:
        with self.storage.open(path, "rb") as f:
            return f.read()

    def open(self, path: str, mode: str = "rb") -> BinaryIO:
        return self.storage.open(path, mode)

    def open_raster(self, path: str):
        """Open a raster object with rasterio for range reads, without downloading it.

        ``self.open`` will not do: django-storages' S3 file spools the whole
        object to a temporary file on first read. GDAL is handed an fsspec
        filesystem instead, which serves each block it asks for as one ranged
        request (a seek and read on a local file).

        GDAL is told not to list the object's folder for sidecar files: a COG has none,
        each listing is an S3 LIST, and a listing a long-lived worker kept hid every
        object written into that folder after it (the next forecast step).

        A read that storage fails is a ``RasterioIOError``, here or on reading the raster.
        """
        import fsspec

        from .raster_opener import open_raster_with

        with raster_open_env():
            if self.is_local:
                return open_raster_with(fsspec.filesystem("file"), self.storage.path(path))
            return open_raster_with(storage.get_zarr_fs(), f"{self.bucket_name}/{path}")

    def delete(self, path: str) -> bool:
        """Delete a file. Returns True if it existed."""
        if self.exists(path):
            self.storage.delete(path)
            return True
        return False

    def _head(self, path: str) -> dict | None:
        """S3's HEAD of ``path``, or None when nothing is stored there."""
        from botocore.exceptions import ClientError

        try:
            return self.storage.connection.meta.client.head_object(Bucket=self.storage.bucket_name, Key=path)
        except ClientError as e:
            if e.response.get("Error", {}).get("Code") in _MISSING_KEY_CODES:
                return None
            raise

    def _delete_version_and_older(self, path: str, version_id: str) -> bool:
        """Delete version ``version_id`` of ``path`` and every older one; False when it is gone.

        An older version is a write superseded before the one read was ingested — one a
        partial ingest kept, or a delivery overwritten before its turn. Left behind, it
        would be current again once the one read is gone, and ingested after it. A later
        version is never touched. S3 answers a delete of a version already gone with
        success, so the listing is what says whether it was there.
        """
        client = self.storage.connection.meta.client
        # Newest first, as S3 lists a key's versions; the prefix may match longer keys too.
        listed = [
            v["VersionId"]
            for page in client.get_paginator("list_object_versions").paginate(
                Bucket=self.storage.bucket_name, Prefix=path
            )
            for v in page.get("Versions", [])
            if v["Key"] == path
        ]
        if version_id not in listed:
            return False
        for older in listed[listed.index(version_id) :]:
            client.delete_object(Bucket=self.storage.bucket_name, Key=path, VersionId=older)
        return True

    @staticmethod
    def _version_from_head(head: dict) -> str:
        """A write to a versioned bucket is its VersionId. One from before versioning was
        turned on has none (or "null"), and is named as on an unversioned bucket."""
        version_id = head.get("VersionId")
        if version_id and version_id != "null":
            return f"{_VERSION_ID_PREFIX}{version_id}"
        return f"{head['ETag']}@{head['LastModified'].isoformat()}"

    def version_of(self, path: str) -> str | None:
        """Which write of ``path`` is stored now, or None when nothing is.

        On a versioned S3 bucket (``incoming``, #773) its VersionId, which no other
        write shares; on an unversioned one, or for a write from before versioning,
        its ETag and last-modified time, so the same bytes written again are still a
        different write; locally its size and modified time. Only compared, never
        parsed outside this class.
        """
        if self.is_s3:
            head = self._head(path)
            return None if head is None else self._version_from_head(head)

        if not self.exists(path):
            return None
        return f"{self.size(path)}@{self.modified_time(path).isoformat()}"

    @staticmethod
    def version_in_event(s3_object: dict) -> str | None:
        """Which write a Bucket notification reports (its ``s3.object``), as ``version_of`` names
        it; None from an unversioned bucket, whose notification does not say."""
        version_id = s3_object.get("versionId")
        return f"{_VERSION_ID_PREFIX}{version_id}" if version_id and version_id != "null" else None

    @staticmethod
    def same_etag(version: str, other: str) -> bool:
        """Whether two versions carry one ETag, which says their content is the same.

        Different ETags say nothing: a multipart upload's depends on the size of its
        parts. A VersionId or a local version carries none.
        """
        etag, _, _ = version.partition("@")
        return etag.startswith('"') and etag == other.partition("@")[0]

    def digest(self, path: str) -> str:
        """The SHA-256 of what is stored at ``path``, which reads all of it."""
        with self.open(path) as f:
            return content_digest(f)

    def _at_version(self, version: str) -> dict:
        """What names the write ``version`` in a copy or a GET, and fails it when that write is gone."""
        if version.startswith(_VERSION_ID_PREFIX):
            return {"VersionId": version.removeprefix(_VERSION_ID_PREFIX)}
        return {"IfMatch": version.partition("@")[0]}

    def delete_if_version(self, path: str, version: str | None) -> bool:
        """Delete the write of ``path`` that ``version`` names, and no other; True if deleted.

        A VersionId is deleted as that version, with every older one behind it, so a
        later write under the key — byte-identical or not — is never touched, and an
        earlier one never comes back. Any other form is deleted only while it is
        still the current write: on S3 conditional on its ETag, and as the write
        from before versioning (the "null" version), so on a versioned bucket a
        byte-identical write landing after the check is kept too. On an
        unversioned bucket that last race remains (#773).
        """
        if version is None:
            return False

        if self.is_s3:
            client = self.storage.connection.meta.client
            if version.startswith(_VERSION_ID_PREFIX):
                return self._delete_version_and_older(path, version.removeprefix(_VERSION_ID_PREFIX))

            head = self._head(path)
            if head is None or self._version_from_head(head) != version:
                return False

            from botocore.exceptions import ClientError

            etag, _, _ = version.partition("@")
            try:
                client.delete_object(Bucket=self.storage.bucket_name, Key=path, VersionId="null", IfMatch=etag)
            except ClientError as e:
                if e.response.get("Error", {}).get("Code") == "PreconditionFailed":
                    return False
                raise
            return True

        if self.version_of(path) != version:
            return False
        self.storage.delete(path)
        return True

    def put(self, path: str, content) -> tuple[str, str | None]:
        """Write ``content`` to ``path``; return the path stored and a receipt for
        this write, which ``delete_if_written`` takes (#771).

        On S3 one single-part PUT, its receipt the ETag the PUT answered with:
        nothing is asked after it, so no other write can be taken for this one.
        Single-part, its ETag is the content's MD5 — writes meant to be told
        apart must differ in their bytes (``AssetWriter`` stamps each COG with a
        write id) — and an object is at most 5 GB. It goes to the client, not
        django-storages: ``path`` is the key exactly (no ``location`` prefix, an
        existing key overwritten whatever ``file_overwrite`` says), with the
        bucket's ACL and a content type guessed from the key. Locally a save,
        its receipt ``version_of`` as read just after.
        """
        if self.is_s3:
            content_type, _ = mimetypes.guess_type(path)
            params = {
                "Bucket": self.storage.bucket_name,
                "Key": path,
                "Body": content,
                "ContentType": content_type or "application/octet-stream",
            }
            if acl := getattr(self.storage, "default_acl", None):
                params["ACL"] = acl
            response = self.storage.connection.meta.client.put_object(**params)
            return path, response["ETag"]

        stored = self.save(path, content)
        return stored, self.version_of(stored)

    @staticmethod
    def surely_not_put(error: Exception) -> bool:
        """Whether ``error``, raised by ``put``, says for certain that nothing was stored: storage answered the one
        request made, and refused it. A lost answer, a server or proxy error, or a refusal of a repeated request
        (the first may have been stored) is no such word."""
        from botocore.exceptions import ClientError

        if not isinstance(error, ClientError):
            return False
        answer = error.response.get("ResponseMetadata", {})
        status = answer.get("HTTPStatusCode", 0)
        # 507: MinIO's disk is full.
        return answer.get("RetryAttempts", 0) == 0 and (400 <= status < 500 or status == 507)

    def delete_if_written(self, path: str, receipt: str | None) -> bool:
        """Delete ``path`` only while it holds the write ``put`` gave ``receipt``
        for; True if deleted. Any other write under the key is kept.

        On S3 one request, conditional on the ETag, so a write landing at any
        moment is kept. Locally a check, then the delete — dev only.
        """
        if receipt is None:
            return False

        if self.is_s3:
            from botocore.exceptions import ClientError

            try:
                self.storage.connection.meta.client.delete_object(
                    Bucket=self.storage.bucket_name, Key=path, IfMatch=receipt
                )
            except ClientError as e:
                if e.response.get("Error", {}).get("Code") in ("PreconditionFailed", *_MISSING_KEY_CODES):
                    return False
                raise
            return True

        if self.version_of(path) != receipt:
            return False
        self.storage.delete(path)
        return True

    def url(self, path: str) -> str:
        return self.storage.url(path)

    def size(self, path: str) -> int:
        return self.storage.size(path)

    def modified_time(self, path: str):
        return self.storage.get_modified_time(path)

    def written_at(self, path: str) -> datetime | None:
        """When the write of ``path`` stored now was made, or None when nothing is stored.

        Unlike ``modified_time``, a missing key is an answer and any other failure is
        raised, so the two can be told apart. S3 answers to the whole second, rounded down.
        """
        if self.is_s3:
            head = self._head(path)
            return None if head is None else head["LastModified"]
        return self.modified_time(path) if self.exists(path) else None

    # ---- Listing ------------------------------------------------------------

    def list_files(self, path: str = "", recursive: bool = False) -> list[dict]:
        """
        List files under a path.

        Returns:
            List of dicts: {'path', 'size', 'modified'}
        """
        files = []

        try:
            dirs, filenames = self.storage.listdir(path)

            for filename in filenames:
                file_path = f"{path}/{filename}" if path else filename
                try:
                    files.append(
                        {
                            "path": file_path,
                            "size": self.storage.size(file_path),
                            "modified": self.storage.get_modified_time(file_path),
                        }
                    )
                except Exception as e:
                    logger.warning("Could not get info for %s: %s", file_path, e)
                    files.append({"path": file_path})

            if recursive:
                for dir_name in dirs:
                    dir_path = f"{path}/{dir_name}" if path else dir_name
                    files.extend(self.list_files(dir_path, recursive=True))

        except Exception as e:
            logger.error("Failed to list files in %s: %s", path, e)

        return files

    def list_keys(self, path: str = "", recursive: bool = True, on_error=None) -> list[str]:
        """Key names under a path, and nothing else.

        ``list_files`` costs two extra API calls per object to fill in size and
        modified time. A caller that only wants to delete a prefix, or count
        what is under one, is paying three requests where it needs one — and a
        published area is thousands of small objects.

        A path nothing was ever written under holds no keys. A folder that
        cannot be listed raises: an empty answer would have a delete report
        success and leave everything there (#1081). A caller that would rather
        have what could be listed passes ``on_error``, called with the folder's
        path and the exception; that folder is then left out.
        """
        keys = []

        try:
            dirs, filenames = self.storage.listdir(path)
        except FileNotFoundError:
            # A prefix nobody has written to yet. S3 answers with an empty
            # listing; local storage raises. Both mean "nothing there", which is
            # an ordinary answer on a first run — not a failure worth logging.
            return keys
        except Exception as e:
            if on_error is None:
                raise
            logger.error("Failed to list keys in %s: %s", path, e)
            on_error(path, e)
            return keys

        keys.extend(f"{path}/{name}" if path else name for name in filenames)

        if recursive:
            for dir_name in dirs:
                dir_path = f"{path}/{dir_name}" if path else dir_name
                keys.extend(self.list_keys(dir_path, recursive=True, on_error=on_error))

        return keys

    def folder_size(self, path: str) -> int:
        """The bytes every object under the folder ``path`` takes together.

        On S3 the listing gives them, a thousand objects a request, where
        ``list_files`` asks about each object.
        """
        if not self.is_s3:
            return sum(entry.get("size") or 0 for entry in self.list_files(path, recursive=True))
        pages = self.storage.connection.meta.client.get_paginator("list_objects_v2").paginate(
            Bucket=self.storage.bucket_name, Prefix=f"{path.rstrip('/')}/"
        )
        return sum(entry["Size"] for page in pages for entry in page.get("Contents", []))

    def list_directories(self, path: str = "", on_error=None) -> list[str]:
        """The folders directly under a path. One that cannot be listed has none; ``on_error``, when given, is
        called with its path and the exception."""
        try:
            dirs, _ = self.storage.listdir(path)
            return [f"{path}/{d}" if path else d for d in dirs]
        except Exception as e:
            logger.error("Failed to list directories in %s: %s", path, e)
            if on_error and not isinstance(e, FileNotFoundError):
                on_error(path, e)
            return []

    # ---- Presigned URLs (S3/MinIO only) -------------------------------------

    def get_presigned_url(
        self,
        path: str,
        expiration: int = 3600,
        method: str = "get_object",
    ) -> str | None:
        """Generate a presigned URL for download or upload."""
        if not self.is_s3:
            return None

        try:
            client = self.storage.connection.meta.client
            return client.generate_presigned_url(
                method,
                Params={"Bucket": self.storage.bucket_name, "Key": path},
                ExpiresIn=expiration,
            )
        except Exception as e:
            logger.error("Failed to generate presigned URL: %s", e)
            return None

    def get_upload_url(self, path: str, expiration: int = 3600) -> str | None:
        """
        Presigned PUT URL for a client outside the stack, such as a browser.

        Signed against ``MINIO_PUBLIC_ENDPOINT`` (see :meth:`_sign_public`).
        None when the backend is not S3.
        """
        return self._sign_public("put_object", path, expiration)

    def get_download_url(self, path: str, expiration: int) -> str | None:
        """
        Presigned GET URL for a client outside the stack: what the Download gate
        hands a caller it lets through (ADR 0057 §5).

        Signed against ``MINIO_PUBLIC_ENDPOINT`` (see :meth:`_sign_public`), so it
        works from wherever the caller is, and good for ``expiration`` seconds
        only. None when the backend is not S3.
        """
        return self._sign_public("get_object", path, expiration)

    def _sign_public(self, method: str, path: str, expiration: int) -> str | None:
        """A presigned URL for ``method`` on ``path``, usable outside the stack.

        Signed against ``MINIO_PUBLIC_ENDPOINT``, not the endpoint the app reaches
        MinIO by: the signature covers the Host header, and a URL signed for
        ``georiva-minio:9000`` cannot be used from anywhere else. Signing is
        offline, so MinIO is not contacted.
        """
        if not self.is_s3:
            return None

        import boto3
        from botocore.config import Config
        from django.conf import settings

        scheme = "https" if settings.MINIO_PUBLIC_ENDPOINT_USE_SSL else "http"
        client = boto3.client(
            "s3",
            endpoint_url=f"{scheme}://{settings.MINIO_PUBLIC_ENDPOINT}",
            aws_access_key_id=settings.AWS_ACCESS_KEY_ID,
            aws_secret_access_key=settings.AWS_SECRET_ACCESS_KEY,
            region_name=settings.AWS_S3_REGION_NAME,
            config=Config(
                signature_version=settings.AWS_S3_SIGNATURE_VERSION,
                s3={"addressing_style": settings.AWS_S3_ADDRESSING_STYLE},
            ),
        )
        return client.generate_presigned_url(
            method,
            Params={"Bucket": self.storage.bucket_name, "Key": path},
            ExpiresIn=expiration,
        )

    # ---- Intra-bucket operations --------------------------------------------

    def copy(self, src_path: str, dest_path: str) -> str:
        """Copy a file within this bucket."""
        if self.is_s3:
            try:
                self.storage.bucket.copy(
                    {"Bucket": self.storage.bucket_name, "Key": src_path},
                    dest_path,
                )
                return dest_path
            except Exception as e:
                logger.warning("S3 copy failed, falling back to read/write: %s", e)

        data = self.read_bytes(src_path)
        return self.save(dest_path, data)

    def move(self, src_path: str, dest_path: str) -> str:
        """Move a file within this bucket."""
        saved = self.copy(src_path, dest_path)
        self.delete(src_path)
        return saved


# =============================================================================
# Multi-Bucket Storage Manager
# =============================================================================


class StorageManager:
    """
    Central interface to all GeoRiva storage buckets.

    Usage:
        storage = StorageManager()

        # Access buckets
        storage.incoming.save("sat-imagery/ndvi/file.tif", data)
        storage.sources.list_files("weather-stations/synop/")

        # Cross-bucket operations
        storage.archive_and_process(
            source=storage.incoming,
            path="sat-imagery/ndvi/raw.tif",
        )
    """

    def __init__(self):
        self._buckets: dict[str, Bucket] = {}

    def _get_bucket(self, bucket_type: str) -> Bucket:
        """Get or create a Bucket handle."""
        if bucket_type not in self._buckets:
            storage_name = f"georiva-{bucket_type}"
            self._buckets[bucket_type] = Bucket(bucket_type, storage_name)
        return self._buckets[bucket_type]

    def forget_buckets(self) -> None:
        """Drop every Bucket handle, so the next use resolves its backend from ``STORAGES`` again.

        A handle keeps the backend it first resolved; only a process that changes
        ``STORAGES`` after startup (the test runner does) needs this.
        """
        self._buckets.clear()

    # ---- Named bucket accessors ---------------------------------------------

    @property
    def incoming(self) -> Bucket:
        """User-uploaded raw data."""
        return self._get_bucket(BucketType.INCOMING)

    @property
    def sources(self) -> Bucket:
        """Plugin-collected data."""
        return self._get_bucket(BucketType.SOURCES)

    @property
    def archive(self) -> Bucket:
        """Long-term raw data preservation."""
        return self._get_bucket(BucketType.ARCHIVE)

    @property
    def assets(self) -> Bucket:
        """Final processed datasets."""
        return self._get_bucket(BucketType.ASSETS)

    @property
    def zarr(self) -> Bucket:
        """Zarr analysis-ready store bucket (derived cache of COG assets)."""
        return self._get_bucket(BucketType.ZARR)

    @property
    def publications(self) -> Bucket:
        """Data re-exported in a foreign reader's own format.

        Everything on the other buckets is written for GeoRiva to read back;
        this one holds bytes laid out for something else entirely — a point
        forecast transposed out of per-timestep COGs, say, for a service that
        knows nothing about STAC. Keys stay org-first
        (``{org}/{publication-slug}/…``) so a reader can be pointed at one
        organisation's prefix and be unable to see another's.

        Written through ``core.publishing.PublicationSink``, which is where the
        rule that completion markers go last lives.
        """
        return self._get_bucket(BucketType.PUBLICATIONS)

    @property
    def quarantine(self) -> Bucket:
        """Deliveries refused out of ``incoming`` (ADR 0034), under the key they arrived with.

        Nothing reads from here except a Retry, and no sweep or notification covers it, so a
        rejected file stays rejected until someone sends it back. Files expire after 30 days.
        """
        return self._get_bucket(BucketType.QUARANTINE)

    @property
    def previews(self) -> Bucket:
        """A derived product's previews (ADR 0066 §25): one unit's result drawn for the admin's map,
        and what it says. No Item points here; every object expires a day after it is written."""
        return self._get_bucket(BucketType.PREVIEWS)

    def get_zarr_fs(self):
        """
        Return a configured fsspec filesystem for direct Zarr I/O.

        ZarrWriter uses this to build a zarr.storage.FsspecStore that
        bypasses Django's storage layer (required for zarr v3 chunked writes).

        It keeps no folder listings: fsspec hands every caller in a process the same
        instance, and a kept listing never expires, so an object written after a
        folder was listed would stay "missing" until the worker restarts.
        """
        if settings.GEORIVA_STORAGE_BACKEND == "local":
            import fsspec

            return fsspec.filesystem("file")
        import s3fs

        return s3fs.S3FileSystem(
            key=settings.AWS_ACCESS_KEY_ID,
            secret=settings.AWS_SECRET_ACCESS_KEY,
            endpoint_url=settings.AWS_S3_ENDPOINT_URL,
            use_ssl=getattr(settings, "MINIO_PUBLIC_ENDPOINT_USE_SSL", False),
            client_kwargs={"endpoint_url": settings.AWS_S3_ENDPOINT_URL},
            use_listings_cache=False,
        )

    def bucket(self, bucket_type: str) -> Bucket:
        """Get a bucket by type string."""
        if bucket_type not in BucketType.ALL:
            raise ValueError(f"Unknown bucket type: {bucket_type!r}. Valid types: {BucketType.ALL}")
        return self._get_bucket(bucket_type)

    # ---- Cross-bucket operations --------------------------------------------

    def transfer(
        self,
        source: Bucket,
        dest: Bucket,
        src_path: str,
        dest_path: str | None = None,
        *,
        version: str | None = None,
    ) -> str:
        """
        Copy a file between buckets.

        Uses S3 server-side copy when both buckets are S3-backed.

        Args:
            source: Source bucket.
            dest: Destination bucket.
            src_path: Path in source bucket.
            dest_path: Path in dest bucket (defaults to src_path).
            version: Copy this write (``Bucket.version_of``) and no other: on S3 the copy
                fails when it is gone. Locally, whatever is there.

        Returns:
            The path in the destination bucket.
        """
        dest_path = dest_path or src_path
        at = source._at_version(version) if version and source.is_s3 else {}

        if source.is_s3 and dest.is_s3:
            try:
                client = source.storage.connection.meta.client
                copy_source = {"Bucket": source.storage.bucket_name, "Key": src_path}
                if "VersionId" in at:
                    copy_source["VersionId"] = at["VersionId"]
                conditions = {"CopySourceIfMatch": at["IfMatch"]} if "IfMatch" in at else {}
                client.copy_object(Bucket=dest.storage.bucket_name, Key=dest_path, CopySource=copy_source, **conditions)
                logger.info(
                    "S3 copy: %s/%s → %s/%s",
                    source.bucket_name,
                    src_path,
                    dest.bucket_name,
                    dest_path,
                )
                return dest_path
            except Exception as e:
                code = (getattr(e, "response", None) or {}).get("Error", {}).get("Code")
                if at and code in _WRITE_GONE_CODES:
                    raise
                logger.warning("S3 cross-bucket copy failed, falling back: %s", e)

        # Fallback: read from source, write to dest
        if at:
            client = source.storage.connection.meta.client
            data = client.get_object(Bucket=source.storage.bucket_name, Key=src_path, **at)["Body"].read()
        else:
            data = source.read_bytes(src_path)
        saved = dest.save(dest_path, data)
        logger.info(
            "Copied: %s/%s → %s/%s",
            source.bucket_name,
            src_path,
            dest.bucket_name,
            saved,
        )
        return saved

    def move_between(
        self,
        source: Bucket,
        dest: Bucket,
        src_path: str,
        dest_path: str | None = None,
        *,
        version: str | None = None,
    ) -> str:
        """Copy one write between buckets, then delete it, and only it, from source.

        ``version`` names the write (``Bucket.version_of``); by default the one stored
        now. A newer write landing meanwhile was not copied, and stays.
        """
        version = version or source.version_of(src_path)
        saved = self.transfer(source, dest, src_path, dest_path, version=version)
        if not source.delete_if_version(src_path, version):
            logger.info("Written again while it was moved, keeping the newer write: %s", src_path)
        return saved

    # ---- Pipeline helpers ---------------------------------------------------

    def archive_raw(self, source: Bucket, path: str) -> str:
        """
        Archive a raw file before processing.

        Preserves origin by naming the source bucket type — inserted *after* the
        org segment, so the archive obeys the same "org slug first" rule as
        every other bucket:
            georiva-archive/{org}/{incoming|sources}/{catalog}/{collection}/file.ext
        """
        org, _, remainder = path.partition("/")
        if not remainder:
            raise ValueError(f"Cannot archive '{path}': expected an org-prefixed path ({{org}}/{{catalog}}/…).")
        archive_path = f"{org}/{source.bucket_type}/{remainder}"
        return self.transfer(source, self.archive, path, archive_path)

    def ingest(
        self,
        source: Bucket,
        path: str,
        asset_path: str,
        processed_data: bytes,
        delete_source: bool = False,
    ) -> dict:
        """
        Full ingest pipeline: archive raw → save processed asset.

        Args:
            source: The bucket the raw file is in (incoming or sources).
            path: Path to the raw file in the source bucket.
            asset_path: Destination path in the assets bucket.
                        e.g. "kenya/sat-imagery/ndvi/temperature/2025/01/15/20250115T060000_temp.tif"
            processed_data: The processed bytes to save as an asset.
            delete_source: Whether to remove the raw file after archiving.

        Returns:
            Dict with archive_path and asset_path.
        """
        # 1. Archive the raw file
        archived = self.archive_raw(source, path)
        logger.info("Archived: %s/%s → archive/%s", source.bucket_type, path, archived)

        # 2. Save processed data to assets
        saved_asset = self.assets.save(asset_path, processed_data)
        logger.info("Asset saved: %s", saved_asset)

        # 3. Optionally clean up source
        if delete_source:
            source.delete(path)
            logger.info("Deleted source: %s/%s", source.bucket_type, path)

        return {
            "archive_path": archived,
            "asset_path": saved_asset,
            "source": f"{source.bucket_type}/{path}",
        }

    # ---- Asset path builder -------------------------------------------------

    @staticmethod
    def build_asset_path(
        org: str,
        catalog: str,
        collection: str,
        variable: str,
        timestamp: datetime,
        filename: str,
    ) -> str:
        """
        Build a time-partitioned asset path:
            {org}/{catalog}/{collection}/{variable}/{yyyy}/{mm}/{dd}/{filename}

        ``org`` is required and has no default — every caller must state which
        organisation's prefix it is writing under, and derive it server-side
        from ``catalog.organisation.slug``, never from client input.

        timestamp must be UTC-aware. Date components are extracted
        from UTC values to ensure consistent paths across timezones.
        """
        import pytz

        if not org:
            raise ValueError("org is required to build an asset path")
        if timestamp.tzinfo is None:
            raise ValueError(f"timestamp must be UTC-aware, got naive datetime: {timestamp}")
        ts = timestamp.astimezone(pytz.utc)
        return f"{org}/{catalog}/{collection}/{variable}/{ts.year}/{ts.month:02d}/{ts.day:02d}/{filename}"

    # ---- Bucket initialization (for Docker/startup) -------------------------

    def ensure_buckets(self) -> list[str]:
        """
        Ensure all required buckets exist.

        For S3/MinIO, creates buckets if missing.
        For local storage, creates directories.

        Returns:
            List of bucket names that were created.
        """
        created = []

        for bucket_type in BucketType.ALL:
            bucket = self._get_bucket(bucket_type)

            if bucket.is_s3:
                try:
                    client = bucket.storage.connection.meta.client
                    try:
                        client.head_bucket(Bucket=bucket.storage.bucket_name)
                    except client.exceptions.NoSuchBucket:
                        client.create_bucket(Bucket=bucket.storage.bucket_name)
                        created.append(bucket.storage.bucket_name)
                        logger.info("Created S3 bucket: %s", bucket.storage.bucket_name)
                except Exception as e:
                    # MinIO may raise differently than AWS
                    try:
                        client.create_bucket(Bucket=bucket.storage.bucket_name)
                        created.append(bucket.storage.bucket_name)
                    except Exception:
                        logger.debug("Bucket %s likely exists: %s", bucket.bucket_name, e)

            elif bucket.is_local:
                import os

                location = bucket.storage.location
                if not os.path.exists(location):
                    os.makedirs(location, exist_ok=True)
                    created.append(location)
                    logger.info("Created local directory: %s", location)

        return created


# =============================================================================
# Singleton
# =============================================================================

storage = StorageManager()
