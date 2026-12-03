"""The assets bucket's anonymous-read policy, generated from Download access (ADR 0057 §6).

Files stay where they are; restriction is made real by the policy. The
``georiva-assets`` bucket lets anyone read, except under the key prefix of every
Restricted collection and variable, so a restricted file's old direct URL stops
working and the Download gate's presigned redirect is the only way to it. A
bucket policy binds anonymous readers only: a signed request, the gate's
presigned URL included, is answered by the signer's own permissions.

What is denied:

- a collection whose effective setting is Restricted: ``{org}/{catalog}/{collection}/``;
- a variable set Restricted under an effectively Open collection:
  ``{org}/{catalog}/{collection}/{variable}/``;
- an Open variable under a Restricted collection stays under the collection's
  deny, and is reached through the gate only.

The policy is a whole document: it is regenerated from every organisation's
settings and put in one call, never patched, so a rewrite that fails leaves the
one before it in place.

**Size.** MinIO refuses a bucket policy over 20 KiB (``PolicyTooLarge``),
measured on this deployment's MinIO (silo RELEASE.2026-09-16): 20,480 bytes was
the largest document accepted, as on AWS S3. Written compactly, one prefix costs
its own length plus ~20 bytes, so the ceiling is about 230 collection prefixes
with typical slugs, and about 170 variable prefixes with long ones. A change that
would push the policy past it is refused (:func:`refuse_if_too_large`), and
restricting whole collections is the way back under it.
"""

from __future__ import annotations

import json
import logging

import boto3
from django.conf import settings
from django.core.exceptions import ValidationError
from django.utils.translation import gettext_lazy as _

from georiva.core.models import Catalog, Collection, DownloadAccess, Variable

logger = logging.getLogger(__name__)

RESTRICTED = DownloadAccess.RESTRICTED.value

#: MinIO's (and S3's) bucket policy size limit, in bytes, measured (see above).
DEFAULT_MAX_POLICY_BYTES = 20 * 1024


def max_policy_bytes() -> int:
    return getattr(settings, "GEORIVA_ASSETS_POLICY_MAX_BYTES", DEFAULT_MAX_POLICY_BYTES)


def assets_bucket_name() -> str:
    return settings.GEORIVA_BUCKETS["assets"]["name"]


# =============================================================================
# Prefixes
# =============================================================================


def _row(node, *fields):
    return tuple(getattr(node, field) for field in fields)


def restricted_prefixes(pending=None) -> list[str]:
    """Every key prefix the assets bucket denies, across all organisations, sorted.

    ``pending`` is a catalog, collection or variable whose unsaved state counts
    in place of its stored one, so a change can be measured before it is written.
    """
    catalogs = {
        pk: (org, slug, access)
        for pk, org, slug, access in Catalog.objects.values_list("pk", "organisation__slug", "slug", "download_access")
    }
    collections = {
        pk: (catalog_id, slug, access)
        for pk, catalog_id, slug, access in Collection.objects.values_list(
            "pk", "catalog_id", "slug", "download_access"
        )
    }
    variables = {
        pk: (collection_id, slug, access)
        for pk, collection_id, slug, access in Variable.objects.values_list(
            "pk", "collection_id", "slug", "download_access"
        )
    }

    if isinstance(pending, Catalog) and pending.organisation_id is not None:
        catalogs[pending.pk] = (pending.organisation.slug, pending.slug, pending.download_access)
    elif isinstance(pending, Collection):
        collections[pending.pk] = _row(pending, "catalog_id", "slug", "download_access")
    elif isinstance(pending, Variable):
        variables[pending.pk] = _row(pending, "collection_id", "slug", "download_access")

    prefixes = set()
    restricted_collections = set()
    collection_prefixes = {}
    for pk, (catalog_id, slug, access) in collections.items():
        if catalog_id not in catalogs:
            continue
        org, catalog_slug, catalog_access = catalogs[catalog_id]
        collection_prefixes[pk] = f"{org}/{catalog_slug}/{slug}/"
        if (access or catalog_access) == RESTRICTED:
            restricted_collections.add(pk)
            prefixes.add(collection_prefixes[pk])

    for collection_id, slug, access in variables.values():
        if access != RESTRICTED or collection_id not in collection_prefixes:
            continue
        if collection_id not in restricted_collections:
            prefixes.add(f"{collection_prefixes[collection_id]}{slug}/")

    return sorted(prefixes)


# =============================================================================
# The document
# =============================================================================


def policy_document(prefixes: list[str], bucket_name: str | None = None) -> str:
    """The assets bucket policy denying ``prefixes``, as the compact JSON S3 is sent."""
    bucket_name = bucket_name or assets_bucket_name()
    statements = [
        {
            "Sid": "PublicReadGetObject",
            "Effect": "Allow",
            "Principal": "*",
            "Action": ["s3:GetObject"],
            "Resource": [f"arn:aws:s3:::{bucket_name}/*"],
        }
    ]
    if prefixes:
        statements.append(
            {
                "Sid": "RestrictedDownloads",
                "Effect": "Deny",
                "Principal": "*",
                "Action": ["s3:GetObject"],
                "Resource": [f"arn:aws:s3:::{bucket_name}/{prefix}*" for prefix in prefixes],
            }
        )
    return json.dumps({"Version": "2012-10-17", "Statement": statements}, separators=(",", ":"))


def fits(document: str) -> bool:
    return len(document.encode()) <= max_policy_bytes()


TOO_LARGE_MESSAGE = _(
    "This would make the storage access policy too large to apply (%(size)s bytes; the limit is %(limit)s), "
    "because it lists every restricted collection and variable. Restrict whole collections rather than single "
    "variables."
)


def refuse_if_too_large(before: list[str], after: list[str]) -> None:
    """Raise ``ValidationError`` when a change from ``before`` to ``after`` prefixes
    would push the policy past its ceiling.

    Only a change that grows the policy is refused: one already over the ceiling
    may still shrink it.
    """
    document = policy_document(after)
    if fits(document) or len(document) <= len(policy_document(before)):
        return
    raise ValidationError({"download_access": TOO_LARGE_MESSAGE % {"limit": max_policy_bytes(), "size": len(document)}})


#: The fields whose change can move a denied prefix, per node.
PREFIX_FIELDS = {
    Catalog: ("download_access", "slug", "organisation_id"),
    Collection: ("download_access", "slug", "catalog_id"),
    Variable: ("download_access", "slug", "collection_id"),
}


def _may_move_a_prefix(node, update_fields=None) -> bool:
    """Cheaply, whether ``node``'s save could move a denied prefix at all."""
    fields = PREFIX_FIELDS[type(node)]
    if update_fields is not None:
        named = {field.removesuffix("_id") for field in update_fields}
        if not named & {field.removesuffix("_id") for field in fields}:
            return False
    if node.pk is None or node._state.adding:
        return True
    stored = type(node).objects.filter(pk=node.pk).values(*fields).first()
    return stored is None or any(stored[field] != getattr(node, field) for field in fields)


def measure_change(node, update_fields=None) -> bool:
    """Whether saving ``node`` as it stands moves a denied prefix; raises
    ``ValidationError`` when it would push the policy past its ceiling.

    What a model's ``clean()`` and the save signal both ask, so a form hears of
    the refusal before anything is written.
    """
    if not _may_move_a_prefix(node, update_fields):
        return False
    before, after = restricted_prefixes(), restricted_prefixes(node)
    if before == after:
        return False
    refuse_if_too_large(before, after)
    return True


# =============================================================================
# Applying it
# =============================================================================


def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=settings.AWS_S3_ENDPOINT_URL,
        aws_access_key_id=settings.AWS_ACCESS_KEY_ID,
        aws_secret_access_key=settings.AWS_SECRET_ACCESS_KEY,
        region_name=settings.AWS_S3_REGION_NAME,
    )


class PolicyTooLarge(Exception):
    """The generated policy is over the ceiling, so it was not applied."""


def apply_assets_policy(s3=None, bucket_name: str | None = None) -> list[str]:
    """Put the generated policy on the assets bucket, whole; return the prefixes it denies.

    Raises :class:`PolicyTooLarge` without putting anything when it does not
    fit: the policy before it stays, rather than one that denies only some.
    """
    bucket_name = bucket_name or assets_bucket_name()
    prefixes = restricted_prefixes()
    document = policy_document(prefixes, bucket_name)
    if not fits(document):
        raise PolicyTooLarge(f"{len(document)} bytes, over the {max_policy_bytes()} a bucket policy may hold")
    (s3 or s3_client()).put_bucket_policy(Bucket=bucket_name, Policy=document)
    return prefixes
