"""The assets bucket's anonymous-read policy, generated from Download access (ADR 0057 §6).

Files stay where they are; restriction is made real by the policy. The
``georiva-assets`` bucket lets anyone read, except under the key prefix of every
Restricted collection and variable, so a restricted file's old direct URL stops
working and the Download gate's presigned redirect is the only way to it. A
bucket policy binds anonymous readers only: a signed request, the gate's
presigned URL included, is answered by the signer's own permissions.

What is denied:

- a collection whose effective setting is Restricted, or which is not
  ``public`` (#1038): ``{org}/{catalog}/{collection}/``;
- a variable set Restricted under any other collection:
  ``{org}/{catalog}/{collection}/{variable}/``;
- under any other collection, a vector variable either of whose u and v is
  Restricted (ADR 0057 §1): ``{org}/{catalog}/{collection}/{variable}/``;
- an Open variable under a denied collection stays under the collection's
  deny, and is reached through the gate only.

Which collections and variables are denied is
:func:`georiva.downloads.access.collection_is_denied` and
:func:`georiva.downloads.access.is_gated`, the rule every link follows too, so
no link points at a key denied here.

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

import copy
import json
import logging

import boto3
from django.conf import settings
from django.core.exceptions import ValidationError
from django.utils.translation import gettext_lazy as _

from georiva.core.models import Catalog, Collection, Variable

logger = logging.getLogger(__name__)

#: MinIO's (and S3's) bucket policy size limit, in bytes, measured (see above).
DEFAULT_MAX_POLICY_BYTES = 20 * 1024


def max_policy_bytes() -> int:
    return getattr(settings, "GEORIVA_ASSETS_POLICY_MAX_BYTES", DEFAULT_MAX_POLICY_BYTES)


def assets_bucket_name() -> str:
    return settings.GEORIVA_BUCKETS["assets"]["name"]


# =============================================================================
# Prefixes
# =============================================================================


def collection_prefix(collection) -> str:
    """The key prefix holding ``collection``'s files, from ``Catalog.storage_prefix``."""
    return f"{collection.catalog.storage_prefix}/{collection.slug}/"


def variable_prefix(variable) -> str:
    """The key prefix holding ``variable``'s files: ``{collection prefix}{variable}/``."""
    return f"{collection_prefix(variable.collection)}{variable.slug}/"


def restricted_prefixes(pending=None) -> list[str]:
    """Every key prefix the assets bucket denies, across all organisations, sorted.

    The prefix of every collection
    :func:`~georiva.downloads.access.collection_is_denied` names (Restricted, or
    not ``public``), and under any other collection the prefix of every variable
    :func:`~georiva.downloads.access.is_gated` names: the rule every link follows
    too, so no link points into a denied prefix.

    ``pending`` is a catalog, collection or variable, or several, whose unsaved
    state counts in place of the stored one, so a change can be measured before
    it is written. The tree is loaded once and wired up in memory, so a pending
    node is the one every prefix and every inheritance is read from.
    """
    from .access import collection_is_denied, is_gated, vector_parts

    catalogs = {
        c.pk: c
        for c in Catalog.objects.select_related("organisation").only("slug", "download_access", "organisation__slug")
    }
    collections = {
        c.pk: c
        for c in Collection.objects.only("catalog_id", "slug", "visibility", "download_access", "harvested_by_id")
    }
    variables = {
        v.pk: v for v in Variable.objects.only("collection_id", "slug", "download_access", "transform_type", "sources")
    }

    if pending is None:
        pending = []
    elif isinstance(pending, Catalog | Collection | Variable):
        pending = [pending]
    for node in pending:
        # A copy, so wiring the tree up never rewires the caller's own instance.
        node = copy.copy(node)
        if isinstance(node, Catalog) and node.organisation_id is not None:
            catalogs[node.pk] = node
        elif isinstance(node, Collection):
            collections[node.pk] = node
        elif isinstance(node, Variable):
            variables[node.pk] = node

    for collection in list(collections.values()):
        if collection.catalog_id not in catalogs:
            del collections[collection.pk]
        else:
            collection.catalog = catalogs[collection.catalog_id]

    prefixes = set()
    for collection in collections.values():
        if collection_is_denied(collection):
            prefixes.add(collection_prefix(collection))

    for variable in variables.values():
        collection = collections.get(variable.collection_id)
        if collection is None or collection_is_denied(collection):
            continue
        variable.collection = collection
        parts = [variables.get(part.pk, part) for part in vector_parts(variable)]
        for part in parts:
            part.collection = collections.get(part.collection_id, collection)
        if is_gated(variable, parts):
            prefixes.add(variable_prefix(variable))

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
    "because it lists every private or restricted collection and every restricted variable. Restrict whole "
    "collections rather than single variables."
)

VISIBILITY_TOO_LARGE_MESSAGE = _(
    "Making this collection %(visibility)s would make the storage access policy too large to apply (%(size)s "
    "bytes; the limit is %(limit)s), because it lists every private or restricted collection and every restricted "
    "variable. Restrict whole collections rather than single variables to make room."
)


def refuse_if_too_large(before: list[str], after: list[str], made_visibility: str | None = None) -> None:
    """Raise ``ValidationError`` when a change from ``before`` to ``after`` prefixes
    would push the policy past its ceiling.

    Only a change that grows the policy is refused: one already over the ceiling
    may still shrink it. The refusal is on ``download_access``, or on
    ``visibility`` when the change is a collection being made
    ``made_visibility`` (its label: private, internal).
    """
    document = policy_document(after)
    if fits(document) or len(document) <= len(policy_document(before)):
        return
    sizes = {"limit": max_policy_bytes(), "size": len(document)}
    if made_visibility:
        message = VISIBILITY_TOO_LARGE_MESSAGE % {**sizes, "visibility": made_visibility}
        raise ValidationError({"visibility": message})
    raise ValidationError({"download_access": TOO_LARGE_MESSAGE % sizes})


def _made_not_public(node) -> str | None:
    """The visibility an existing collection's save changes it to, when that is
    ``private`` or ``internal``; else ``None``.

    A collection being created is not one: whatever made it may have no
    Visibility field to hear the refusal on, so it is refused as before.
    """
    if not isinstance(node, Collection) or node.visibility == Collection.Visibility.PUBLIC:
        return None
    if node.pk is None or node._state.adding:
        return None
    stored = Collection.objects.filter(pk=node.pk).values_list("visibility", flat=True).first()
    if stored is None or stored == node.visibility:
        return None
    return node.get_visibility_display().lower()


#: The fields whose change can move a denied prefix, per node.
PREFIX_FIELDS = {
    Catalog: ("download_access", "slug", "organisation_id"),
    Collection: ("download_access", "visibility", "slug", "catalog_id"),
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


def refuse_unless_they_fit(nodes) -> None:
    """Raise ``ValidationError`` when saving ``nodes`` together, as they stand,
    would push the policy past its ceiling.

    Measured as one change, because each node may fit alone and not with the
    others: what a change of several nodes asks before it saves any of them.
    """
    refuse_if_too_large(restricted_prefixes(), restricted_prefixes(nodes))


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
    refuse_if_too_large(before, after, _made_not_public(node))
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
