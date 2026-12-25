"""The assets bucket's anonymous-read policy, generated from Download access (ADR 0057 §6).

Files stay where they are; restriction is made real by the policy. The
``georiva-assets`` bucket lets anyone read, except under the key prefix of every
Restricted collection and variable, so a restricted file's old direct URL stops
working and the Download gate's presigned redirect is the only way to it. A
bucket policy binds anonymous readers only: a signed request, the gate's
presigned URL included, is answered by the signer's own permissions.

What is denied:

- an inactive catalog, whole and in one prefix however many collections it
  holds: ``{org}/{catalog}/``;
- under any other catalog, a collection whose effective setting is Restricted,
  or which is not ``public`` (#1038) or not active:
  ``{org}/{catalog}/{collection}/``;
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
one before it in place. Whoever puts it holds one instance-wide lock from reading
the settings until the put has ended (:func:`apply_assets_policy`), so a slow
writer never lands an older policy over a newer one.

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
from dataclasses import dataclass

import boto3
from botocore.config import Config
from django.conf import settings
from django.core.exceptions import ValidationError
from django.db import connection, transaction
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


def catalog_prefix(catalog) -> str:
    """The key prefix holding ``catalog``'s files, every collection's."""
    return f"{catalog.storage_prefix}/"


def collection_prefix(collection) -> str:
    """The key prefix holding ``collection``'s files: ``{catalog prefix}{collection}/``."""
    return f"{catalog_prefix(collection.catalog)}{collection.slug}/"


def variable_prefix(variable) -> str:
    """The key prefix holding ``variable``'s files: ``{collection prefix}{variable}/``."""
    return f"{collection_prefix(variable.collection)}{variable.slug}/"


def restricted_prefixes(pending=None, *, organisation=None) -> list[str]:
    """Every key prefix the assets bucket denies, sorted: all organisations', or only ``organisation``'s.

    The prefix of every inactive catalog that has collections, then of every
    other collection :func:`~georiva.downloads.access.collection_is_denied` names
    (Restricted, not ``public``, or inactive), and under any other collection the prefix of every variable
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
        for c in Catalog.objects.select_related("organisation").only(
            "slug", "is_active", "download_access", "organisation__slug"
        )
    }
    collections = {
        c.pk: c
        for c in Collection.objects.only(
            "catalog_id", "slug", "is_active", "visibility", "download_access", "harvested_by_id"
        )
    }
    variables = {
        v.pk: v for v in Variable.objects.only("collection_id", "slug", "download_access", "transform_type", "sources")
    }

    if organisation is not None:
        catalogs = {pk: catalog for pk, catalog in catalogs.items() if catalog.organisation_id == organisation.pk}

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
        if not collection.catalog.is_active:
            prefixes.add(catalog_prefix(collection.catalog))
        elif collection_is_denied(collection):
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


def _listed(value) -> list:
    """A policy field that may hold one value or several, as a list."""
    return value if isinstance(value, list) else [value]


def denied_by(document: str, bucket_name: str | None = None) -> list[str]:
    """The key prefixes ``document`` denies to every anonymous read, sorted.

    Read from any bucket policy, ours or not, so a denial counts only when it is
    whole: of everyone, of reading, without conditions, of all keys under a prefix.
    """
    arn = f"arn:aws:s3:::{bucket_name or assets_bucket_name()}/"
    prefixes = set()
    for statement in _listed(json.loads(document)["Statement"]):
        principal = statement.get("Principal")
        if isinstance(principal, dict):
            # As MinIO writes "*" back.
            principal = principal.get("AWS")
        if (
            statement.get("Effect") == "Deny"
            and "*" in _listed(principal)
            and {"s3:GetObject", "s3:*", "*"} & set(_listed(statement.get("Action")))
            and not statement.get("Condition")
        ):
            prefixes.update(
                resource.removeprefix(arn).removesuffix("*")
                for resource in _listed(statement.get("Resource"))
                if resource.startswith(arn) and resource.endswith("*")
            )
    return sorted(prefixes)


def fits(document: str) -> bool:
    return len(document.encode()) <= max_policy_bytes()


TOO_LARGE_MESSAGE = _(
    "This would make the storage access policy too large to apply (%(size)s bytes; the limit is %(limit)s), "
    "because it lists every private, inactive or restricted collection and every restricted variable. Restrict whole "
    "collections rather than single variables."
)

STATE_CHANGE_TOO_LARGE_MESSAGE = _(
    "Making this %(kind)s %(state)s would make the storage access policy too large to apply (%(size)s bytes; the "
    "limit is %(limit)s), because it lists every private, inactive or restricted collection and every restricted "
    "variable. Restrict whole collections rather than single variables to make room."
)


@dataclass(frozen=True)
class StateChange:
    """What a save makes of a node by a field other than its Download access, for a refusal to name."""

    field: str
    kind: str
    state: str


def refuse_if_too_large(before: list[str], after: list[str], state_change: StateChange | None = None) -> None:
    """Raise ``ValidationError`` when a change from ``before`` to ``after`` prefixes
    would push the policy past its ceiling.

    Only a change that grows the policy is refused: one already over the ceiling
    may still shrink it. The refusal is on ``download_access``, or on the field
    of ``state_change`` when that is what the change is.
    """
    document = policy_document(after)
    if fits(document) or len(document) <= len(policy_document(before)):
        return
    sizes = {"limit": max_policy_bytes(), "size": len(document)}
    if state_change:
        message = STATE_CHANGE_TOO_LARGE_MESSAGE % {**sizes, "kind": state_change.kind, "state": state_change.state}
        raise ValidationError({state_change.field: message})
    raise ValidationError({"download_access": TOO_LARGE_MESSAGE % sizes})


def _state_change(node) -> StateChange | None:
    """What an existing catalog's or collection's save makes of it: inactive, active
    again (which lists an inactive catalog's collections one by one), ``private`` or
    ``internal``; else ``None``.

    One being created is not told: whatever made it may have no such field to hear
    the refusal on.
    """
    if isinstance(node, Variable) or node.pk is None or node._state.adding:
        return None
    stored = type(node).objects.filter(pk=node.pk).first()
    if stored is None:
        return None
    kind = node._meta.verbose_name
    if stored.is_active != node.is_active:
        return StateChange("is_active", kind, _("active") if node.is_active else _("inactive"))
    if (
        isinstance(node, Collection)
        and stored.visibility != node.visibility
        and node.visibility != Collection.Visibility.PUBLIC
    ):
        return StateChange("visibility", kind, node.get_visibility_display().lower())
    return None


#: The fields whose change can move a denied prefix, per node.
PREFIX_FIELDS = {
    Catalog: ("download_access", "is_active", "slug", "organisation_id"),
    Collection: ("download_access", "is_active", "visibility", "slug", "catalog_id"),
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


def measure_together(nodes) -> bool:
    """Whether saving ``nodes`` together, as they stand, moves a denied prefix;
    raises ``ValidationError`` when it would push the policy past its ceiling.

    Measured as one change: each node may fit alone and not with the others, or
    the other way round, when opening a collection alone would list each of its
    Restricted variables. What a change of several nodes asks before it saves any
    of them, and again as it does (``signals.saved_together``).
    """
    before, after = restricted_prefixes(), restricted_prefixes(nodes)
    refuse_if_too_large(before, after)
    return before != after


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
    refuse_if_too_large(before, after, _state_change(node))
    return True


# =============================================================================
# Applying it
# =============================================================================


def s3_client():
    # Bounded, because the put is made holding the lock every other writer waits on.
    return boto3.client(
        "s3",
        endpoint_url=settings.AWS_S3_ENDPOINT_URL,
        aws_access_key_id=settings.AWS_ACCESS_KEY_ID,
        aws_secret_access_key=settings.AWS_SECRET_ACCESS_KEY,
        region_name=settings.AWS_S3_REGION_NAME,
        config=Config(connect_timeout=5, read_timeout=20, retries={"total_max_attempts": 2, "mode": "standard"}),
    )


def prefixes_denied_in_storage() -> list[str]:
    """The key prefixes the policy on the assets bucket denies now, asked of storage.

    Empty when that cannot be told: a prefix is called denied only if storage said so.
    """
    try:
        return denied_by(s3_client().get_bucket_policy(Bucket=assets_bucket_name())["Policy"])
    except Exception as e:
        logger.warning("Assets bucket policy could not be read, so nothing is taken as denied: %s", e)
        return []


class PolicyTooLarge(Exception):
    """The generated policy is over the ceiling, so it was not applied."""


def _wait_for_other_writers() -> None:
    """Hold the one lock on the policy until the transaction ends.

    A lock of the transaction, not one that expires: a put that outlasted an
    expiring lock would land over the next writer's. A process that dies gives it
    up with its connection.
    """
    with connection.cursor() as cursor:
        cursor.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", ["assets-bucket-policy"])


def apply_assets_policy(bucket_name: str | None = None) -> list[str]:
    """Put the generated policy on the assets bucket, whole; return the prefixes it denies.

    One writer at a time across the instance: the lock is held from before the
    settings are read until the put has ended. Call it outside a transaction, or
    the lock is held until that one ends.

    Raises :class:`PolicyTooLarge` without putting anything when it does not
    fit: the policy before it stays, rather than one that denies only some.
    Applied or not, :class:`~georiva.downloads.models.AssetsPolicyState` says so,
    written under the same lock.
    """
    from .models import AssetsPolicyState

    bucket_name = bucket_name or assets_bucket_name()
    failure = None
    with transaction.atomic():
        _wait_for_other_writers()
        prefixes = restricted_prefixes()
        document = policy_document(prefixes, bucket_name)
        try:
            if not fits(document):
                raise PolicyTooLarge(f"{len(document)} bytes, over the {max_policy_bytes()} a bucket policy may hold")
            s3_client().put_bucket_policy(Bucket=bucket_name, Policy=document)
        except Exception as e:
            # Raised once the transaction has ended, so that what it records is kept.
            failure = e
            AssetsPolicyState.record_failure(e)
        else:
            AssetsPolicyState.record_applied(prefixes)
    if failure is not None:
        raise failure
    return prefixes
