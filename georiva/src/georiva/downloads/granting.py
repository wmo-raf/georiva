"""Granting access and looking after Data users (ADR 0057 §2, §4).

What the Download access page does when an org admin grants, revokes or
creates a person, or resets a Data user's password. The views decide who may;
this module decides what happens, so another surface (a shell, a later API)
does the same.

A person is found by their exact email and nothing else (``accounts/emails.py``): an admin never browses
or searches another organisation's people. There is one account per person
across the instance, so a grant to someone who already has an account, whoever
created it, lands on that account.
"""

from __future__ import annotations

from dataclasses import dataclass

from django.contrib.auth import get_user_model
from django.core.exceptions import ValidationError
from django.db import models, transaction
from django.utils.translation import gettext as _

from .models import AccessGroup, AccessGroupMembership, DataUserLink, DownloadGrant


def people(organisation):
    """Everyone with something of ``organisation``'s to their name, its own members included.

    Everyone it has granted to, everyone in one of its Access groups, and everyone
    it created or added as a data user. What a member holds gives them nothing
    more, but it is there again the day their membership ends, so an admin must
    be able to see it and take it away.
    """
    return (
        get_user_model()
        .objects.filter(
            models.Q(download_grants__organisation=organisation)
            | models.Q(access_group_memberships__group__organisation=organisation)
            | models.Q(data_user_links__organisation=organisation)
        )
        .distinct()
        .order_by("email")
    )


def data_users(organisation):
    """The people ``organisation`` looks after without their belonging to it.

    :func:`people` less its own members and the instance admins (they need no
    grant). Someone who belongs to *another* organisation and holds this one's
    grant is listed: here they are a data user.
    """
    return people(organisation).exclude(organisation_memberships__organisation=organisation).exclude(is_superuser=True)


@dataclass(frozen=True)
class Waiting:
    """What a member holds here as a data user, which applies again once their membership ends."""

    #: Their live grants, their Access groups' included, as listings show them.
    grants: tuple = ()
    #: Their Access groups, with a grant or without: whatever one is granted later is theirs too.
    groups: tuple = ()

    def __bool__(self):
        return bool(self.grants or self.groups)


def waiting_behind_membership(organisation, user) -> Waiting:
    """What ending ``user``'s membership of ``organisation`` gives back to them; nothing for an instance admin,
    who downloads everything either way."""
    from .datasets import shown

    if user.is_superuser:
        return Waiting()
    return Waiting(
        grants=tuple(shown(DownloadGrant.objects.filter(organisation=organisation).granted_to(user).live().distinct())),
        groups=tuple(AccessGroup.objects.filter(organisation=organisation, memberships__user=user).order_by("name")),
    )


def _belongs_anywhere(user) -> bool:
    return user.is_superuser or user.is_staff or user.organisation_memberships.exists()


def looks_after(organisation, user) -> bool:
    """Whether ``organisation`` answers for ``user`` as a Data user (ADR 0057 §4).

    Only a data user, and only one this organisation answers for: it holds one of
    its grants, is in one of its Access groups, or was created or added here.
    Never anyone who belongs to an organisation (their own admins look after
    them) or the instance admin. Its admins may then group them and revoke their
    API keys; setting their password takes :func:`may_set_password`.
    """
    if _belongs_anywhere(user):
        return False
    return (
        DownloadGrant.objects.filter(organisation=organisation, user=user).exists()
        or AccessGroupMembership.objects.filter(group__organisation=organisation, user=user).exists()
        or DataUserLink.objects.filter(organisation=organisation, user=user).exists()
    )


def may_set_password(organisation, user) -> bool:
    """Whether ``organisation``'s admins may set ``user``'s password: only if it created the account.

    Looking after someone is not enough. Any organisation can grant to an
    existing account, and setting a password it knows would let it sign in as
    that person and take what other organisations granted them.
    """
    if _belongs_anywhere(user):
        return False
    return DataUserLink.objects.filter(organisation=organisation, user=user, created_account=True).exists()


def add_data_user(organisation, user, *, added_by=None) -> bool:
    """Put an existing account on ``organisation``'s Data users list; ``False`` if it was already there."""
    _, created = DataUserLink.objects.get_or_create(
        organisation=organisation, user=user, defaults={"added_by": added_by}
    )
    return created


def set_groups(organisation, user, groups, *, added_by=None):
    """Make ``user`` a member of exactly ``groups`` among ``organisation``'s Access groups.

    Groups of other organisations are untouched; from the person's next request
    they hold what the ticked groups are granted, and nothing of the others.
    """
    wanted = {group.pk for group in groups}
    current = AccessGroupMembership.objects.filter(group__organisation=organisation, user=user)
    current.exclude(group_id__in=wanted).delete()
    have = set(current.values_list("group_id", flat=True))
    for group in groups:
        if group.pk not in have:
            AccessGroupMembership.objects.create(group=group, user=user, added_by=added_by)


class RepeatedGrant(ValidationError):
    """The grantee already holds this exact grant (same node, end and window) on some of the nodes."""


@transaction.atomic
def grant(nodes, grantee, *, ends_at=None, valid_from=None, valid_until=None, created_by=None) -> list[DownloadGrant]:
    """One grant to ``grantee`` (a user or an Access group) on each of ``nodes``, all made or none.

    An exact repeat of a grant the grantee holds, same node, end and window, is
    refused with :class:`RepeatedGrant`, and then nothing is granted. One that
    differs in its end or its window is a second grant: two windows on one
    dataset are a real case.
    """
    to = {"group": grantee} if isinstance(grantee, AccessGroup) else {"user": grantee}
    limits = {"ends_at": ends_at, "valid_from": valid_from, "valid_until": valid_until}
    held = [
        node
        for node in nodes
        if DownloadGrant.objects.filter(**to, **limits, **{type(node).__name__.lower(): node}).exists()
    ]
    if held:
        name = grantee.name if isinstance(grantee, AccessGroup) else (grantee.email or grantee.get_username())
        raise RepeatedGrant(
            _("%(grantee)s already has this grant on %(nodes)s.")
            % {"grantee": name, "nodes": ", ".join(node.name for node in held)}
        )
    grants = []
    for node in nodes:
        field = type(node).__name__.lower()
        grants.append(DownloadGrant.objects.create(**to, **limits, created_by=created_by, **{field: node}))
    return grants
