"""What the Download gate records (ADR 0057 §5) and the grants it reads (§2)."""

from datetime import timedelta

from django.conf import settings
from django.db import models
from django.utils import timezone


class DownloadLogQuerySet(models.QuerySet):
    """The questions the Data access page asks of the log (ADR 0057 §9).

    Every filter reads the row's own slugs, never its asset, so a row still
    answers after the asset, item or variable it names is deleted.
    """

    def of_node(self, node):
        """Downloads of anything beneath ``node``: a catalog, collection or variable."""
        from georiva.core.models import Catalog, Collection, Variable

        if isinstance(node, Variable):
            collection = node.collection
            return self.filter(
                organisation_id=collection.catalog.organisation_id,
                catalog_slug=collection.catalog.slug,
                collection_slug=collection.slug,
                variable_slug=node.slug,
            )
        if isinstance(node, Collection):
            return self.filter(
                organisation_id=node.catalog.organisation_id,
                catalog_slug=node.catalog.slug,
                collection_slug=node.slug,
            )
        if isinstance(node, Catalog):
            return self.filter(organisation_id=node.organisation_id, catalog_slug=node.slug)
        raise TypeError(f"Downloads are of a catalog, collection or variable, not {type(node).__name__}")

    def in_collection(self, catalog_slug, collection_slug):
        return self.filter(catalog_slug=catalog_slug, collection_slug=collection_slug)

    def since(self, when):
        return self.filter(downloaded_at__gte=when)

    def on_or_after(self, day):
        """Downloads on ``day`` (a date, in the site's time zone) or later."""
        return self.filter(downloaded_at__date__gte=day)

    def on_or_before(self, day):
        """Downloads on ``day`` (a date, in the site's time zone) or earlier."""
        return self.filter(downloaded_at__date__lte=day)


#: How far back "recent downloads" look, on the detail pane and the Access tab.
RECENT_DAYS = 30


def recent_downloads(node, *, days=RECENT_DAYS) -> int:
    """How many downloads of anything beneath ``node`` the log holds from the last ``days`` days."""
    return DownloadLog.objects.of_node(node).since(timezone.now() - timedelta(days=days)).count()


class DownloadLog(models.Model):
    """One download the gate allowed: who, with which key, which file, when.

    Written by the gate only when it lets a caller through; a refusal writes
    nothing. The asset is kept by reference *and* by its slugs and storage key, so
    the row still says what was taken after the asset, its item or its variable
    is deleted. For the same reason it carries its organisation itself rather than
    reaching it through the asset.
    """

    ORGANISATION_LOOKUP = "organisation"

    organisation = models.ForeignKey(
        "organisations.Organisation",
        on_delete=models.CASCADE,
        related_name="download_logs",
    )
    #: Empty for an anonymous download of an Open asset.
    user = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="download_logs",
    )
    #: The key the download was made with; empty for a browser session.
    api_key = models.ForeignKey(
        "accounts.ApiKey",
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="download_logs",
    )
    asset = models.ForeignKey(
        "georivacore.Asset",
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="download_logs",
    )
    catalog_slug = models.SlugField(max_length=100)
    collection_slug = models.SlugField(max_length=100)
    variable_slug = models.SlugField(max_length=100)
    key = models.CharField(max_length=500, help_text="The asset's key in the assets bucket.")
    downloaded_at = models.DateTimeField(auto_now_add=True, db_index=True)

    objects = DownloadLogQuerySet.as_manager()

    class Meta:
        ordering = ["-downloaded_at"]
        indexes = [models.Index(fields=["organisation", "-downloaded_at"])]

    def __str__(self):
        who = self.user or "anonymous"
        return f"{who} took {self.key} at {self.downloaded_at:%Y-%m-%d %H:%M}"


class CreatedDataUser(models.Model):
    """That an organisation created this Data user's account (ADR 0057 §4).

    A data user is whoever holds an organisation's grants without belonging to
    it, so mostly they are found through those grants. This row is for the
    moment before the first grant, or after the last is revoked: it keeps the
    person on the organisation's Data users list, and lets its admins reset the
    password they handed out. The account itself stays instance-wide; another
    organisation that grants to it reaches the same account.
    """

    ORGANISATION_LOOKUP = "organisation"

    organisation = models.ForeignKey(
        "organisations.Organisation",
        on_delete=models.CASCADE,
        related_name="created_data_users",
    )
    user = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        on_delete=models.CASCADE,
        related_name="created_as_data_user",
    )
    created_by = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="data_users_created",
    )
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        constraints = [
            models.UniqueConstraint(fields=["organisation", "user"], name="created_data_user_once_per_organisation")
        ]

    def __str__(self):
        return f"{self.user} created by {self.organisation}"


class AccessGroup(models.Model):
    """A named set of people an organisation grants to as one (ADR 0057 §2).

    Whoever is in the group holds every grant made to it, so adding or removing
    someone changes their access everywhere the group is granted, on their next
    request. Deleting the group ends its grants. Owned by one organisation, and
    granted only that organisation's data. Unrelated to Wagtail's and Django's
    permission groups, which govern what admins may do.
    """

    ORGANISATION_LOOKUP = "organisation"

    organisation = models.ForeignKey(
        "organisations.Organisation",
        on_delete=models.CASCADE,
        related_name="access_groups",
    )
    name = models.CharField(max_length=150)
    members = models.ManyToManyField(
        settings.AUTH_USER_MODEL,
        through="AccessGroupMembership",
        through_fields=("group", "user"),
        related_name="access_groups",
        blank=True,
    )
    created_by = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="access_groups_created",
    )
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ["name"]
        constraints = [
            models.UniqueConstraint(fields=["organisation", "name"], name="access_group_name_once_per_organisation")
        ]

    def __str__(self):
        return self.name


class AccessGroupMembership(models.Model):
    """That one person is in one Access group."""

    ORGANISATION_LOOKUP = "group__organisation"

    group = models.ForeignKey(AccessGroup, on_delete=models.CASCADE, related_name="memberships")
    user = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        on_delete=models.CASCADE,
        related_name="access_group_memberships",
    )
    added_by = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="access_group_members_added",
    )
    added_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        constraints = [models.UniqueConstraint(fields=["group", "user"], name="access_group_member_once")]

    def __str__(self):
        return f"{self.user} in {self.group}"


class DownloadGrantQuerySet(models.QuerySet):
    """The questions asked of grants, so no caller spells the filters itself.

    Two halves later surfaces read: :meth:`held_by` (the grants a person holds:
    their ``/account/`` page) and :meth:`reaching` (the grants that reach a node:
    the admin's Datasets tree). The gate and visibility combine them with
    :meth:`live`.
    """

    def live(self, at=None):
        """Grants not past their end: no end date, or one still ahead."""
        at = at or timezone.now()
        return self.filter(models.Q(ends_at__isnull=True) | models.Q(ends_at__gt=at))

    def held_by(self, user):
        """Grants ``user`` holds: made to them, or to an Access group they are in.

        The one place a person's grants are widened to their groups. A group's
        grant counts only on its own organisation's data; :meth:`DownloadGrant.save`
        refuses any other, and the filter says so again.
        """
        if user is None or not user.is_authenticated or not user.is_active:
            return self.none()
        return self.granted_to(user)

    def granted_to(self, user):
        """Grants made to ``user`` or to an Access group they are in, whether or not they may use them now.

        What the admin lists against a person; :meth:`held_by` is what the gate asks.
        """
        return self.filter(
            models.Q(user=user) | models.Q(group__memberships__user=user, group__organisation=models.F("organisation"))
        )

    def reaching(self, node):
        """Grants that reach ``node``: made on it or on a node above it."""
        from georiva.core.models import Catalog, Collection, Variable

        if isinstance(node, Variable):
            collection = node.collection
            return self.filter(
                models.Q(variable=node) | models.Q(collection=collection) | models.Q(catalog_id=collection.catalog_id)
            )
        if isinstance(node, Collection):
            return self.filter(models.Q(collection=node) | models.Q(catalog_id=node.catalog_id))
        if isinstance(node, Catalog):
            return self.filter(catalog=node)
        raise TypeError(f"A grant names a catalog, collection or variable, not {type(node).__name__}")

    def covering(self, valid_time):
        """Grants whose valid-time window, if they have one, contains ``valid_time``."""
        return self.filter(
            models.Q(valid_from__isnull=True) | models.Q(valid_from__lte=valid_time),
            models.Q(valid_until__isnull=True) | models.Q(valid_until__gte=valid_time),
        )

    def collections(self):
        """Every collection these grants reach anything in, as a queryset.

        A grant on a catalog reaches all its collections, present and future; one
        on a collection, that collection; one on a variable, the collection it
        sits in.
        """
        from georiva.core.models import Collection

        return Collection.objects.filter(
            models.Q(catalog_id__in=self.filter(catalog__isnull=False).values("catalog_id"))
            | models.Q(pk__in=self.filter(collection__isnull=False).values("collection_id"))
            | models.Q(pk__in=self.filter(variable__isnull=False).values("variable__collection_id"))
        )


class DownloadGrant(models.Model):
    """Permission for one person to take what is restricted beneath one node (ADR 0057 §2).

    Names exactly one catalog, collection or variable and covers everything
    restricted beneath it, including what is added later: it is resolved at
    request time and never copied down. Optional: an end (``ends_at``) and a
    window of valid times (``valid_from`` / ``valid_until``, both inclusive) the
    item must fall in. Holding one also lets its holder see the ``private``
    collection it reaches (ADR 0057 §3).

    Org-owned through the node it names. ``organisation`` is that node's, copied
    on every save so the tenancy dispatcher scopes grants with one ORM path; it
    is never set by hand.

    The grantee is exactly one of a user or an Access group of the same
    organisation. Deleting the group deletes its grants.
    """

    ORGANISATION_LOOKUP = "organisation"

    organisation = models.ForeignKey(
        "organisations.Organisation",
        on_delete=models.CASCADE,
        related_name="download_grants",
        editable=False,
    )
    catalog = models.ForeignKey(
        "georivacore.Catalog", on_delete=models.CASCADE, null=True, blank=True, related_name="download_grants"
    )
    collection = models.ForeignKey(
        "georivacore.Collection", on_delete=models.CASCADE, null=True, blank=True, related_name="download_grants"
    )
    variable = models.ForeignKey(
        "georivacore.Variable", on_delete=models.CASCADE, null=True, blank=True, related_name="download_grants"
    )
    user = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        on_delete=models.CASCADE,
        null=True,
        blank=True,
        related_name="download_grants",
    )
    group = models.ForeignKey(
        AccessGroup,
        on_delete=models.CASCADE,
        null=True,
        blank=True,
        related_name="grants",
    )
    ends_at = models.DateTimeField(null=True, blank=True, help_text="Empty: the grant does not end.")
    valid_from = models.DateTimeField(null=True, blank=True, help_text="Earliest valid time it covers.")
    valid_until = models.DateTimeField(null=True, blank=True, help_text="Latest valid time it covers.")
    created_by = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="download_grants_made",
    )
    created_at = models.DateTimeField(auto_now_add=True)

    objects = DownloadGrantQuerySet.as_manager()

    class Meta:
        ordering = ["-created_at"]
        constraints = [
            models.CheckConstraint(
                name="download_grant_names_one_node",
                condition=(
                    models.Q(catalog__isnull=False, collection__isnull=True, variable__isnull=True)
                    | models.Q(catalog__isnull=True, collection__isnull=False, variable__isnull=True)
                    | models.Q(catalog__isnull=True, collection__isnull=True, variable__isnull=False)
                ),
            ),
            models.CheckConstraint(
                name="download_grant_has_one_grantee",
                condition=(
                    models.Q(user__isnull=False, group__isnull=True) | models.Q(user__isnull=True, group__isnull=False)
                ),
            ),
            models.CheckConstraint(
                name="download_grant_window_in_order",
                condition=(
                    models.Q(valid_from__isnull=True)
                    | models.Q(valid_until__isnull=True)
                    | models.Q(valid_from__lte=models.F("valid_until"))
                ),
            ),
        ]

    @property
    def node(self):
        """The catalog, collection or variable it names."""
        return self.catalog or self.collection or self.variable

    @property
    def grantee(self):
        """The user or the Access group it is made to."""
        return self.user or self.group

    @property
    def grantee_name(self) -> str:
        """How a page names the grantee: a user's email (or username), a group's name."""
        if self.group_id:
            return self.group.name
        if self.user_id:
            return self.user.email or self.user.get_username()
        return ""

    def save(self, *args, **kwargs):
        node = self.node
        if node is None:
            raise ValueError("A download grant names a catalog, a collection or a variable.")
        from georiva.organisations.access import organisation_of

        self.organisation = organisation_of(node)
        if self.group is not None and self.group.organisation_id != self.organisation.pk:
            raise ValueError("An Access group is granted only its own organisation's data.")
        super().save(*args, **kwargs)

    def __str__(self):
        return f"{self.grantee_name} may download {self.node}"
