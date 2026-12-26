"""What the Download gate records (ADR 0057 §5) and the grants it reads (§2)."""

from datetime import UTC, date, datetime, time, timedelta

from django.conf import settings
from django.db import connection, models, transaction
from django.utils import timezone
from django.utils.translation import gettext as _

from georiva.events.models import DomainEvent, OutcomeClass
from georiva.organisations.lookups import NOT_ORM_SCOPABLE

#: How long one row stands for a caller's requests for a file, from the first.
LOG_WINDOW = timedelta(hours=1)


class DownloadLogQuerySet(models.QuerySet):
    """Writing the log (:meth:`record`), and the questions the Download access page asks of it (ADR 0057 §9).

    Every filter reads the row's own slugs, never its asset, so a row still
    answers after the asset, item or variable it names is deleted.
    """

    def record(self, asset, *, organisation, user=None, api_key=None):
        """Log one request the gate allowed, and return the row it is in.

        The first request by a caller for a file opens a row; those in the hour
        after it are counted on that row, because a tool reading a file in pieces
        asks several times (#1006). The hour is fixed, so a file in use all day
        still leaves a row for each hour it was asked for.
        """
        key = asset.location.key
        caller = _caller(user, api_key)
        with transaction.atomic():
            # Requests for one file arrive together, and before the first row is
            # written there is no row to lock: the lock is on what would name it.
            with connection.cursor() as cursor:
                cursor.execute(
                    "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
                    [f"download-log|{organisation.pk}|{caller}|{key}"],
                )
            now = timezone.now()
            row = self.filter(
                organisation=organisation, caller=caller, key=key, downloaded_at__gt=now - LOG_WINDOW
            ).first()
            if row is not None:
                row.request_count += 1
                row.last_requested_at = now
                row.save(update_fields=["request_count", "last_requested_at"])
                return row
            variable = asset.variable
            return self.create(
                organisation=organisation,
                user=user,
                api_key=api_key,
                caller=caller,
                asset=asset,
                catalog_slug=variable.collection.catalog.slug,
                collection_slug=variable.collection.slug,
                variable_slug=variable.slug,
                key=key,
            )

    def of_node(self, node):
        """Downloads of anything beneath ``node``: a catalog, collection or variable."""
        from .nodes import lineage

        catalog, *below = lineage(node)
        slugs = dict(zip(("collection_slug", "variable_slug"), (n.slug for n in below), strict=False))
        return self.filter(organisation_id=catalog.organisation_id, catalog_slug=catalog.slug, **slugs)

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


#: How ``DownloadLog.caller`` names a key's requests, before the key's pk, and everyone anonymous.
KEY_CALLER = "key:"
ANONYMOUS = "anonymous"


def _caller(user, api_key) -> str:
    """Who a row's requests are grouped by: a key, a person's browsers, or everyone anonymous."""
    if api_key is not None:
        return f"{KEY_CALLER}{api_key.pk}"
    if user is not None:
        return f"user:{user.pk}"
    return ANONYMOUS


#: How far back "recent downloads" look, on the detail pane.
RECENT_DAYS = 30


def recent_downloads(node, *, days=RECENT_DAYS) -> int:
    """How many downloads of anything beneath ``node`` the log holds from the last ``days`` days.

    Rows, not requests: a file read in pieces is one download.
    """
    return DownloadLog.objects.of_node(node).since(timezone.now() - timedelta(days=days)).count()


class DownloadLog(models.Model):
    """One caller's requests for one file within an hour: who, with which key, which file, when.

    Written by the gate, through :meth:`DownloadLogQuerySet.record`, only when it
    lets a caller through; a refusal writes nothing. ``downloaded_at`` is the first
    request, and ``request_count`` how many the row stands for: a tool may ask
    several times to read one file, so it is not a number of downloads.

    The asset is kept by reference *and* by its slugs and storage key, so the row
    still says what was taken after the asset, its item or its variable is
    deleted. For the same reason it carries its organisation itself rather than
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
    #: Whose requests this row counts. Kept beside ``user`` and ``api_key`` because
    #: deleting an account empties those, and its rows must not then pass for
    #: anonymous ones. Empty on rows written before requests were grouped.
    caller = models.CharField(max_length=40, blank=True, default="", editable=False)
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
    request_count = models.PositiveIntegerField(default=1)
    #: Empty until a second request joins the row.
    last_requested_at = models.DateTimeField(null=True, blank=True)

    objects = DownloadLogQuerySet.as_manager()

    class Meta:
        ordering = ["-downloaded_at"]
        indexes = [models.Index(fields=["organisation", "-downloaded_at"])]

    @property
    def who(self) -> str:
        """The user, or what became of them: a deleted account is not an anonymous caller."""
        if self.user is not None:
            return self.user.get_username()
        if not self.caller:
            return _("Anonymous or deleted account")
        return _("Anonymous") if self.caller == ANONYMOUS else _("Deleted account")

    @property
    def made_with(self) -> str:
        """The API key's name, or what stands in its place: a deleted key is not a browser."""
        if self.api_key is not None:
            return self.api_key.name
        if self.caller.startswith(KEY_CALLER):
            return _("Deleted key")
        # A key goes with its account, so a row that still has its user lost none.
        if not self.caller and self.user is None:
            return _("Browser or deleted key")
        return _("Browser")

    def __str__(self):
        return f"{self.who} took {self.key} at {self.downloaded_at:%Y-%m-%d %H:%M}"


class DataUserLink(models.Model):
    """That an organisation looks after this Data user (ADR 0057 §4).

    A data user is whoever holds an organisation's grants without belonging to
    it, so mostly they are found through those grants. This row is for the
    moment before the first grant, or after the last is revoked: it keeps the
    person on the organisation's Data users list. The account itself stays
    instance-wide; another organisation that grants to it reaches the same one.

    ``created_account`` says this organisation made the account and handed out
    its first password; only then may its admins set the password again. An
    organisation that merely added an existing account, or granted it something,
    may not: it could otherwise set a password it knows and sign in as someone
    another organisation looks after.
    """

    ORGANISATION_LOOKUP = "organisation"

    organisation = models.ForeignKey(
        "organisations.Organisation",
        on_delete=models.CASCADE,
        related_name="data_user_links",
    )
    user = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        on_delete=models.CASCADE,
        related_name="data_user_links",
    )
    created_account = models.BooleanField(default=False)
    added_by = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="+",
    )
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        constraints = [
            models.UniqueConstraint(fields=["organisation", "user"], name="data_user_link_once_per_organisation")
        ]

    def __str__(self):
        how = "created" if self.created_account else "added"
        return f"{self.user} {how} by {self.organisation}"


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


def end_of(day: date) -> datetime:
    """The first instant after ``day`` in the current time zone: the ``ends_at`` of a grant that lasts through it."""
    return timezone.make_aware(datetime.combine(day + timedelta(days=1), time.min)).astimezone(UTC)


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
        from .nodes import lineage

        reached = models.Q()
        for field, above in zip(("catalog", "collection", "variable"), lineage(node), strict=False):
            reached |= models.Q(**{field: above})
        return self.filter(reached)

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
            # An exact repeat grants nothing more and leaves access behind when
            # one copy is revoked. Empty dates count as equal here.
            models.UniqueConstraint(
                name="download_grant_not_repeated",
                fields=["user", "group", "catalog", "collection", "variable", "ends_at", "valid_from", "valid_until"],
                nulls_distinct=False,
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
    def last_day(self) -> date | None:
        """The last day it holds, as the admin typed it, for a page to show.

        ``ends_at`` is the first instant it no longer holds, so its own date is a
        day late. ``None`` when it has no end, and when the end falls within a day
        of the reader's time zone: show the instant then, with its zone.
        """
        if self.ends_at is None:
            return None
        day = timezone.localtime(self.ends_at).date() - timedelta(days=1)
        return day if end_of(day) == self.ends_at else None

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


class AssetsPolicyState(models.Model):
    """What the assets bucket policy denied when it was last put, and since when it cannot be (ADR 0057 §6).

    One row for the instance. Written only while holding the policy's lock
    (``bucket_policy.apply_assets_policy``); read through
    ``georiva.downloads.applied_policy``, which says what is not applied yet.
    """

    #: Holds every organisation's prefixes, so no scoped surface may show it: ``applied_policy`` narrows it.
    ORGANISATION_LOOKUP = NOT_ORM_SCOPABLE
    THE_ROW = 1

    applied_prefixes = models.JSONField(default=list)
    #: Empty until a put has succeeded; ``applied_prefixes`` says nothing before that.
    applied_at = models.DateTimeField(null=True, blank=True)
    failing_since = models.DateTimeField(null=True, blank=True, help_text="Empty when the last attempt succeeded.")
    error = models.TextField(blank=True, default="")

    @classmethod
    def current(cls) -> "AssetsPolicyState":
        """The row, or an unsaved one where putting the policy was never tried."""
        return cls.objects.filter(pk=cls.THE_ROW).first() or cls(pk=cls.THE_ROW)

    @classmethod
    def record_applied(cls, prefixes: list[str]) -> None:
        cls.objects.update_or_create(
            pk=cls.THE_ROW,
            defaults={
                "applied_prefixes": prefixes,
                "applied_at": timezone.now(),
                "failing_since": None,
                "error": "",
            },
        )

    @classmethod
    def record_failure(cls, error: Exception) -> None:
        """Note a failed attempt; a run of them keeps the time of its first."""
        state = cls.current()
        state.failing_since = state.failing_since or timezone.now()
        state.error = str(error)
        state.save()


class AssetsPolicyNotApplied(DomainEvent):
    """Storage could not be given the policy that blocks restricted files (ADR 0057 §6).

    Recorded once per organisation and spell of failures, for each organisation
    with a restriction not applied yet; with none, once for the instance.
    """

    label = "Download access not applied in storage"

    prefixes = models.JSONField(help_text="The storage prefixes to be denied and not denied yet.")
    error = models.TextField()

    @property
    def outcome_class(self):
        return OutcomeClass.FAILED

    def subject_url(self):
        from django.urls import reverse

        return reverse("data_access")

    def summary(self):
        if not self.prefixes:
            return f"The storage access policy could not be applied: {self.error}"
        return f"Files under {', '.join(self.prefixes)} can still be opened by direct address: {self.error}"
