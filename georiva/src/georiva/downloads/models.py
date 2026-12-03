"""What the Download gate records (ADR 0057 §5)."""

from django.conf import settings
from django.db import models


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

    class Meta:
        ordering = ["-downloaded_at"]
        indexes = [models.Index(fields=["organisation", "-downloaded_at"])]

    def __str__(self):
        who = self.user or "anonymous"
        return f"{who} took {self.key} at {self.downloaded_at:%Y-%m-%d %H:%M}"
