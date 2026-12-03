"""The Download access setting a catalog, collection or variable carries (ADR 0057 §1).

Only the vocabulary and the field live here. What a node's setting *is* — its own,
or the one it inherits — is answered by ``georiva.downloads.access`` and nowhere
else: every consumer asks that resolver and never reads these fields itself.
"""

from django.db import models
from django.utils.translation import gettext_lazy as _


class DownloadAccess(models.TextChoices):
    #: Anyone who can see the data may take its files, as GeoRiva always did.
    OPEN = "open", _("Open")
    #: Only members of the owning organisation (and, later, grant holders).
    RESTRICTED = "restricted", _("Restricted")


def download_access_field():
    """The nullable setting: empty means "inherit from the level above"."""
    return models.CharField(
        max_length=10,
        choices=DownloadAccess.choices,
        null=True,
        blank=True,
        default=None,
        help_text=_(
            "Who may download this data's files. Open: anyone who can see it. Restricted: members of this "
            "organisation only. Empty inherits from the level above; a catalog that says nothing is Open."
        ),
    )
