"""A Catalog's Settings tabs (ADR 0059), reached from its row's menu on the Catalogs index.

A Catalog has no page of its own, so a save returns to the index, at its row. The fields
the pipeline depends on — slug and file format — are on no tab: a slug is the
Catalog's storage prefix and the file format is how its files are read.
"""

from django import forms
from django.urls import reverse
from django.utils.translation import gettext_lazy as _

from georiva.core.boundaries import described
from georiva.core.models import Catalog
from georiva.organisations.access import get_org_object_or_404

from .catalog_tree import index_url
from .settings_tabs import OwnFieldsForm, SettingsArea, SettingsTab


def assets_stay_upstream(catalog) -> bool:
    """Whether none of the Catalog's files ever reach our storage.

    True of a harvested Catalog that materializes nothing (ADR 0042 §8): its
    assets point at the upstream, so there is no file here to clip or archive.
    """
    from georiva.harvest.models import HarvestFeed

    feed = HarvestFeed.objects.filter(catalog=catalog).first()
    return feed is not None and not feed.materializes


class DescribeTab(SettingsTab):
    slug = "describe"
    label = _("Describe")
    fields = ("name", "description", "provider", "provider_url", "license", "topics", "is_active")
    intro = _("How this catalog is named and described wherever it is listed, and who it is credited to.")
    widgets = {"topics": forms.CheckboxSelectMultiple}
    labels = {"provider_url": _("Provider URL"), "license": _("Licence"), "is_active": _("Active")}
    help_texts = {
        "provider": _("The institution that produces the data."),
        "is_active": _(
            "An inactive catalog is listed nowhere and none of its collections are served. Their files cannot be "
            "downloaded, not even from a link already given out."
        ),
    }


class _LocalFilesTab(SettingsTab):
    """A tab about the files a Catalog's feed brings into our storage."""

    @classmethod
    def applies_to(cls, catalog):
        return not assets_stay_upstream(catalog)


class ClippingForm(OwnFieldsForm):
    def clean(self):
        cleaned = super().clean()
        lost = self.instance.lost_boundary
        if lost and not cleaned.get("boundary") and cleaned.get("clip_mode") != Catalog.ClipMode.NONE:
            # Saved blank, it would store whole grids under a clip mode that says otherwise.
            self.add_error(
                "boundary",
                _("%(boundary)s is no longer loaded. Choose a boundary, or 'No clipping'.")
                % {"boundary": described(lost)},
            )
        return cleaned


class ClippingTab(_LocalFilesTab):
    slug = "clipping"
    label = _("Clipping")
    fields = ("boundary", "clip_mode")
    intro = _("Whether arriving data is cut to a boundary, and how. A change applies to data that arrives after it.")
    template_name = "core/settings/catalog_clipping.html"
    form_class = ClippingForm
    widgets = {"clip_mode": forms.RadioSelect}
    labels = {"boundary": _("Boundary"), "clip_mode": _("Clip mode")}
    help_texts = {
        "boundary": _(
            "The boundary data is clipped to, and the area a derived product in this catalog is computed over. "
            "With none chosen, nothing is clipped."
        ),
        # Each choice is explained beside the field, in the tab's template.
        "clip_mode": "",
    }

    def get_context(self, request, form):
        lost = self.object.lost_boundary
        return {"lost_boundary": described(lost) if lost else ""}


class SourceFilesTab(_LocalFilesTab):
    slug = "source-files"
    label = _("Source files")
    fields = ("archive_source_files",)
    intro = _("What happens to a file as it arrived, once its data has been read from it.")
    labels = {"archive_source_files": _("Archive source files")}
    help_texts = {
        "archive_source_files": _(
            "Ticked: each source file is kept in the archive after it is processed, which uses storage "
            "for every file that arrives. Unticked: the source file is removed once its data has been stored."
        ),
    }


class CatalogSettings(SettingsArea):
    model = Catalog
    tabs = (DescribeTab, ClippingTab, SourceFilesTab)
    url_prefix = "catalog/<int:catalog_pk>/settings/"
    url_name = "catalog_settings"
    icon = "globe"

    def get_object(self, request, *, catalog_pk):
        return get_org_object_or_404(request, Catalog, pk=catalog_pk)

    def url_kwargs(self, catalog):
        return {"catalog_pk": catalog.pk}

    def home_url(self, catalog):
        return index_url(catalog)

    def breadcrumbs(self, catalog):
        # A Catalog has no page of its own: its name leads back to the index it is listed on.
        return [
            {"url": reverse("wagtailadmin_home"), "label": _("Home")},
            {"url": reverse("catalog:index"), "label": _("Catalogs")},
            {"url": self.home_url(catalog), "label": catalog.name},
        ]

    def title(self, catalog):
        return catalog.name


catalog_settings = CatalogSettings()
