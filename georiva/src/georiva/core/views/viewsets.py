from django.core.exceptions import ValidationError
from django.urls import reverse
from django.utils.functional import cached_property
from django.utils.translation import gettext_lazy as _
from wagtail.admin.filters import WagtailFilterSet
from wagtail.admin.forms import WagtailAdminModelForm
from wagtail.admin.panels import FieldPanel, ObjectList
from wagtail.admin.views import generic
from wagtail.admin.viewsets.chooser import ChooserViewSet
from wagtail.admin.viewsets.model import ModelViewSet
from wagtail.admin.widgets import ListingButton
from wagtail.snippets.views.snippets import IndexView, SnippetViewSet

from georiva.core.menus import MAPS_MENU_HOOK, WEBSITE_MENU_HOOK
from georiva.core.models import Asset, Catalog, Collection, ColorRamp, Item, Town
from georiva.core.models.catalog import Topic
from georiva.organisations.access import may_change_org_object, require_active_org
from georiva.organisations.permissions import SuperuserOnlyPermissionPolicy
from georiva.organisations.scoping import OrgScopedChooserViewSetMixin, OrgScopedViewSetMixin

from .admin import CatalogIndexView
from .catalog_tree import index_url
from .closed_forms import NoDefaultFormsViewSetMixin
from .item_deletion import ItemDeleteView


class BoundaryChooserViewSet(ChooserViewSet):
    """Administrative boundaries, offered to every organisation unscoped.

    The deliberate scoping exemption (decision #269), and the reason it is one:
    boundaries are shared reference data, not tenant data. A regional centre
    clips against several countries, a national service against its own and its
    neighbours', and the model is a third party's — putting an organisation FK on
    it would fork ``adminboundarymanager`` to express something no institution
    owns. Nothing under a boundary is anybody's data either: the zonal statistics
    computed over one belong to the variable they came from, and *those* are
    org-scoped through the catalog chain.

    So this chooser is not missing a guard. If per-org curation ever matters, the
    escape hatch is a mapping table between Organisation and boundary, not an FK
    on the third-party model.
    """

    model = "adminboundarymanager.AdminBoundary"

    icon = "map"
    choose_one_text = "Choose a boundary"
    choose_another_text = "Choose another boundary"
    edit_item_text = "Edit this boundary"


class TopicViewSet(ModelViewSet):
    """The instance's thematic taxonomy, curated by the instance admin.

    Topics are shared reference data (decision #259): one vocabulary across the
    instance, so that "Rainfall" means the same thing on every organisation's
    portal. Editing that vocabulary is therefore an instance-admin act, and org
    members meet topics only as options on a Catalog's Describe tab.
    """

    model = Topic
    # Settings › Website, not the main menu: topics are how the public portal
    # groups datasets, curating the instance-wide vocabulary is an
    # instance-admin act, and the entry is superuser-only anyway.
    menu_hook = WEBSITE_MENU_HOOK
    menu_order = 20
    menu_icon = "hashtag"
    exclude_form_fields = ["created_at", "updated_at"]

    @cached_property
    def permission_policy(self):
        return SuperuserOnlyPermissionPolicy(self.model)


class _DeletesCollectionsView(generic.DeleteView):
    """Names the derived products that lose an output or an input with what is deleted, and pauses the
    live ones as it is, as deleting it from its feed does (ADR 0066 §14)."""

    template_name = "core/losing_products/confirm_delete.html"

    def doomed(self):
        """The collections that go, and the organisation they are of."""
        raise NotImplementedError

    def get_context_data(self, **kwargs):
        from georiva.processing.products import losing_with

        return super().get_context_data(losing=losing_with(*self.doomed()), **kwargs)

    def delete_action(self):
        from georiva.processing.products import pausing_those_losing

        with pausing_those_losing(*self.doomed()):
            super().delete_action()


class CatalogDeleteView(_DeletesCollectionsView):
    def doomed(self):
        return self.object.collections.all(), self.object.organisation

    def get_success_url(self):
        # Asked and not deleted, the Catalog is still there to return to: the index opens at its row.
        # Deleted, there is no row left to name.
        return index_url(None if self.request.method == "POST" else self.object)


class CatalogViewSet(NoDefaultFormsViewSetMixin, OrgScopedViewSetMixin, ModelViewSet):
    """The Catalogs index and a Catalog's delete: no add, no edit (ADR 0059).

    A Catalog is created by an Add Data wizard and changed on its Settings
    tabs (``catalog_settings.py``).
    """

    model = Catalog
    icon = "globe"
    menu_label = _("Catalogs")
    menu_icon = "globe"
    # Not top-level: the "Data" menu group places this viewset's own menu item
    # (core/wagtail_hooks.py), so the entry stays permission-gated by the
    # viewset policy — a group needs a Catalog model permission (view is
    # enough) to see it.
    add_to_admin_menu = False
    index_view_class = CatalogIndexView
    index_template_name = "core/catalog_index.html"
    index_results_template_name = "core/catalog_index_results.html"
    delete_view_class = CatalogDeleteView


class CatalogChooserViewSet(OrgScopedChooserViewSetMixin, ChooserViewSet):
    model = Catalog
    icon = "globe"
    choose_one_text = "Choose a catalog"
    choose_another_text = "Choose another catalog"
    edit_item_text = "Edit this catalog"


class CollectionDeleteView(_DeletesCollectionsView):
    def doomed(self):
        return [self.object], self.object.catalog.organisation

    def get_success_url(self):
        # Deleted or not, the index opens at the Catalog the Collection is (or was) in.
        return index_url(self.object.catalog)


class CollectionViewSet(NoDefaultFormsViewSetMixin, OrgScopedViewSetMixin, ModelViewSet):
    """A Collection's delete, and nothing else: no add, no edit (ADR 0059).

    A Collection is looked at on the Collection page and changed on its
    Settings tabs (``collection_settings.py``).
    """

    model = Collection
    icon = "folder-open-inverse"
    add_to_admin_menu = False
    delete_view_class = CollectionDeleteView


class ItemIndexView(IndexView):
    def get_list_more_buttons(self, instance):
        buttons = super().get_list_more_buttons(instance)

        label = _("View")
        url = reverse("item_preview", args=[instance.id])
        icon_name = "view"
        attrs = {}
        if label and url:
            buttons.append(
                ListingButton(
                    label,
                    url=url,
                    icon_name=icon_name,
                    attrs=attrs,
                )
            )

        return buttons


class ItemFilterSet(WagtailFilterSet):
    class Meta:
        model = Item
        fields = ["collection"]


class ItemViewSet(NoDefaultFormsViewSetMixin, OrgScopedViewSetMixin, SnippetViewSet):
    """A listing of what the pipeline wrote: no add, no edit (#920)."""

    model = Item
    icon = "snippet"
    index_view_class = ItemIndexView
    # Deleting goes through the collection items page's delete (ADR 0053 §2).
    delete_view_class = ItemDeleteView
    list_filter = ["collection"]


class AssetViewSet(NoDefaultFormsViewSetMixin, OrgScopedViewSetMixin, SnippetViewSet):
    """A listing of what the pipeline wrote: no add, no edit (#920)."""

    model = Asset
    list_filter = ["format", "variable"]


class GlobalTierForm(WagtailAdminModelForm):
    """A tiered row's form, refusing a ``unique_in_tier`` value its tier already uses.

    The model's constraints cannot say so themselves: Django skips a constraint
    naming a field the form leaves out, and ``organisation`` is offered only to
    the instance admin, and only while creating (:class:`GlobalTierCreateView`).
    """

    #: The field that is unique within a tier.
    unique_in_tier = "name"

    def clean(self):
        cleaned = super().clean()
        value = cleaned.get(self.unique_in_tier)
        organisation = cleaned.get("organisation", self.instance.organisation)
        # filter(organisation=None) is the instance-wide tier: Django reads it as IS NULL.
        others = self._meta.model.objects.filter(organisation=organisation).exclude(pk=self.instance.pk)
        if value and others.filter(**{self.unique_in_tier: value}).exists():
            label = self.fields[self.unique_in_tier].label.lower()
            whose = _("This organisation") if organisation else _("The instance-wide catalogue")
            self.add_error(
                self.unique_in_tier,
                ValidationError(
                    _("%(whose)s already has one with this %(label)s. Choose another."),
                    params={"whose": whose, "label": label},
                    code="unique",
                ),
            )
        return cleaned


class GlobalTierCreateView(generic.CreateView):
    """Creating a tiered row, in whichever tier the creator may write to.

    For an operator there is no choice to make and none is offered: a row
    they create belongs to the organisation whose admin they are in. An editable
    organisation would be a way to file one under another institution, or under
    none — the instance-wide tier, which is not theirs to add to.

    The instance admin is the one who curates that tier, so they get the field:
    blank makes an instance-wide row, and their own organisation is still
    the host's, so routine work on a tenant's host lands where it should.
    """

    def _may_choose_tier(self):
        user = self.request.user
        return user.is_authenticated and user.is_superuser

    def get_panel(self):
        panel = super().get_panel()
        if not self._may_choose_tier() or panel is None:
            return panel
        # Keep the panel's own form class (a viewset's custom form), which a
        # fresh ObjectList would otherwise drop for the model's default.
        return ObjectList(
            list(panel.children) + [FieldPanel("organisation")],
            base_form_class=panel.base_form_class,
        ).bind_to_model(self.model)

    def get_form(self, form_class=None):
        form = super().get_form(form_class)
        if not self._may_choose_tier():
            # Before the form is validated: what is unique is unique within the tier.
            form.instance.organisation = require_active_org(self.request)
        return form


class GlobalTierIndexView(generic.IndexView):
    """The listing, showing both tiers and offering edits on only one.

    The instance-wide rows are listed because an operator needs to see what
    they already have before making another; their edit and delete links are
    withheld because ``require_writable_org_object`` would refuse them. The
    listing asks that helper rather than re-deriving the rule.
    """

    def get_edit_url(self, instance):
        return super().get_edit_url(instance) if self._writable(instance) else None

    def get_delete_url(self, instance):
        return super().get_delete_url(instance) if self._writable(instance) else None

    def _writable(self, instance):
        return may_change_org_object(self.request, instance)


class ColorRampModelViewSet(OrgScopedViewSetMixin, ModelViewSet):
    """The Color ramp catalog (ADR 0022): both tiers listed, one writable.

    The instance-wide catalog is readable by every organisation and curated by
    the instance admin; an organisation creates and edits only its own ramps.
    """

    model = ColorRamp
    icon = "palette"
    # Settings › Maps & styling, not the main menu: the ramp catalog is a
    # reference library visited a handful of times in an instance's life, and
    # the day-to-day route to it is the "Manage color ramps" link on the styling
    # surface. Unlike Topics it is not superuser-only — org members author their
    # own tier.
    menu_hook = MAPS_MENU_HOOK
    menu_order = 10
    exclude_form_fields = ["created_at", "updated_at"]
    edit_handler = ObjectList(ColorRamp.panels, base_form_class=GlobalTierForm)
    add_view_class = GlobalTierCreateView
    index_view_class = GlobalTierIndexView
    # Wagtail's generic copy view binds its form to the *source* row, so saving
    # renames that row instead of duplicating it (verified against Wagtail 7.4.2).
    # Harmless-looking on a single-tenant instance; here it would be a member
    # rewriting the instance-wide ramp every organisation renders with. Until
    # that is fixed upstream or worked around deliberately, ramps are copied by
    # creating one.
    copy_view_enabled = False
    list_display = ["name", "preview", "ramp_type", "owner_label"]


class TownViewSet(OrgScopedViewSetMixin, ModelViewSet):
    """The town gazetteer: both tiers listed, one writable.

    The instance-wide towns come from GeoNames through ``import_towns`` and are
    the instance admin's to curate; an organisation adds its own here — the
    station town or market GeoNames misses.
    """

    model = Town
    icon = "site"
    menu_hook = MAPS_MENU_HOOK
    menu_order = 40
    add_view_class = GlobalTierCreateView
    index_view_class = GlobalTierIndexView
    copy_view_enabled = False
    list_display = ["name", "country_code", "rank", "population", "is_active", "owner_label"]
    list_filter = ["country_code", "rank", "is_active"]
    search_fields = ["name", "ascii_name"]


CatalogChooserViewSetObject = CatalogChooserViewSet("catalog_chooser")

# Named so the "Data" menu group can place its menu item (core/wagtail_hooks.py).
catalog_viewset = CatalogViewSet()
# Named so the Catalogs index asks the policy that guards a Collection's delete.
collection_viewset = CollectionViewSet()

admin_viewsets = [
    TopicViewSet(),
    catalog_viewset,
    CatalogChooserViewSetObject,
    collection_viewset,
    ColorRampModelViewSet(),
    TownViewSet(),
]
