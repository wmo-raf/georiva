from django.shortcuts import redirect
from django.urls import reverse
from django.utils.functional import cached_property
from wagtail.admin.views import generic
from wagtail.admin.viewsets.chooser import ChooserViewSet

from georiva.organisations.scoping import OrgScopedChooserViewSetMixin

from .models import DataFeed


class DataFeedSuccessUrlMixin:
    def get_success_url(self):
        return reverse("feed_list")


class DataFeedDashboardUrlMixin:
    """A saved feed lands on its dashboard: where what it is set up with, and
    what is still missing from that, can be seen."""

    def get_success_url(self):
        return reverse("data_feed_detail", kwargs={"pk": self.object.pk})


class DataFeedCreateView(DataFeedDashboardUrlMixin, generic.CreateView):
    def dispatch(self, request, *args, **kwargs):
        # A kind of feed with a wizard of its own is created there and nowhere else.
        if self.model.setup_url_name:
            return redirect(self.model.setup_url_name)
        return super().dispatch(request, *args, **kwargs)


class DataFeedEditView(generic.EditView):
    """A feed's Settings tab, for a species whose form has an inline table (a Harvest
    feed's Variable mapping): Wagtail's form, inside the feed's page (ADR 0060)."""

    template_name = "georivasources/feed_settings_viewset.html"

    @cached_property
    def shell(self):
        from georiva.core.views.feed_page import SETTINGS, shell_context

        return shell_context(self.request, self.object, SETTINGS)

    def get_breadcrumbs_items(self):
        return self.shell["breadcrumbs_items"]

    def get_context_data(self, **kwargs):
        context = super().get_context_data(**kwargs)
        context["feed_page"] = self.shell["feed_page"]
        context["feed_kind_label"] = self.shell["feed_kind_label"]
        return context

    def get_success_url(self):
        # Back to this tab, where the save is confirmed.
        return self.get_edit_url()


class DataFeedDeleteView(DataFeedSuccessUrlMixin, generic.DeleteView):
    # Wagtail's bare confirmation doesn't show what the delete cascades to;
    # route every request to the cascade-aware confirmation page instead, so
    # deletion only ever happens through its POST (issue #243).
    def get(self, request, *args, **kwargs):
        return redirect("data_feed_delete", pk=self.object.pk)

    def post(self, request, *args, **kwargs):
        return redirect("data_feed_delete", pk=self.object.pk)


class DataFeedChooserViewSet(OrgScopedChooserViewSetMixin, ChooserViewSet):
    model = DataFeed

    icon = "file-import"
    choose_one_text = "Choose a pull feed"
    choose_another_text = "Choose another pull feed"
    edit_item_text = "Edit this pull feed"


admin_viewsets = [
    DataFeedChooserViewSet("data_feed_chooser"),
]
