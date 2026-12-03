"""The Access tab on the Catalog and Collection edit pages (ADR 0057 §9).

:func:`with_access_tab` adds it to an edit handler. The tab holds one read-only
panel, :class:`AccessSummaryPanel`, which contributes no form field: nothing
is changed here, only on the Data access page it links to.
"""

from django.utils.translation import gettext_lazy as _
from wagtail.admin.panels import ObjectList, Panel, TabbedInterface


class AccessSummaryPanel(Panel):
    """The node's :class:`~georiva.downloads.summary.AccessSummary`, once it exists."""

    class BoundPanel(Panel.BoundPanel):
        template_name = "downloads/panels/access_summary.html"

        def is_shown(self):
            return self.instance is not None and self.instance.pk is not None and super().is_shown()

        def get_context_data(self, parent_context=None):
            from .summary import AccessSummary

            context = super().get_context_data(parent_context)
            context["access_summary"] = AccessSummary.of(self.instance)
            return context


def with_access_tab(edit_handler: TabbedInterface) -> TabbedInterface:
    """``edit_handler`` with an Access tab after its own tabs."""
    kwargs = edit_handler.clone_kwargs()
    kwargs["children"] = [*kwargs["children"], ObjectList([AccessSummaryPanel()], heading=_("Access"))]
    return TabbedInterface(**kwargs)
