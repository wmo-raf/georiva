"""A Harvest feed's own Settings steps (ADR 0061 §2): its Upstream, and what each of its
Variables is read from. Its Schedule is ``data_feed_edit``; its Catalog and Collection are
the steps every feed has (``core.views.feed_settings``)."""

from django.contrib import messages
from django.shortcuts import get_object_or_404, redirect, render
from django.urls import reverse
from django.utils.translation import gettext as _

from georiva.core.models import Variable
from georiva.organisations.access import scoped_queryset

from .models import HarvestFeed


def _harvest(request, pk):
    return get_object_or_404(scoped_queryset(request, HarvestFeed.objects.select_related("catalog")), pk=pk)


def harvest_settings_upstream(request, pk):
    """Where the feed reads from: fixed once it exists (ADR 0042 §2), and the places it may
    read files at, which a re-check of the Upstream proposes and a person confirms (§9)."""
    from georiva.core.views.feed_settings import UPSTREAM, settings_context

    feed = _harvest(request, pk)
    return render(
        request,
        "georivaharvest/settings_upstream.html",
        {
            **settings_context(request, feed, UPSTREAM),
            "harvest": feed,
            "recheck_url": reverse("harvest_recheck_upstream", kwargs={"pk": feed.pk}),
        },
    )


def harvest_settings_variables(request, pk):
    """The feed's Variables, each with what it is read from, opening its own sub-page; and
    what the Upstream offers that no Variable is read from yet."""
    from georiva.core.views.feed_settings import VARIABLES, settings_context, variable_url

    feed = _harvest(request, pk)
    collection = feed.collection
    mapped = {row.variable_id: row for row in feed.variable_mappings.all()}
    rows = []
    if collection is not None:
        for variable in collection.variables.select_related("unit").order_by(*Variable.display_order()):
            row = mapped.get(variable.pk)
            rows.append(
                {
                    "name": variable.name,
                    "active": variable.is_active,
                    "vector": bool(variable.vector_components),
                    "mapped_from": row.field_key if row else "",
                    "fixed_field": bool(row and row.fixed_field),
                    "unit": variable.unit.symbol if variable.unit_id else "",
                    "url": variable_url(feed, variable),
                    "mapping_url": variable_url(feed, variable, "mapping"),
                }
            )
    read = {row.asset_key for row in mapped.values()}
    unread = [label or key for key, label in feed.surveyed_asset_keys if key not in read]
    return render(
        request,
        "georivaharvest/settings_variables.html",
        {
            **settings_context(request, feed, VARIABLES),
            "harvest": feed,
            "rows": rows,
            "unread": unread,
            "add_url": reverse("harvest_add_variables", kwargs={"pk": feed.pk}),
            "recheck_url": reverse("harvest_recheck_upstream", kwargs={"pk": feed.pk}),
        },
    )


def variable_mapping_tab(request, feed, variable, frame):
    """A harvest Variable's Mapping tab, beside its own Settings tabs (ADR 0061 §2): what it
    is read from upstream, or that it is not read. The feed's to set, as on its admin form."""
    from .settings_forms import VariableMappingForm

    form = VariableMappingForm(request.POST or None, feed=feed, variable=variable)
    if request.method == "POST" and form.is_valid():
        row = form.save()
        if row is None:
            messages.success(request, _("“%s” is no longer harvested.") % variable.name)
        else:
            read_from = {"name": variable.name, "key": row.field_key}
            messages.success(request, _("“%(name)s” is now read from %(key)s.") % read_from)
        return redirect(frame.return_url("mapping"))
    return frame.render(
        request,
        "georivaharvest/settings_variable_mapping.html",
        "mapping",
        {"form": form, "editable": True, "cancel_url": frame.cancel_url(), "harvest": feed},
    )


def harvest_add_variables(request, pk):
    """Add Variables from the Upstream after setup (ADR 0061 §6)."""
    from georiva.core.views.feed_settings import variable_url  # noqa: F401

    feed = _harvest(request, pk)
    return redirect("harvest_settings_variables", pk=feed.pk)
