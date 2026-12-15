"""The Styling page's Area map view: the statistic and colours of a Variable's area map.

The statistic (#991) and, for the mean, minimum and maximum, a style of the area
map's own (#992), made and edited as the raster's styles are: the same chooser
and the same editor, with ``vs-area`` before their ids. For a sum, a color ramp
and its direction only.

The view is the page's ``?view=areas`` and shows nothing of the raster's styles,
whose view shows nothing of this one. ``area=start`` beside it opens the chooser,
``area=scratch`` the editor with an empty stops table. What any of it is drawn
as is ``analysis/zonal_stats/area_map.py``'s; :func:`variable_area_style_colours`
asks it about settings nobody has saved.

The area map's preview and "Fit to this item" (#993) are asked of their own
addresses, :func:`variable_area_preview` and :func:`variable_area_fit`: the
viewers' one answers for no Collection it does not serve, an internal one
included, and knows of no unsaved setting. Areas are computed and answered as for
a viewer, by ``analysis/zonal_stats/on_view.py``.
"""

import json

from django import forms
from django.core.exceptions import ValidationError
from django.http import JsonResponse
from django.shortcuts import redirect
from django.template.loader import render_to_string
from django.urls import reverse
from django.utils.translation import gettext_lazy as _
from django.views.decorators.http import require_POST
from wagtail.admin import messages

from georiva.core import style_application
from georiva.core.machine_plane import MARTIN_PREFIX, martin_boundary_stats_url
from georiva.core.models import AreaStyle, Asset, Collection, ColorRamp, Item, StyleTemplate, Variable
from georiva.core.models.visualization import ramp_stops_over
from georiva.organisations.access import get_org_object_or_404, scoped_queryset

from .styling import (
    DEFAULT_STEPPED_CLASSES,
    START_OVER,
    START_SCRATCH,
    RampStartForm,
    RampStopsForm,
    StyleFieldsForm,
    _preview_frame,
    add_model_errors,
    asked_style,
    int_or_none,
    parse_stops,
    picked_template,
    ramp_groups,
    ramp_start_steps,
    submitted_stop_rows,
    switched_template,
    template_picker,
)

Statistic = Variable.AreaStatistic

#: Why a Variable has no area map to set up (#991): ``OFF`` is its Collection's
#: choice, ``VARIABLE_OFF`` its own switch's (#995).
STORE = "store"
OFF = "off"
VARIABLE_OFF = "variable-off"
NO_BOUNDARIES = "no-boundaries"

#: Why no Item's areas can be drawn here (#993): there is none, or
#: the tile servers serve this Collection to nobody, its operators included.
PREVIEW_NO_ITEM = "no-item"
PREVIEW_NOT_SERVED = "not-served"

#: The ``?view=`` value of the Styling page's Area map view; any other is the raster's.
VIEW = "areas"

#: The ``area=`` values: the chooser, and the editor with an empty stops table.
CHOOSER = "start"
SCRATCH = "scratch"


def _why_no_sum(variable) -> str:
    return _(
        "Sum is not offered: converting %(source)s to %(served)s shifts every value, so a total of the "
        "converted values means nothing."
    ) % {"source": variable.source_unit.symbol, "served": variable.units}


class AreaStatisticForm(forms.Form):
    """Which statistic the variable's area map shows (#991). Sum is offered, and
    taken, only where the conversion into the served unit has no offset."""

    area_statistic = forms.ChoiceField(label=_("Statistic"), choices=Statistic.choices)

    def __init__(self, *args, variable, **kwargs):
        super().__init__(*args, **kwargs)
        self.variable = variable
        if not variable.offers_area_sum:
            self.fields["area_statistic"].widget.choices = [
                choice for choice in Statistic.choices if choice[0] != Statistic.SUM
            ]

    def clean_area_statistic(self):
        statistic = self.cleaned_data["area_statistic"]
        if statistic == Statistic.SUM and not self.variable.offers_area_sum:
            raise ValidationError(_why_no_sum(self.variable))
        return statistic


def _bound(label):
    # What style_editor.js sends to the stops address beside the ramp.
    return forms.FloatField(label=label, widget=forms.NumberInput(attrs={"data-ramp-range": True}))


class AreaRangeForm(forms.Form):
    """The range an area style's ramp is laid over, typed in the served unit."""

    area_min = _bound(_("Lowest value"))
    area_max = _bound(_("Highest value"))

    def clean(self):
        cleaned = super().clean()
        try:
            Variable.validate_value_range(cleaned.get("area_min"), cleaned.get("area_max"))
        except ValidationError as error:
            self.add_error("area_max", error.messages)
        return cleaned


class AreaRampStartForm(AreaRangeForm, RampStartForm):
    """Starting the area style from a ramp, over a range of its own."""


class AreaRampStopsForm(AreaRangeForm, RampStopsForm):
    """What the generator endpoint reads for an area style."""


class AreaStyleForm(AreaRangeForm, StyleFieldsForm):
    """The area style's editor. Only a ramp is laid over a range: a template's
    bands and custom stops are theirs already."""

    def __init__(self, *args, origin, **kwargs):
        super().__init__(*args, auto_id="id_area_%s", **kwargs)
        if origin != AreaStyle.Origin.RAMP:
            del self.fields["area_min"], self.fields["area_max"]


class AreaSumForm(forms.Form):
    """The color ramp a sum is drawn with and its direction: all a sum offers."""

    ramp = forms.ModelChoiceField(
        label=_("Color ramp"),
        queryset=ColorRamp.objects.none(),
        error_messages={"required": _("Pick a ramp."), "invalid_choice": _("Pick a ramp.")},
    )
    reverse = forms.BooleanField(required=False)

    def __init__(self, *args, ramp_queryset, **kwargs):
        super().__init__(*args, auto_id="id_area_sum_%s", **kwargs)
        self.fields["ramp"].queryset = ramp_queryset


class AreaMapView:
    """The view for one request: :meth:`handle` takes its posts, :meth:`context` draws it.

    ``addressed`` builds an address of the page, keeping where it was opened from.
    """

    def __init__(self, request, variable, *, ramp_queryset, addressed, return_url):
        self.request = request
        self.variable = variable
        self.ramp_queryset = ramp_queryset
        self.addressed = addressed
        self.return_url = return_url
        self.own = style_application.area_style_of(variable)
        # What the rejected post was of, or None: its form comes back as typed.
        self.statistic_form = None
        self.style_form = None
        self.sum_form = None
        # Where the colours start from: the chooser, scratch, or what is saved.
        self.opened = request.GET.get("area", "") if request.method == "GET" else ""

    #: What each posted action does. Every one of them leaves the Variable's
    #: range, curve and styles alone.
    ACTIONS = {
        "save-area-statistic": "_save_statistic",
        "apply-area-template": "_start_from_template",
        "start-area-from-ramp": "_start_from_ramp",
        "save-area-style": "_save_style",
        "customise-area-stops": "_customise",
        "use-default-style": "_use_default_style",
        "save-area-sum": "_save_sum",
        "use-default-ramp": "_use_default_ramp",
    }

    @classmethod
    def asked_for(cls, request) -> bool:
        """Whether ``request`` is this view's: a post says so by its action."""
        if request.method == "POST":
            return request.POST.get("action") in cls.ACTIONS
        return request.GET.get("view") == VIEW

    def handle(self, action):
        """The redirect a post of this view ends in, or ``None`` when it was
        refused and the page comes back with its errors."""
        return getattr(self, self.ACTIONS[action])()

    def url(self, area=None) -> str:
        return self.addressed(view=VIEW, area=area) if area else self.addressed(view=VIEW)

    # -------- posts --------

    def _save_statistic(self):
        form = AreaStatisticForm(self.request.POST, variable=self.variable)
        if not form.is_valid():
            self.statistic_form = form
            return None
        statistic = form.cleaned_data["area_statistic"]
        changed = statistic != self.variable.shown_area_statistic
        self.variable.area_statistic = statistic
        # Every statistic is computed and in the tiles already: nothing else follows.
        self.variable.save(update_fields=["area_statistic", "modified"])
        messages.success(self.request, _("Area map saved."))
        if changed and statistic != Statistic.SUM and self.own.is_fixed:
            messages.warning(
                self.request,
                _("The area map keeps its own style. Check that its range still suits the %(statistic)s.")
                % {"statistic": str(Statistic(statistic).label).lower()},
            )
        return redirect(self.url())

    def _start_from_template(self):
        template = picked_template(self.request)
        if template is None:
            return self._refused_start([_("Pick a Style template to apply.")])
        try:
            style_application.start_area_from_template(self.own, template)
        except style_application.ConversionRefused as refused:
            return self._refused_start([str(refused)])
        except ValidationError as invalid:
            return self._refused_start(invalid.messages)
        return self._saved(_('The area map now has a style of its own, from the "%s" template.') % template.name)

    def _start_from_ramp(self):
        form = AreaRampStartForm(self.request.POST, ramp_queryset=self.ramp_queryset)
        if not form.is_valid():
            return self._refused_start(
                [f"{form[name].label}: {' '.join(errors)}" for name, errors in form.errors.items()]
            )
        data = form.cleaned_data
        try:
            style_application.start_area_from_ramp(
                self.own,
                data["ramp"],
                value_min=self.variable.stored(data["area_min"]),
                value_max=self.variable.stored(data["area_max"]),
                mode=data["mode"],
                steps=data["steps"],
            )
        except ValidationError as invalid:
            return self._refused_start(invalid.messages)
        return self._saved(_('The area map now has a style of its own, from the "%s" ramp.') % data["ramp"].name)

    def _save_style(self):
        if self.request.POST.get("start_over") == START_SCRATCH:
            self.own.start_over(AreaStyle.Origin.CUSTOM)
            self.opened = SCRATCH
        form = AreaStyleForm(self.request.POST, origin=self.own.origin, ramp_queryset=self.ramp_queryset)
        self.style_form = form
        if not form.is_valid():
            return None
        data = form.cleaned_data
        try:
            style_application.save_area_edit(
                self.own,
                value_min=self.variable.stored(data.get("area_min")),
                value_max=self.variable.stored(data.get("area_max")),
                under=data["under"],
                over=data["over"],
                stops=self.variable.stored_stops(parse_stops(self.request.POST)),
                ramp=data["ramp"],
                mode=data["mode"],
                steps=data["steps"],
                reverse=data["reverse"],
                template=switched_template(self.request, self.own),
            )
        except style_application.ConversionRefused as refused:
            form.add_error(None, str(refused))
        except ValidationError as error:
            add_model_errors(form, error)
        else:
            return self._saved(_("Area style saved."))
        return None

    def _customise(self):
        if self.own.is_fixed and self.own.origin != AreaStyle.Origin.CUSTOM:
            self.own.customise()
            self.own.save()
            messages.success(self.request, _("The stops are yours to edit now. Nothing else changed."))
        return redirect(self.url())

    def _use_default_style(self):
        style_application.drop_area_style(self.own)
        return self._saved(_("The area map uses this variable's default style again."))

    def _save_sum(self):
        form = AreaSumForm(self.request.POST, ramp_queryset=self.ramp_queryset)
        if not form.is_valid():
            self.sum_form = form
            return None
        style_application.choose_sum_ramp(self.own, form.cleaned_data["ramp"], reverse=form.cleaned_data["reverse"])
        return self._saved(_("The sum's color ramp is saved."))

    def _use_default_ramp(self):
        style_application.choose_sum_ramp(self.own, None)
        return self._saved(_("A sum takes its ramp from this variable's default style again."))

    def _saved(self, message):
        messages.success(self.request, message)
        return redirect(self.url())

    def _refused_start(self, errors):
        for error in errors:
            messages.error(self.request, error)
        return redirect(self.url(CHOOSER))

    # -------- the page --------

    def context(self) -> dict:
        """What ``_styling_area_map.html`` shows: the forms, or why there is no area map to set up."""
        from georiva.analysis.zonal_stats.service import offered_levels_of

        variable, collection = self.variable, self.variable.collection
        if collection.store_mapping() is not None:
            # Whatever the Collection chose: nothing is computed over a store (ADR 0065 §12).
            return {"unavailable": STORE}
        if not collection.offers_area_statistics:
            return {"unavailable": OFF, "settings_url": self._statistics_tab_url()}
        if not variable.has_area_map:
            return {"unavailable": VARIABLE_OFF, "settings_url": self._statistics_tab_url()}
        levels = offered_levels_of(variable)
        if not levels:
            return {"unavailable": NO_BOUNDARIES}
        shows_sum = variable.shown_area_statistic == Statistic.SUM
        preview = self._preview(levels)
        # With no item on screen a fit reads the latest.
        self.fits_latest = bool(preview["unavailable"])
        return {
            "unavailable": None,
            "form": self.statistic_form
            or AreaStatisticForm(variable=variable, initial={"area_statistic": variable.shown_area_statistic}),
            "why_no_sum": "" if variable.offers_area_sum else _why_no_sum(variable),
            # A unit change since has ruled the chosen sum out: the mean is shown, the choice kept.
            "sum_set_aside": variable.shown_area_statistic != variable.area_statistic,
            "shows_sum": shows_sum,
            "sum": Statistic.SUM,
            "colours": self._sum_html() if shows_sum else self._colours_html(),
            "preview": preview,
        }

    def _preview(self, levels) -> dict:
        """What ``_styling_area_preview.html`` shows: the levels to switch between,
        or why there is nothing to draw. Computes nothing."""
        variable, collection = self.variable, self.variable.collection
        asset = _asset_of(Item.objects.latest_for_variable(variable), variable)
        if asset is None:
            return {"unavailable": PREVIEW_NO_ITEM}
        # The rule Martin's gate answers by (``machine_plane/auth_view.py``), which
        # serves an internal Collection's tiles to nobody.
        if not Collection.objects.visible_to(self.request).filter(pk=collection.pk).exists():
            return {"unavailable": PREVIEW_NOT_SERVED}
        return {
            "unavailable": None,
            "levels": levels,
            "url": reverse("variable_area_preview", args=[collection.pk, variable.pk]),
            # From the page's own origin, where the operator is signed in.
            "tiles_url": martin_boundary_stats_url(collection, base=MARTIN_PREFIX),
            "bounds_json": json.dumps(list(asset.item.bounds) if asset.item.bounds else None),
            "frame": _preview_frame(asset.item, variable),
            "step_url": reverse("variable_preview_step", args=[collection.pk, variable.pk]),
        }

    def _render(self, template, context) -> str:
        return render_to_string(
            template,
            {
                "area": True,
                "variable": self.variable,
                "form_url": self.url(),
                "ramp_catalog_url": reverse("colorramp:index"),
                "fits_latest": self.fits_latest,
                "fit_url": reverse("variable_area_fit", args=[self.variable.collection_id, self.variable.pk]),
                **context,
            },
            request=self.request,
        )

    def _ramps(self, selected) -> dict:
        """The ramp picker's context: the catalogue, and the ramp it opens on."""
        groups = ramp_groups(self.ramp_queryset, int_or_none(selected))
        return {
            "ramp_groups": groups,
            "selected_ramp": next((ramp for group in groups for ramp in group["ramps"] if ramp["selected"]), None),
        }

    def _sum_html(self) -> str:
        form = self.sum_form or AreaSumForm(
            ramp_queryset=self.ramp_queryset,
            initial={"ramp": self.own.sum_ramp_id, "reverse": self.own.sum_reverse},
        )
        context = {"ids": "vs-area-sum", "style_form": form, "own": self.own, **self._ramps(form["ramp"].value())}
        return self._render("core/_styling_area_sum.html", context)

    def _colours_html(self) -> str:
        """The chooser, the editor, or the line saying the raster's style is used."""
        own, variable = self.own, self.variable
        starting_over = own.pk is not None and own.is_fixed
        scratch = self.opened == SCRATCH
        origin = AreaStyle.Origin.CUSTOM if scratch else own.origin
        choosing = self.opened == CHOOSER
        editing = not choosing and (scratch or own.is_fixed or self.style_form is not None)
        form = self.style_form or AreaStyleForm(
            origin=origin, ramp_queryset=self.ramp_queryset, initial={} if scratch else self._initial()
        )
        stop_rows = [] if scratch else variable.served_stops(own.stops)
        # The ramp itself was edited since (its range is saved with it): the
        # next save takes it as it is now, so that is what is shown, unsaved.
        ramp_changed = editing and not scratch and self.style_form is None and own.laid_over_old_range()
        if ramp_changed:
            stop_rows = variable.served_stops(own.ramp_stops())
        if self.style_form is not None:
            stop_rows = submitted_stop_rows(self.request.POST)
        picked = own.template_id
        if self.style_form is not None and origin == AreaStyle.Origin.TEMPLATE:
            picked = int_or_none(self.request.POST.get("template")) or picked
        needs_templates = choosing or (editing and origin == AreaStyle.Origin.TEMPLATE)
        if choosing:
            low, high = own.served_range if own.value_min is not None else variable.served_range
            start_form = AreaRampStartForm(
                ramp_queryset=self.ramp_queryset,
                auto_id="id_area_start_%s",
                initial={"area_min": low, "area_max": high},
            )
        else:
            start_form = None
        context = {
            "ids": "vs-area",
            "choosing": choosing,
            "editing": editing,
            "selected": own if own.pk is not None else None,
            "origin": origin,
            "Origin": AreaStyle.Origin,
            "starting_over": starting_over,
            "scratch": scratch,
            "start_values": {"over": START_OVER, "scratch": START_SCRATCH},
            "style_form": form,
            "start_form": start_form,
            "rasters_range": choosing and own.value_min is None,
            "stop_rows": stop_rows,
            "ramp_changed": ramp_changed,
            "unsaved": ramp_changed or self.style_form is not None,
            "default_stepped_classes": DEFAULT_STEPPED_CLASSES,
            "mode_choices": AreaStyle.Mode.choices,
            "save_action": "save-area-style",
            "customise_action": "customise-area-stops",
            "template_action": "apply-area-template",
            "ramp_action": "start-area-from-ramp",
            "start_url": self.url(CHOOSER),
            "new_scratch_url": self.url(SCRATCH),
            "cancel_url": self.url(),
            "stops_url": reverse("variable_area_style_stops", args=[variable.collection_id, variable.pk]),
            "colours_url": reverse("variable_area_style_colours", args=[variable.collection_id, variable.pk]),
            "template_picker": self._template_picker() if needs_templates else None,
            "offer_template_encoding": False,
            "picked_template_id": picked,
            "template_change_open": own.template_id is None or picked != own.template_id,
            **self._ramps(form["ramp"].value()),
        }
        return self._render("core/_styling_area_colours.html", context)

    def _initial(self) -> dict:
        own = self.own
        low, high = own.served_range
        return {
            "area_min": low,
            "area_max": high,
            "ramp": own.ramp_id,
            "mode": own.mode,
            "steps": own.steps or DEFAULT_STEPPED_CLASSES,
            "reverse": own.reverse,
            "under": own.under,
            "over": own.over,
        }

    def _template_picker(self) -> dict:
        templates = scoped_queryset(self.request, StyleTemplate.objects.select_related("unit", "organisation"))
        # An area map encodes nothing, so a template's range and curve say nothing of it.
        return template_picker(templates.in_catalogue_order(), self.variable, with_encoding=False)

    def _statistics_tab_url(self) -> str | None:
        """The Collection's Area statistics tab, or ``None`` for whoever may not open
        it; the feed's own when the page was opened from a feed's Settings (ADR 0061)."""
        from . import feed_settings
        from .collection_settings import collection_settings

        if not collection_settings.may_change(self.request.user):
            return None
        frame = feed_settings.variable_frame_for(self.request, self.variable, self.return_url)
        if frame is not None:
            return feed_settings.collection_url(frame.feed, self.variable.collection, "area-statistics")
        return collection_settings.tab_url(self.variable.collection, "area-statistics", next_url=self.url())


def _variable(request, collection_pk, variable_pk) -> Variable:
    collection = get_org_object_or_404(request, Collection, pk=collection_pk)
    return get_org_object_or_404(request, Variable, pk=variable_pk, collection=collection)


def variable_area_style_stops(request, collection_pk, variable_pk):
    """A ramp's stops over the range typed for the area style, served and *not* saved.

    :func:`~.styling.variable_style_stops` for an area style: ``area_min`` and
    ``area_max`` in place of the Variable's range, and laid evenly.
    """
    _variable(request, collection_pk, variable_pk)
    params = request.GET.copy()
    params.setdefault("mode", AreaStyle.Mode.CONTINUOUS)
    form = AreaRampStopsForm(
        params, ramp_queryset=scoped_queryset(request, ColorRamp.objects.prefetch_related("stops"))
    )
    if not form.is_valid():
        return JsonResponse({"error": next(iter(form.errors.values()))[0]}, status=400)
    data = form.cleaned_data
    stops = ramp_stops_over(
        data["ramp"],
        data["area_min"],
        data["area_max"],
        mode=data["mode"],
        steps=ramp_start_steps(data),
        reverse=data["reverse"],
    )
    return JsonResponse({"stops": stops})


def variable_area_style_colours(request, collection_pk, variable_pk):
    """The stops and legend an area map would be drawn with under unsaved stops.

    ``stops``, ``under`` and ``over`` as :func:`~.styling.variable_style_colours`
    takes them. Answered by what answers a viewer (``area_map.coloured``), so
    the editor shows what a save would serve.
    """
    from georiva.analysis.zonal_stats.area_map import coloured

    variable = _variable(request, collection_pk, variable_pk)
    style, refusal = asked_style(request.GET, variable, AreaStyle)
    if refusal is not None:
        return refusal
    # The stops are the fixed style's: a sum has none.
    statistic = variable.shown_area_statistic
    return JsonResponse(coloured(variable, Statistic.MEAN if statistic == Statistic.SUM else statistic, style))


def _asset_of(item, variable) -> Asset | None:
    """The Variable's COG in ``item``, or ``None`` without one."""
    if item is None:
        return None
    assets = item.assets.filter(variable=variable, format=Asset.Format.COG)
    return assets.select_related("item__collection__catalog", "variable__unit", "variable__source_unit").first()


def _refused(detail, status=400, headers=None) -> JsonResponse:
    return JsonResponse({"detail": detail}, status=status, headers=headers)


def _asked_statistic(request, variable) -> tuple:
    """``(statistic, None)`` or ``(None, refusal)``: the one chosen on the page, saved or not."""
    form = AreaStatisticForm(request.POST, variable=variable)
    if not form.is_valid():
        return None, _refused(" ".join(form.errors["area_statistic"]))
    return form.cleaned_data["area_statistic"], None


def _asked_area_style(request, variable, statistic) -> tuple:
    """``(style, None)`` or ``(None, refusal)``: the area style ``statistic`` would be
    drawn with once the form on the page is saved. What the page has no form for
    is as saved."""
    if statistic == Statistic.SUM:
        if not request.POST.get("ramp"):
            return variable.own_area_style, None
        ramps = scoped_queryset(request, ColorRamp.objects.prefetch_related("stops"))
        form = AreaSumForm(request.POST, ramp_queryset=ramps)
        if not form.is_valid():
            return None, _refused(" ".join(form.errors["ramp"]))
        return AreaStyle(sum_ramp=form.cleaned_data["ramp"], sum_reverse=form.cleaned_data["reverse"]), None
    if "stops" not in request.POST:
        return variable.own_area_style, None
    return asked_style(request.POST, variable, AreaStyle)


def _to_compute(request, variable) -> tuple:
    """``(asset, levels, None)``, the COG of the Item posted as ``item``, or of the
    latest without one, and the levels its area map is offered at, or
    ``(None, [], refusal)``."""
    from georiva.analysis.zonal_stats.service import offered_levels_of

    levels = offered_levels_of(variable)
    if not levels:
        return None, [], _refused(_("This variable has no area map."))
    if "item" in request.POST:
        pk = int_or_none(request.POST["item"])
        item = get_org_object_or_404(request, Item, pk=pk, collection=variable.collection)
        missing = _("This variable has nothing to draw at that time.")
    else:
        item = Item.objects.latest_for_variable(variable)
        missing = _("This variable has no item to draw yet.")
    asset = _asset_of(item, variable)
    if asset is None:
        return None, [], _refused(missing)
    return asset, levels, None


@require_POST
def variable_area_preview(request, collection_pk, variable_pk):
    """An Item's area map at ``level`` under the settings on the page, saved or not.

    Answers as a viewer's request does (``analysis/zonal_stats/views.py``), gives
    the times its tiles are asked with and says where its areas are: ``bounds``, for
    the map to open on, of those with a value at ``level``. Posted: ``item``, the
    latest without it; ``area_statistic``; for a sum, ``ramp`` and
    ``reverse``; for the rest, ``stops``, ``under`` and ``over`` as
    :func:`variable_area_style_colours` takes them. Saves no setting.
    """
    from georiva.analysis.zonal_stats.on_view import Unavailable, area_map_answer
    from georiva.analysis.zonal_stats.service import extent_with_values

    variable = _variable(request, collection_pk, variable_pk)
    asset, levels, refusal = _to_compute(request, variable)
    if refusal is not None:
        return refusal
    level = int_or_none(request.POST.get("level"))
    if level not in levels:
        return _refused(_("This variable has no area map at that level."))
    statistic, refusal = _asked_statistic(request, variable)
    if refusal is None:
        own, refusal = _asked_area_style(request, variable, statistic)
    if refusal is not None:
        return refusal
    try:
        answer = area_map_answer(asset, level, statistic, own)
    except Unavailable as why:
        return _refused(why.detail, why.status, why.headers)
    item = asset.item
    return JsonResponse(
        {
            **answer,
            "bounds": extent_with_values(asset, level),
            "time": item.time_iso,
            "reference_time": item.reference_time_iso,
        }
    )


@require_POST
def variable_area_fit(request, collection_pk, variable_pk):
    """The lowest and highest ``area_statistic`` of an Item, ``item`` or the latest, over every
    level offered, served and rounded outwards: a range for the operator to start from.
    Saves no setting, and gives no range unless every level could be computed."""
    from georiva.analysis.zonal_stats.area_map import rounded_range, value_range
    from georiva.analysis.zonal_stats.on_view import Unavailable, have_stats

    variable = _variable(request, collection_pk, variable_pk)
    statistic, refusal = _asked_statistic(request, variable)
    if refusal is not None:
        return refusal
    if statistic == Statistic.SUM:
        return _refused(_("A sum has no range to fit: its colours are stretched to each map."))
    asset, levels, refusal = _to_compute(request, variable)
    if refusal is not None:
        return refusal
    try:
        have_stats(asset, levels)
    except Unavailable as why:
        return _refused(why.detail, why.status, why.headers)
    low, high = value_range(asset, statistic, levels)
    if low is None:
        return _refused(_("No area has a value in this item."))
    if low == high:
        # No range: the form would refuse it.
        return _refused(
            _("Every area has the same value in this item, %(value)s. Type a range around it.") % {"value": low}
        )
    low, high = rounded_range(low, high)
    label = asset.item.display_time_utc(variable.collection.time_resolution)
    return JsonResponse({"min": low, "max": high, "item_label": label})
