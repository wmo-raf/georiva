"""The Styling surface (ADR 0022): the one place where styling is tuned.

Two pages: a collection-level listing — every variable with its range and its
default style's swatch, grayscale defaults plainly visible — and the canonical
per-variable form, where ranges are edited, ramps applied, stops fine-tuned and
the style set managed. Every other admin surface only seeds or links here.

The per-variable form carries a live map preview of the latest item (#382), so
the question the operator actually has — does this style read correctly on real
data? — is answered on the page where it is asked rather than somewhere else
after a save. Three seams serve it: :func:`_preview_context`, which finds the item
and the texture to draw it from; :func:`variable_style_stops`, which generates a
ramp's stops without saving them so the map can show a ramp before the operator
commits to it; and :func:`variable_style_colours`, the colour table unsaved
stops would get, so the map colours them as Titiler will (#785).

Its Area map section chooses which statistic of each area the item page's area
map shows (#991); what that map is coloured with is
``analysis/zonal_stats/area_map.py``'s.
"""

import json
from urllib.parse import urlencode

from django import forms
from django.core.exceptions import ValidationError
from django.http import JsonResponse
from django.shortcuts import redirect, render
from django.urls import reverse
from django.utils import timezone
from django.utils.formats import localize
from django.utils.translation import gettext_lazy as _
from wagtail.admin import messages
from wagtail.admin.utils import get_valid_next_url_from_request

from georiva.core import style_application
from georiva.core.machine_plane import titiler_encoded_preview_url
from georiva.core.machine_plane.colour_table import colour_table
from georiva.core.machine_plane.legend import legend
from georiva.core.machine_plane.render_contract import render_contract
from georiva.core.models import Collection, ColorRamp, Item, OutOfRange, StyleTemplate, Variable, VariableStyle
from georiva.core.models.visualization import served_ramp_stops
from georiva.organisations.access import get_org_object_or_404, scoped_queryset

from .variable_settings import variable_settings

#: The stepped-mode class count preselected for a fresh style (ADR 0022).
DEFAULT_STEPPED_CLASSES = 7

#: What a style-less variable renders as, shown honestly in the listing.
GRAYSCALE_GRADIENT = "linear-gradient(to right, #000000 0%, #ffffff 100%)"

#: The ``?style=`` value naming the blank "new style" pane rather than a saved
#: style — impossible as a real slug, since slugify never yields underscores
#: around a word.
NEW_STYLE = "__new__"

#: The ``?start=`` values: the chooser reopened on a saved style ("Start
#: over", #807), and the editor with an empty stops table ("From scratch").
START_OVER = "over"
START_SCRATCH = "scratch"

#: Why the map preview has nothing to draw. A fresh feed that has ingested
#: nothing, a variable served as something other than a COG, and an item whose
#: ingest recorded no extent are three different problems with three different
#: fixes, and an operator can only tell which one they have if the panel says
#: which one it is. A single "preview unavailable" would read as a bug in the
#: styling page at exactly the moment it is not one.
PREVIEW_NO_DATA = "no-data"
PREVIEW_NO_BOUNDS = "no-bounds"


class VariableRangeForm(forms.Form):
    """The variable's encoding contract — delegates range sanity to the model.

    The range is entered in the served unit; the curve is judged against the
    stored minimum, since that is what values are encoded over (#787)."""

    value_min = forms.FloatField()
    value_max = forms.FloatField()
    scale_type = forms.ChoiceField(choices=Variable.ScaleType.choices)

    def __init__(self, *args, variable, **kwargs):
        super().__init__(*args, **kwargs)
        self.variable = variable

    def clean(self):
        cleaned = super().clean()
        value_min = cleaned.get("value_min")
        Variable.validate_value_range(value_min, cleaned.get("value_max"))
        stored_min = None if value_min is None else self.variable.stored(value_min)
        Variable.validate_scale_type(cleaned.get("scale_type"), stored_min)
        return cleaned


def _why_no_area_sum(variable) -> str:
    return _(
        "Sum is not offered: converting %(source)s to %(served)s shifts every value, so a total of the "
        "converted values means nothing."
    ) % {"source": variable.source_unit.symbol, "served": variable.units}


class AreaStatisticForm(forms.Form):
    """Which statistic the variable's area map shows (#991). Sum is offered, and
    taken, only where the conversion into the served unit has no offset."""

    area_statistic = forms.ChoiceField(label=_("Statistic"), choices=Variable.AreaStatistic.choices)

    def __init__(self, *args, variable, **kwargs):
        super().__init__(*args, **kwargs)
        self.variable = variable
        if not variable.offers_area_sum:
            self.fields["area_statistic"].widget.choices = [
                choice for choice in Variable.AreaStatistic.choices if choice[0] != Variable.AreaStatistic.SUM
            ]

    def clean_area_statistic(self):
        statistic = self.cleaned_data["area_statistic"]
        if statistic == Variable.AreaStatistic.SUM and not self.variable.offers_area_sum:
            raise ValidationError(_why_no_area_sum(self.variable))
        return statistic


def require_steps_when_stepped(form, cleaned):
    """The one rule every ramp-generating form shares: stepped mode needs a
    number of classes."""
    if cleaned.get("mode") == VariableStyle.Mode.STEPPED and not cleaned.get("steps"):
        form.add_error("steps", _("Stepped mode needs a number of classes."))


class VariableStyleForm(forms.Form):
    """The style's own fields; the stops travel beside it as row inputs.

    Which fields a save reads depends on the style's origin (#806): a ramp
    style's ramp, mode, steps and reverse; a custom style's stop rows; a
    template style's name, out-of-range settings and picked template (#807). The rest of the form
    is optional so each editor posts only what it shows."""

    name = forms.CharField(max_length=255)
    ramp = forms.ModelChoiceField(queryset=ColorRamp.objects.none(), required=False)
    mode = forms.ChoiceField(choices=VariableStyle.Mode.choices, required=False)
    steps = forms.IntegerField(required=False, min_value=2)
    # A ramp style's: runs its ramp's colours the other way over the same values.
    reverse = forms.BooleanField(required=False)
    # What values beyond the stops are drawn as (#788); a post without them
    # keeps today's behaviour, clamping.
    under = forms.TypedChoiceField(choices=OutOfRange.choices, required=False, empty_value=OutOfRange.CLAMP)
    over = forms.TypedChoiceField(choices=OutOfRange.choices, required=False, empty_value=OutOfRange.CLAMP)

    def __init__(self, *args, ramp_queryset, **kwargs):
        super().__init__(*args, **kwargs)
        self.fields["ramp"].queryset = ramp_queryset

    def clean(self):
        cleaned = super().clean()
        require_steps_when_stepped(self, cleaned)
        return cleaned


class RampStartForm(forms.Form):
    """Starting a style from a color ramp (#800): the ramp, smooth or stepped,
    and the classes; the name is the ramp's, and the stops are generated over
    the variable's current range."""

    ramp = forms.ModelChoiceField(queryset=ColorRamp.objects.none(), error_messages={"required": _("Pick a ramp.")})
    mode = forms.ChoiceField(choices=VariableStyle.Mode.choices)
    steps = forms.IntegerField(required=False, min_value=2)

    def __init__(self, *args, ramp_queryset, **kwargs):
        super().__init__(*args, **kwargs)
        self.fields["ramp"].queryset = ramp_queryset

    def clean(self):
        cleaned = super().clean()
        require_steps_when_stepped(self, cleaned)
        return cleaned


class RampStopsForm(RampStartForm):
    """What the generator endpoint reads (#801): a ramp start, plus whether to
    run its colours the other way."""

    reverse = forms.BooleanField(required=False)


def _stop_rows(post):
    """The submitted stop rows verbatim, fully-empty rows skipped — the one
    reading of the row inputs, shared by parsing and failed-form re-renders."""
    return [
        {"value": value.strip(), "color": color.strip()}
        for value, color in zip(post.getlist("stop_value"), post.getlist("stop_color"), strict=True)
        if value.strip() or color.strip()
    ]


def _parse_stops(post):
    """The submitted stop rows as snapshot entries.

    Only numeric parsing happens here; color shape and value ordering are the
    model's rules and stay there (``VariableStyle.clean()``).
    """
    entries = []
    for row in _stop_rows(post):
        try:
            value = float(row["value"])
        except ValueError:
            raise ValidationError({"stops": _("Not a number: %(value)s") % {"value": row["value"]}}) from None
        entries.append({"value": value, "color": row["color"]})
    return entries


def _switched_template(request, style):
    """The template a template style's editor picked in place of its own
    (#807), or None when it kept its own, picked nothing, or is not a template
    style. Only a template the organisation may see counts."""
    if style.origin != VariableStyle.Origin.TEMPLATE or style.pk is None:
        return None
    picked = _int_or_none(request.POST.get("template"))
    if picked is None or picked == style.template_id:
        return None
    template = scoped_queryset(request, StyleTemplate.objects.select_related("unit")).filter(pk=picked).first()
    if template is None:
        raise ValidationError({"template": _("Pick a Style template.")})
    return template


def _start_flags(request, selected, creating):
    """``(starting_over, scratch)``: where the editor starts from, as the
    request says.

    ``starting_over`` — a saved style reopened to be remade by another path
    ("Start over", #807). ``scratch`` — the editor with an empty stops table,
    for a new style (#800) or a start over. A GET names the start in
    ``?start=``; a POST carries ``start_over``, which the chooser's starts
    post as :data:`START_OVER` and a scratch start over's editor as
    :data:`START_SCRATCH`.
    """
    if request.method == "GET":
        start = request.GET.get("start", "")
        starting_over = selected is not None and start in (START_OVER, START_SCRATCH)
    else:
        start = request.POST.get("start_over", "")
        starting_over = selected is not None and bool(start)
    return starting_over, start == START_SCRATCH and (creating or starting_over)


def _report_saved(request, message, variable, *, template=None, took_encoding=False):
    """Say a style was saved or started: ``message``, and that it set the
    Variable's range and curve when ``took_encoding``. When the style now
    uses ``template``, each warning the encoding in force gives its bands too."""
    if took_encoding:
        message = f"{message} {_('The range and curve every style shares are now the template’s.')}"
    messages.success(request, message)
    if template is not None:
        for warning in style_application.warnings(template, variable, style_application.current_encoding(variable)):
            messages.warning(request, warning)


def _int_or_none(raw):
    try:
        return int(raw)
    except (TypeError, ValueError):
        return None


def _add_model_errors(form, error):
    """Surface a model ValidationError on the plain form driving it."""
    for field, messages_ in error.message_dict.items():
        target = field if field in form.fields else None
        for message in messages_:
            form.add_error(target, message)


#: The order the ramp picker groups its catalog in (#383). Sequential first
#: because most fields are magnitudes; diverging next because the fields that
#: need it — anomalies, differences — are the ones where picking a sequential
#: ramp by accident actively misleads.
RAMP_TYPE_ORDER = (
    ColorRamp.RampType.SEQUENTIAL,
    ColorRamp.RampType.DIVERGING,
    ColorRamp.RampType.QUALITATIVE,
)


def _ramp_groups(ramp_queryset, selected_ramp_id):
    """The ramp catalog as headed groups for the picker (#383).

    Grouping is by ``ramp_type`` rather than left flat, because the distinction
    is load-bearing rather than decorative: an anomaly field wants a diverging
    ramp and a rainfall total wants a sequential one, and a picker that sorts
    them together leaves that entirely to the operator's memory.

    Each row carries its own gradient so the markup needs no lookup table
    beside it, and the browser can repaint the toggle from the row it was
    given.
    """
    labels = dict(ColorRamp.RampType.choices)
    by_type = {}
    for ramp in ramp_queryset:
        by_type.setdefault(ramp.ramp_type, []).append(
            {
                "pk": ramp.pk,
                "name": ramp.name,
                "gradient": ramp.css_gradient(),
                "owner_label": ramp.owner_label(),
                "selected": ramp.pk == selected_ramp_id,
            }
        )
    return [
        {"label": labels.get(ramp_type, ramp_type), "ramps": by_type[ramp_type]}
        for ramp_type in RAMP_TYPE_ORDER
        if ramp_type in by_type
    ]


def _style_spans(variable, styles) -> list[dict]:
    """The span of every style's saved stops, in the served unit, for the range hint (#562).

    The range is shared by all of a variable's styles (ADR 0023), so fitting
    it to the stops on screen can clip a sibling; the page needs their spans
    to say which. A style with no stops has nothing to clip.
    """
    spans = []
    for style in styles:
        low, high = style.min_max_from_stops()
        if low is not None:
            spans.append(
                {"slug": style.slug, "name": style.name, "min": variable.served(low), "max": variable.served(high)}
            )
    return spans


def _range_needs_attention(variable, style) -> bool:
    """Whether the shared range section opens by itself (#799).

    It does when the style on screen has stops outside the saved range — the
    map draws them as flat clipped colour — or when the range is more than
    twice as wide as the stops, the case "Fit range to stops" is for. The
    page's JavaScript keeps the same two warnings live as stops are edited.
    """
    if style is None:
        return False
    low, high = style.min_max_from_stops()
    if low is None:
        return False
    if low < variable.value_min or high > variable.value_max:
        return True
    return high > low and (high - low) * 2 < variable.value_max - variable.value_min


def _preview_context(variable):
    """What the map preview draws, or why it draws nothing (#382).

    The texture is Titiler's on-demand ``encoded-preview.png`` — the item's whole
    extent with pixel = encode(value) through the variable's curve, which the browser
    colors code by code from a colour table. Nothing about the style enters this
    URL, which is the point: recoloring is a table swap in the browser, so a stop
    edit repaints without refetching the texture and without a save — only the
    small table is asked for (:func:`variable_style_colours`).

    That also fixes what the preview can honestly show. The texture is encoded
    against the variable's *saved* range, so a stop beyond it renders as flat
    clipped color; the panel says so rather than letting the operator read the
    clipping as a broken ramp.
    """
    item = Item.objects.latest_for_variable(variable)
    if item is None:
        return {"unavailable": PREVIEW_NO_DATA, "config": None}
    if not item.bounds:
        return {"unavailable": PREVIEW_NO_BOUNDS, "config": None, "item": item}
    contract = render_contract(variable)
    return {
        "unavailable": None,
        "item": item,
        "item_url": reverse("item_preview", args=[item.pk]),
        "config": {
            **_preview_frame(item, variable),
            "imageUnscale": contract.image_unscale,
            "encoding": contract.encoding,
            "unit": variable.units or "",
            "stepUrl": reverse("variable_preview_step", args=[variable.collection_id, variable.pk]),
        },
    }


def _preview_frame(item, variable):
    """One item as the map draws it — what the first paint and every step share.

    ``time`` and ``referenceTime`` are pre-formatted the way the template shows
    them, so the page never reformats a timestamp in another locale or zone.
    """
    return {
        "itemPk": item.pk,
        "textureUrl": titiler_encoded_preview_url(item, variable),
        "bounds": list(item.bounds) if item.bounds else None,
        "itemUrl": reverse("item_preview", args=[item.pk]),
        "time": localize(timezone.localtime(item.time)),
        "referenceTime": (localize(timezone.localtime(item.reference_time)) if item.reference_time else None),
        "hasPrev": Item.objects.neighbour_for_variable(variable, item, "prev") is not None,
        "hasNext": Item.objects.neighbour_for_variable(variable, item, "next") is not None,
    }


def variable_preview_step(request, collection_pk, variable_pk):
    """The item before or after the one the map preview shows (#570).

    Read-only JSON for the prev / next buttons: one small request per step, so a
    collection of any size costs the page nothing up front. ``item`` null means
    the run has no more in that direction.
    """
    collection = get_org_object_or_404(request, Collection, pk=collection_pk)
    variable = get_org_object_or_404(request, Variable, pk=variable_pk, collection=collection)

    direction = request.GET.get("direction", "")
    if direction not in ("prev", "next"):
        return JsonResponse({"error": _("Direction must be prev or next.")}, status=400)
    try:
        item_pk = int(request.GET.get("item", ""))
    except ValueError:
        return JsonResponse({"error": _("Pick an item to step from.")}, status=400)

    current = get_org_object_or_404(request, Item, pk=item_pk, collection=collection)
    neighbour = Item.objects.neighbour_for_variable(variable, current, direction)
    if neighbour is None:
        return JsonResponse({"item": None})
    return JsonResponse(_preview_frame(neighbour, variable))


def variable_style_colours(request, collection_pk, variable_pk):
    """The colour table a set of stops would get, saved or not (#785).

    What the map preview colours the operator's unsaved stops with. The browser
    colours a texture code by code from a style's colour table, and that table
    is built in one place on the server for every renderer, so the preview asks
    for it here rather than working colours out itself: what it shows is what
    Titiler will serve once the stops are saved. Beside it, the legend those
    stops would get (#812), which the page's preview bar draws with the same
    `legend.js` as every other legend.

    ``stops`` is JSON, ``[{"value", "color"}, ...]`` in the served unit, as the
    form shows them (ADR 0046 §3); ``under`` and ``over`` are the style's
    out-of-range settings, clamping when absent (#788). Read-only and
    side-effect-free, hence GET.
    """
    collection = get_org_object_or_404(request, Collection, pk=collection_pk)
    variable = get_org_object_or_404(request, Variable, pk=variable_pk, collection=collection)

    refused = JsonResponse({"error": _("Each stop needs a number and a hex color, in ascending order.")}, status=400)
    try:
        stops = json.loads(request.GET.get("stops", "[]"))
    except ValueError:
        return refused
    if not isinstance(stops, list) or not all(
        isinstance(stop, dict) and isinstance(stop.get("value"), (int, float)) and not isinstance(stop["value"], bool)
        for stop in stops
    ):
        return refused
    under = request.GET.get("under") or OutOfRange.CLAMP
    over = request.GET.get("over") or OutOfRange.CLAMP
    if under not in OutOfRange.values or over not in OutOfRange.values:
        return JsonResponse({"error": _("Under and over are each clamp or transparent.")}, status=400)
    style = VariableStyle(variable=variable, stops=variable.stored_stops(stops), under=under, over=over)
    try:
        style.clean()
    except ValidationError:
        return refused
    return JsonResponse({"colourTable": colour_table(variable, style), "legend": legend(variable, style)})


def collection_styling(request, collection_pk):
    """The collection's Styling page: every variable, range and default swatch."""
    collection = get_org_object_or_404(
        request,
        Collection.objects.select_related("catalog"),
        pk=collection_pk,
    )
    variables = list(collection.variables.select_related("unit").prefetch_related("styles"))
    rows = []
    for variable in variables:
        default = variable.default_style
        served_min, served_max = variable.served_range
        rows.append(
            {
                "variable": variable,
                "served_min": served_min,
                "served_max": served_max,
                "default_style": default,
                "gradient": default.css_gradient() if default else GRAYSCALE_GRADIENT,
                "style_count": len(variable.styles.all()),
                "url": reverse("variable_styling", args=[collection.pk, variable.pk]),
            }
        )

    context = {
        "breadcrumbs_items": [
            {"url": reverse("wagtailadmin_home"), "label": _("Home")},
            {"url": reverse("catalog:index"), "label": _("Catalogs")},
            {
                "url": reverse("collection_items_list", args=[collection.pk]),
                "label": collection.name,
            },
            {"url": None, "label": _("Styling")},
        ],
        "header_title": _("Styling — %(collection)s") % {"collection": collection.name},
        "header_icon": "palette",
        "collection": collection,
        "rows": rows,
    }
    return render(request, "core/collection_styling.html", context)


def _template_picker(templates, variable):
    """The Style template catalogue as the picker shows it (#791): grouped by
    quantity, in catalogue order, split into the templates whose unit converts
    into the Variable's source unit and the rest, each with the reason it is
    not offered — what "show all" reveals."""
    labels = dict(StyleTemplate.Quantity.choices)
    offered, excluded = {}, {}
    # The catalogue shares a handful of units: each is judged once.
    refusals = {}
    for template in templates:
        if template.unit_id not in refusals:
            try:
                style_application.conversion(template, variable)
            except style_application.ConversionRefused as refused:
                refusals[template.unit_id] = str(refused)
            else:
                refusals[template.unit_id] = None
        reason = refusals[template.unit_id]
        row = {
            "pk": template.pk,
            "name": template.name,
            "gradient": template.css_gradient(),
            "levels_label": template.levels_label(),
            "owner_label": template.owner_label(),
            # Which shipped catalogue it is from, and the upstream style (#811).
            "source_label": template.source_label(),
            "reason": reason,
        }
        if reason is None:
            row["encoding"] = _template_encoding(template, variable)
            # What picking it shows at once, unsaved (#807): its stops as the
            # form speaks them, in the served unit, and its out-of-range settings.
            row["stops_json"] = json.dumps(variable.served_stops(style_application.template_stops(template, variable)))
            row["under"] = template.under
            row["over"] = template.over
        (excluded if reason else offered).setdefault(template.quantity, []).append(row)

    def groups(by_quantity):
        return [{"label": labels.get(quantity, quantity), "templates": rows} for quantity, rows in by_quantity.items()]

    return {
        "offered": groups(offered),
        "excluded": groups(excluded),
        "excluded_count": sum(len(rows) for rows in excluded.values()),
    }


def _template_encoding(template, variable):
    """What choosing ``template`` would do to ``variable``'s encoding (#800), in
    the served unit: the range and curve it is laid out for, whether they are
    the ones in force already, and its warnings under each — the proposed
    encoding when the operator also takes its range and curve, the current one
    when they keep theirs. Shown beside the template before it is applied."""
    current = style_application.current_encoding(variable)
    proposed = style_application.proposed_encoding(template, variable)
    return {
        "value_min": variable.served(proposed.value_min),
        "value_max": variable.served(proposed.value_max),
        "scale_type_label": Variable.ScaleType(proposed.scale_type).label,
        "same": proposed == current,
        "warnings_accepted": style_application.warnings(template, variable, proposed),
        "warnings_kept": style_application.warnings(template, variable, current),
    }


#: Why a Variable has no area map to set up (#991).
AREA_MAP_STORE = "store"
AREA_MAP_OFF = "off"
AREA_MAP_NO_BOUNDARIES = "no-boundaries"


def _area_map_context(request, variable, form, *, page_url, return_url) -> dict:
    """The Area map section: its form, or why there is no area map to set up."""
    from georiva.analysis.zonal_stats.service import offered_levels

    collection = variable.collection
    if collection.store_mapping() is not None:
        # Whatever the Collection chose: nothing is computed over a store (ADR 0065 §12).
        return {"unavailable": AREA_MAP_STORE}
    if not collection.offers_area_statistics:
        return {
            "unavailable": AREA_MAP_OFF,
            "settings_url": _area_statistics_tab_url(request, variable, page_url, return_url),
        }
    if not offered_levels(collection):
        return {"unavailable": AREA_MAP_NO_BOUNDARIES}
    return {
        "unavailable": None,
        "form": form,
        "why_no_sum": "" if variable.offers_area_sum else _why_no_area_sum(variable),
        # A unit change since has ruled the chosen sum out: the mean is shown, the choice kept.
        "sum_set_aside": variable.shown_area_statistic != variable.area_statistic,
    }


def _area_statistics_tab_url(request, variable, page_url, return_url) -> str | None:
    """The Collection's Area statistics tab, or ``None`` for whoever may not open
    it; the feed's own when the page was opened from a feed's Settings (ADR 0061)."""
    from . import feed_settings
    from .collection_settings import collection_settings

    if not collection_settings.may_change(request.user):
        return None
    frame = feed_settings.variable_frame_for(request, variable, return_url)
    if frame is not None:
        return feed_settings.collection_url(frame.feed, variable.collection, "area-statistics")
    return collection_settings.tab_url(variable.collection, "area-statistics", next_url=page_url)


def _get_style_or_none(variable, slug):
    if not slug:
        return None
    return next((style for style in variable.styles.all() if style.slug == slug), None)


def variable_styling(request, collection_pk, variable_pk):
    """The canonical per-variable form (ADR 0022): range, ramp, stops, styles."""
    collection = get_org_object_or_404(
        request,
        Collection.objects.select_related("catalog"),
        pk=collection_pk,
    )
    variable = get_org_object_or_404(
        request,
        Variable.objects.select_related("unit", "source_unit").prefetch_related(
            "styles__ramp", "styles__template__unit"
        ),
        pk=variable_pk,
        collection=collection,
    )
    styles = list(variable.styles.all())
    ramp_queryset = scoped_queryset(request, ColorRamp.objects.prefetch_related("stops")).order_by("name")

    # Where the page was opened from (the Catalogs tree, say): every address this
    # page builds carries it, so a save or a change of style still leads back there.
    return_url = get_valid_next_url_from_request(request)
    page_url = reverse("variable_styling", args=[collection.pk, variable.pk])

    def addressed(**query):
        if return_url:
            query["next"] = return_url
        return f"{page_url}?{urlencode(query, safe='/')}" if query else page_url

    form_url = addressed()

    def style_url(style=None, start=None):
        query = {"style": NEW_STYLE if style is None else style.slug}
        if start:
            query["start"] = start
        return addressed(**query)

    for style in styles:
        style.tab_url = style_url(style)

    # Which style the editor pane shows: the one asked for, else the default,
    # else the first, else a blank "new style" pane.
    requested_slug = request.POST.get("style_slug", request.GET.get("style", ""))
    creating = requested_slug in ("", NEW_STYLE) if request.method == "POST" else requested_slug == NEW_STYLE
    selected = None if creating else _get_style_or_none(variable, requested_slug)
    if selected is None and not creating:
        if requested_slug:
            messages.error(request, _("No such style."))
            return redirect(form_url)
        selected = variable.default_style or (styles[0] if styles else None)
        creating = selected is None

    # A new style opens on the chooser (#800) — a template, a ramp, or scratch;
    # "scratch" is the editor with an empty stops table. A rejected save of a
    # new style re-renders the editor, never the chooser. "Start over" (#807)
    # reopens the chooser on a saved style, to remake that same style; its
    # scratch is the same empty editor, and a rejected save of it stays there.
    starting_over, scratch = _start_flags(request, selected, creating)
    show_chooser = request.method == "GET" and (creating or starting_over) and not scratch
    # The range and curve every style shares are set only with the default
    # style (#791, #800): a new style when it will be the first, a saved one
    # when it is the default.
    offer_template_encoding = selected.is_default if selected else variable.new_style_is_default

    served_min, served_max = variable.served_range
    range_form = VariableRangeForm(
        variable=variable,
        initial={
            "value_min": served_min,
            "value_max": served_max,
            "scale_type": variable.scale_type,
        },
    )
    area_form = AreaStatisticForm(variable=variable, initial={"area_statistic": variable.shown_area_statistic})
    style_form = VariableStyleForm(
        ramp_queryset=ramp_queryset,
        initial={
            "reverse": bool(selected and selected.reverse),
            "name": selected.name if selected else "",
            "ramp": selected.ramp_id if selected else None,
            "mode": selected.mode if selected else VariableStyle.Mode.CONTINUOUS,
            "steps": (selected.steps if selected else None) or DEFAULT_STEPPED_CLASSES,
            "under": selected.under if selected else OutOfRange.CLAMP,
            "over": selected.over if selected else OutOfRange.CLAMP,
        },
    )
    # The form speaks the served unit; stops are stored in the source unit (ADR 0046 §3).
    stop_rows = variable.served_stops(selected.stops) if selected and not scratch else []
    # A ramp style saved over a range since changed (#806): its next save lays
    # the ramp over the current range, so the editor shows those stops now,
    # unsaved, rather than the ones a save would silently replace.
    laid_over_old_range = request.method == "GET" and bool(selected) and not scratch and selected.laid_over_old_range()
    if laid_over_old_range:
        stop_rows = variable.served_stops(selected.ramp_stops())
    # Where a refused start goes back to: the chooser it came from.
    chooser_url = style_url(selected, START_OVER) if starting_over else style_url()

    if request.method == "POST":
        action = request.POST.get("action")

        if action == "save-range":
            range_form = VariableRangeForm(request.POST, variable=variable)
            if range_form.is_valid():
                variable.set_served_range(range_form.cleaned_data["value_min"], range_form.cleaned_data["value_max"])
                variable.scale_type = range_form.cleaned_data["scale_type"]
                # A range edit alone never rewrites any style's stops (ADR
                # 0022): a ramp style is laid over the new range when it is
                # next saved, and its editor shows that before then (#806).
                variable.save(update_fields=["value_min", "value_max", "scale_type", "modified"])
                messages.success(request, _("Range saved."))
                return redirect(style_url(selected))

        elif action == "save-area-statistic":
            area_form = AreaStatisticForm(request.POST, variable=variable)
            if area_form.is_valid():
                variable.area_statistic = area_form.cleaned_data["area_statistic"]
                # Every statistic is computed and in the tiles already: nothing else follows.
                variable.save(update_fields=["area_statistic", "modified"])
                messages.success(request, _("Area map saved."))
                return redirect(style_url(selected))

        elif action == "save-style":
            style_form = VariableStyleForm(request.POST, ramp_queryset=ramp_queryset)
            if style_form.is_valid():
                data = style_form.cleaned_data
                if creating:
                    # A new style saved here starts from scratch (#800): custom.
                    style = style_application.new_style(variable, data["name"], origin=VariableStyle.Origin.CUSTOM)
                else:
                    style = selected
                    if scratch:
                        # "Start over" from scratch (#807): the same style,
                        # custom now, its ramp or template link dropped.
                        style.start_over(VariableStyle.Origin.CUSTOM)
                try:
                    switched = _switched_template(request, style)
                    take_encoding = bool(request.POST.get("accept_encoding"))
                    style_application.save_edit(
                        style,
                        name=data["name"],
                        under=data["under"],
                        over=data["over"],
                        stops=variable.stored_stops(_parse_stops(request.POST)),
                        ramp=data["ramp"],
                        mode=data["mode"],
                        steps=data["steps"],
                        reverse=data["reverse"],
                        template=switched,
                        take_encoding=take_encoding,
                    )
                except style_application.ConversionRefused as refused:
                    style_form.add_error(None, str(refused))
                except ValidationError as error:
                    _add_model_errors(style_form, error)
                else:
                    _report_saved(
                        request,
                        _("Style saved."),
                        variable,
                        template=switched,
                        took_encoding=switched is not None and take_encoding and style.is_default,
                    )
                    return redirect(style_url(style))
            stop_rows = _stop_rows(request.POST)

        elif action == "apply-template":
            template = (
                scoped_queryset(request, StyleTemplate.objects.select_related("unit"))
                .filter(pk=_int_or_none(request.POST.get("template")))
                .first()
            )
            if template is None:
                messages.error(request, _("Pick a Style template to apply."))
                return redirect(chooser_url)
            # The range and curve are shared by every style, so only the style
            # that is or will be the default may set them (#791), and only when
            # the operator ticks to (#800). Posted otherwise, ignored.
            take_encoding = offer_template_encoding and bool(request.POST.get("accept_encoding"))
            try:
                style = style_application.apply_template(
                    template, variable, style=selected if starting_over else None, take_encoding=take_encoding
                )
            except style_application.ConversionRefused as refused:
                messages.error(request, str(refused))
                return redirect(chooser_url)
            except ValidationError as invalid:
                messages.error(
                    request,
                    _('The "%(template)s" template cannot be applied: %(why)s')
                    % {"template": template.name, "why": " ".join(invalid.messages)},
                )
                return redirect(chooser_url)
            applied = (
                _('Started this style over from the "%(template)s" template.')
                if starting_over
                else _('Applied the "%(template)s" template as a new style.')
            )
            _report_saved(
                request,
                applied % {"template": template.name},
                variable,
                template=template,
                took_encoding=take_encoding,
            )
            return redirect(style_url(style))

        elif action == "start-from-ramp":
            ramp_form = RampStartForm(request.POST, ramp_queryset=ramp_queryset)
            if not ramp_form.is_valid():
                for error in ramp_form.errors.values():
                    messages.error(request, " ".join(error))
                return redirect(chooser_url)
            data = ramp_form.cleaned_data
            style = style_application.start_from_ramp(
                data["ramp"],
                variable,
                mode=data["mode"],
                steps=data["steps"],
                style=selected if starting_over else None,
            )
            started = (
                _('Started this style over from the "%(ramp)s" ramp.')
                if starting_over
                else _('Started a style from the "%(ramp)s" ramp.')
            )
            _report_saved(request, started % {"ramp": data["ramp"].name}, variable)
            return redirect(style_url(style))

        elif action == "customise-stops":
            if selected is None:
                messages.error(request, _("No such style."))
                return redirect(form_url)
            if selected.origin != VariableStyle.Origin.CUSTOM:
                selected.customise()
                selected.save()
                messages.success(request, _("The stops are yours to edit now. Nothing else changed."))
            return redirect(style_url(selected))

        elif action == "promote":
            if selected is None:
                messages.error(request, _("No such style."))
                return redirect(form_url)
            selected.promote_to_default()
            messages.success(
                request,
                _('"%(name)s" is now the default style.') % {"name": selected.name},
            )
            return redirect(style_url(selected))

        elif action == "delete-style":
            if selected is None:
                messages.error(request, _("No such style."))
                return redirect(form_url)
            if selected.is_default and len(styles) > 1:
                messages.error(
                    request,
                    _("This is the default style. Promote another style first."),
                )
                return redirect(style_url(selected))
            selected.delete()
            messages.success(request, _("Style deleted."))
            return redirect(form_url)

    # The field's current value, whichever way the form got here: a string on a
    # bound POST, the initial pk otherwise.
    try:
        selected_ramp_id = int(style_form["ramp"].value())
    except (TypeError, ValueError):
        selected_ramp_id = None
    ramp_groups = _ramp_groups(ramp_queryset, selected_ramp_id)
    # Which editor the style gets (#806): only its own path's controls. A new
    # style here is one started from scratch, and so is a style started over
    # from scratch (#807).
    origin = selected.origin if selected and not scratch else VariableStyle.Origin.CUSTOM
    selected_ramp = next(
        (ramp for group in ramp_groups for ramp in group["ramps"] if ramp["selected"]),
        None,
    )
    # A template style's picker (#807, #810): its own template checked, unless
    # a rejected save picked another, which comes back checked with "Change
    # template" open.
    picked_template_id = selected.template_id if selected else None
    if origin == VariableStyle.Origin.TEMPLATE and request.method == "POST":
        picked_template_id = _int_or_none(request.POST.get("template")) or picked_template_id

    context = {
        # What every element id of this editor starts with: `_style_form.html`.
        "ids": "vs",
        "style_slug": "" if creating else selected.slug,
        "breadcrumbs_items": [
            {"url": reverse("wagtailadmin_home"), "label": _("Home")},
            {"url": reverse("catalog:index"), "label": _("Catalogs")},
            {
                "url": reverse("collection_items_list", args=[collection.pk]),
                "label": collection.name,
            },
            {
                "url": reverse("collection_styling", args=[collection.pk]),
                "label": _("Styling"),
            },
            {"url": None, "label": variable.name},
        ],
        "header_title": _("Styling — %(variable)s") % {"variable": variable.name},
        # Styling is a tab of the Variable's settings (ADR 0059). Whoever may not open the others is shown no
        # strip. Opened from a feed's Settings, the strip is the feed's, so its tabs lead back there (ADR 0061 §2).
        "settings_tabs": _settings_strip(request, variable, return_url),
        "header_icon": "palette",
        "collection": collection,
        "variable": variable,
        "styles": styles,
        "style_spans": _style_spans(variable, styles),
        "selected": selected,
        "creating": creating,
        "range_form": range_form,
        "range_open": bool(range_form.errors) or _range_needs_attention(variable, selected),
        "style_form": style_form,
        "area_map": _area_map_context(request, variable, area_form, page_url=form_url, return_url=return_url),
        "stop_rows": stop_rows,
        "origin": origin,
        "starting_over": starting_over,
        "laid_over_old_range": laid_over_old_range,
        # The values templates compare and post, never spelled there (#806, #807).
        "Origin": VariableStyle.Origin,
        "origin_values": {origin.name: origin.value for origin in VariableStyle.Origin},
        "start_values": {"over": START_OVER, "scratch": START_SCRATCH},
        "new_scratch_url": style_url(None, START_SCRATCH),
        "start_over_url": style_url(selected, START_OVER) if selected else None,
        "ramp_groups": ramp_groups,
        "selected_ramp": selected_ramp,
        "ramp_catalog_url": reverse("colorramp:index"),
        "form_url": form_url,
        "return_url": return_url,
        "stops_url": reverse("variable_style_stops", args=[collection.pk, variable.pk]),
        # The preview bar's legend comes from here too, data or none (#812).
        "colours_url": reverse("variable_style_colours", args=[collection.pk, variable.pk]),
        "new_style_url": style_url(),
        "grayscale_gradient": GRAYSCALE_GRADIENT,
        "default_stepped_classes": DEFAULT_STEPPED_CLASSES,
        "mode_choices": VariableStyle.Mode.choices,
        "preview": _preview_context(variable),
        "show_chooser": show_chooser,
        "scratch": scratch,
        "template_picker": (
            _template_picker(
                scoped_queryset(
                    request, StyleTemplate.objects.select_related("unit", "organisation")
                ).in_catalogue_order(),
                variable,
            )
            # The chooser's, and a template style's in-place picker (#807).
            if show_chooser or origin == VariableStyle.Origin.TEMPLATE
            else None
        ),
        "offer_template_encoding": offer_template_encoding,
        "picked_template_id": picked_template_id,
        # Open, too, when the style's template no longer exists: there is
        # nothing to show closed.
        "template_change_open": bool(selected)
        and (selected.template_id is None or picked_template_id != selected.template_id),
    }
    return render(request, "core/variable_styling.html", context)


def variable_style_stops(request, collection_pk, variable_pk):
    """A ramp's stops over the variable's range, generated and *not* saved.

    What a ramp style's editor reads whenever its ramp, mode, steps or reverse
    change (#806), to show the stops a save will store. Applying used to be a POST
    that regenerated the snapshot in the database behind a confirm round-trip,
    so the only way to see a ramp on real data was to destroy the tuning it
    replaced. Here the stops come back as JSON, fill the form unsaved, and the
    map repaints — nothing is lost until Save, and a reload undoes it.

    It runs the same :func:`served_ramp_stops` the model's ``apply_ramp()`` does
    over the same saved range, so what the form fills in is exactly what a saved
    re-apply would have produced. The stops come back in the served unit, as the
    form shows them (ADR 0046 §3). Read-only and side-effect-free, hence GET.
    """
    collection = get_org_object_or_404(request, Collection, pk=collection_pk)
    variable = get_org_object_or_404(request, Variable, pk=variable_pk, collection=collection)

    params = request.GET.copy()
    params.setdefault("mode", VariableStyle.Mode.CONTINUOUS)
    stops_form = RampStopsForm(
        params, ramp_queryset=scoped_queryset(request, ColorRamp.objects.prefetch_related("stops"))
    )
    if not stops_form.is_valid():
        first_error = next(iter(stops_form.errors.values()))[0]
        return JsonResponse({"error": first_error}, status=400)
    data = stops_form.cleaned_data
    steps = data["steps"] if data["mode"] == VariableStyle.Mode.STEPPED else None
    return JsonResponse(
        {
            "stops": served_ramp_stops(data["ramp"], variable, mode=data["mode"], steps=steps, reverse=data["reverse"]),
        }
    )


def _settings_strip(request, variable, return_url):
    from .feed_settings import variable_frame_for

    if not variable_settings.may_change(request.user):
        return None
    frame = variable_frame_for(request, variable, return_url)
    if frame is not None:
        return frame.strip("styling")
    return variable_settings.strip(variable, active="styling", next_url=return_url)
