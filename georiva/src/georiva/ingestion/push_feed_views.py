import json
import logging
from collections import Counter
from datetime import timedelta

from django import forms
from django.conf import settings
from django.contrib import messages
from django.core.exceptions import ValidationError
from django.db import transaction
from django.db.models import Case, IntegerField, Value, When
from django.http import HttpResponseForbidden, QueryDict
from django.shortcuts import redirect, render
from django.urls import reverse, reverse_lazy
from django.utils import timezone
from django.utils.functional import cached_property
from django.utils.timesince import timesince
from django.utils.translation import gettext as _
from django.utils.translation import gettext_lazy
from wagtail.admin.ui.tables import TitleColumn
from wagtail.admin.views.generic import IndexView
from wagtail.admin.widgets import HeaderButton

from georiva.ingestion.derived_variables import (
    degree_unit,
    derived_slug,
    derived_sources,
    is_direction,
    primary_source_name,
    read_derived,
    validate_derived,
)
from georiva.ingestion.models import PushFeed
from georiva.ingestion.push_health import PushHealth, annotate_push_feeds, push_health
from georiva.ingestion.unit_range import same_unit
from georiva.organisations.access import get_org_object_or_404
from georiva.organisations.scoping import OrgScopedViewMixin
from georiva.sources.views import _humanize_minutes

logger = logging.getLogger(__name__)


class PushFeedIndexView(OrgScopedViewMixin, IndexView):
    """Push-feed listing: the pull index's status rows, on Wagtail's generic IndexView.

    Health is resolved in Python (see ``push_health``), so the health filter and the
    health-first ordering are expressed over primary keys rather than a SQL annotation.
    """

    model = PushFeed
    paginate_by = 20
    page_title = gettext_lazy("Push feeds")
    header_icon = "upload"
    search_fields = ["name", "catalog__name"]
    index_url_name = "push_feed_list"
    index_results_url_name = "push_feed_list_results"
    template_name = "georivaingestion/push_feed_list.html"
    results_template_name = "georivaingestion/push_feed_list_results.html"

    def get_base_queryset(self):
        return annotate_push_feeds(PushFeed.objects.select_related("catalog"))

    @cached_property
    def _health_by_pk(self):
        """Every feed this organisation has, whatever the search or filter, with its state."""
        now = timezone.now()
        feeds = self.scope(annotate_push_feeds(PushFeed.objects.all(), now))
        return {feed.pk: push_health(feed, now) for feed in feeds}

    @cached_property
    def active_health(self):
        """The requested health rank, or None. Unknown values are ignored rather than 404ing."""
        try:
            rank = int(self.request.GET.get("health"))
        except (TypeError, ValueError):
            return None
        return rank if rank in {state.rank for state in PushHealth} else None

    def filter_queryset(self, queryset):
        queryset = super().filter_queryset(queryset)
        if self.active_health is not None:
            pks = [pk for pk, state in self._health_by_pk.items() if state.rank == self.active_health]
            queryset = queryset.filter(pk__in=pks)
        return queryset

    def order_queryset(self, queryset):
        # Health first, so a feed needing attention lands on page 1; pk ends it because
        # names are not unique and an unstable order repeats rows across pages.
        ranks = [When(pk=pk, then=Value(state.rank)) for pk, state in self._health_by_pk.items()]
        health_rank = (
            Case(*ranks, default=Value(PushHealth.OK.rank), output_field=IntegerField())
            if ranks
            else Value(PushHealth.OK.rank)
        )
        return queryset.annotate(health_rank=health_rank).order_by("health_rank", "name", "pk")

    def _listing_url(self, health=None):
        """A listing URL preserving search, with pagination reset."""
        params = self.request.GET.copy()
        params.pop(self.page_kwarg, None)
        if health is None:
            params.pop("health", None)
        else:
            params["health"] = health
        encoded = params.urlencode()
        return f"?{encoded}" if encoded else "?"

    def _health_chips(self):
        """Per-state counts over every feed, so a clicked chip never hides the others."""
        counts = Counter(state.rank for state in self._health_by_pk.values())
        return [
            {"state": state, "count": counts[state.rank], "url": self._listing_url(health=state.rank)}
            for state in sorted(PushHealth, key=lambda s: s.rank)
            if counts[state.rank] or state.rank == self.active_health
        ]

    def _build_row(self, feed, now):
        health = self._health_by_pk.get(feed.pk) or push_health(feed, now)
        last = feed.last_delivery_at()
        interval = feed.expected_interval
        return {
            "feed": feed,
            "health": health,
            "detail_url": reverse("push_feed_page", args=[feed.pk]),
            "edit_url": reverse("push_feed_edit", args=[feed.pk]),
            "delete_url": reverse("push_feed_delete", args=[feed.pk]),
            "interval_label": _humanize_minutes(int(interval.total_seconds() // 60)) if interval else "",
            # timesince returns "1 week, 5 days"; on a scan surface the leading unit is the signal.
            "last_delivery_label": timesince(last, now).split(",")[0] if last else "",
            "recent_rejections": feed.recent_rejections,
            "accepted_bytes": feed.accepted_bytes or 0,
        }

    def get_context_data(self, **kwargs):
        context = super().get_context_data(**kwargs)
        now = timezone.now()
        context["feed_rows"] = [self._build_row(f, now) for f in context["object_list"]]
        chips = self._health_chips()
        context["health_chips"] = chips
        context["total_count"] = sum(chip["count"] for chip in chips)
        context["all_chip_url"] = self._listing_url(health=None)
        context["active_health"] = self.active_health
        context["add_url"] = reverse("upload_wizard_step1")
        return context

    @cached_property
    def columns(self):
        return [TitleColumn("name", label=_("Push feed"), get_url=lambda f: reverse("push_feed_page", args=[f.pk]))]

    @cached_property
    def header_buttons(self):
        return [HeaderButton(label=_("New push feed"), url=reverse("upload_wizard_step1"), icon_name="plus")]

    def get_breadcrumbs_items(self):
        return [
            {"url": reverse("wagtailadmin_home"), "label": _("Home")},
            {"url": None, "label": _("Push feeds")},
        ]


push_feed_list = PushFeedIndexView.as_view()
push_feed_list_results = PushFeedIndexView.as_view(results_only=True)


def push_feed_delete(request, pk):
    from georiva.ingestion.models import PushFeed

    feed = get_org_object_or_404(request, PushFeed, pk=pk)

    if request.method == "POST":
        name = feed.name
        feed.delete()
        messages.success(request, _("Push feed '%s' deleted.") % name)
        return redirect("push_feed_list")

    return render(
        request,
        "georivaingestion/push_feed_confirm_delete.html",
        {
            "breadcrumbs_items": [
                {"url": reverse_lazy("wagtailadmin_home"), "label": _("Home")},
                {"url": reverse("push_feed_list"), "label": _("Push feeds")},
                {"url": None, "label": _("Delete")},
            ],
            "header_title": _("Delete push feed — %s") % feed.name,
            "header_icon": "bin",
            "feed": feed,
        },
    )


class PushFeedEditForm(forms.ModelForm):
    """A push feed's own settings. Its catalog and collections are fixed once it exists."""

    expected_interval_hours = forms.FloatField(
        required=False,
        min_value=0,
        label=gettext_lazy("Expected interval (hours)"),
        help_text=gettext_lazy("How often a file is expected. Leave empty when there is no schedule to check."),
    )

    retain_past_forecasts = forms.BooleanField(
        required=False,
        label=gettext_lazy("Keep forecasts once their time has passed"),
        help_text=gettext_lazy(
            "Leave unticked to delete a forecast's maps once the time they show has passed. "
            "Applies to every collection of this feed."
        ),
    )

    class Meta:
        model = PushFeed
        fields = [
            "name",
            "is_forecast",
            "retain_past_forecasts",
            "valid_time_format",
            "reference_time_source",
            "files_per_run",
        ]
        labels = {
            "is_forecast": gettext_lazy("Forecast data"),
            "reference_time_source": gettext_lazy("Run time from"),
        }
        help_texts = {
            "is_forecast": gettext_lazy("A model run with a reference time. Applies to every collection of this feed.")
        }

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        interval = self.instance.expected_interval
        if interval is not None:
            self.initial["expected_interval_hours"] = interval.total_seconds() / 3600
        # Read back from the collections, which hold it (#851).
        self.initial["retain_past_forecasts"] = self.instance.keeps_past_forecasts

    def save(self, commit=True):
        feed = super().save(commit=False)
        hours = self.cleaned_data.get("expected_interval_hours")
        feed.expected_interval = timedelta(hours=hours) if hours else None
        if commit:
            feed.save()
            feed.mark_collections(retain_past_forecasts=self.cleaned_data["retain_past_forecasts"])
        return feed


def _variable_rows(feed):
    """The feed's variables as the shared variable table wants them."""
    from georiva.core.models import Asset

    variables = list(
        feed.variables().select_related("collection", "unit", "source_unit").order_by("collection__name", "name")
    )
    with_data = set(Asset.objects.filter(variable__in=variables).values_list("variable_id", flat=True).distinct())
    return [
        {
            "key": str(v.pk),
            "name": v.slug,
            "long_name": v.name,
            "source_long_name": v.source_long_name,
            "incoming_symbol": v.source_unit.symbol if v.source_unit_id else "",
            "incoming_unit_id": v.source_unit_id,
            "unit_id": v.unit_id,
            "unit_create": False,
            "can_create": False,
            "water": v.water,
            # Ranges read in the output (served) unit (ADR 0046 §3).
            "value_min": v.served(v.value_min),
            "value_max": v.served(v.value_max),
            "has_data": v.pk in with_data,
            "collection": v.collection.name,
            "derived": read_derived(v),
        }
        for v in variables
    ]


def _component_units(feed):
    """{file variable name: (Unit, assumed)} for the feed's passthrough variables.

    The unit is the stored source unit. A variable that has none was provisioned before conversion
    existed, so nothing was ever converted: its data is in the unit it is labelled with, which is
    assumed (``assumed`` is True) and shown as such.
    """
    units = {}
    for v in feed.variables().select_related("source_unit", "unit"):
        name = primary_source_name(v)
        if not name:
            continue
        found = (v.source_unit, False) if v.source_unit_id else (v.unit, True)
        if name not in units or (units[name][1] and not found[1]):
            units[name] = found
    return units


def _source_options(feed):
    """The file variables the feed's passthrough variables read, for a derived variable's U and V."""
    return [
        {"name": name, "symbol": unit.symbol if unit else "", "assumed": assumed}
        for name, (unit, assumed) in sorted(_component_units(feed).items())
    ]


def _incoming_unit(row, current=None):
    """The Unit the files carry for a posted row: the stored one, else the one the person gave."""
    from georiva.core.models import Unit
    from georiva.core.provisioning import resolve_unit

    if current is not None:
        return current
    if row.get("incoming_unit_id"):
        return Unit.objects.filter(pk=row["incoming_unit_id"]).first()
    symbol = (row.get("incoming_symbol") or "").strip()
    return resolve_unit(symbol) if symbol else None


def _check_units(row, label, variable, direction):
    """(source, unit, problem): the units a posted row resolves to, or why it cannot be saved.

    The served unit may change whatever data there is: it rewrites nothing
    (ADR 0046 §2). It must be one the incoming unit converts to — kg m-2 to mm
    only for a row marked water (§6) — so a save never fails past this check."""
    from georiva.core.models import Unit
    from georiva.core.unit_utils import Conversion, ConversionRefused

    if direction:
        # Direction comes out of the extractor in degrees: one unit, nothing to convert.
        degree = degree_unit()
        return (variable.source_unit if variable else degree), degree, None

    unit = Unit.objects.filter(pk=row.get("unit_id")).first() if row.get("unit_id") else None
    if unit is None:
        return None, None, _("Variable '%s' needs an output unit.") % label

    source = _incoming_unit(row, variable.source_unit if variable else None)
    if source is None:
        return None, None, _("Variable '%s' needs its incoming unit: set the unit the files carry.") % label
    try:
        Conversion.between(source.symbol, unit.symbol, water=bool(row.get("water")))
    except ConversionRefused as refused:
        return (
            None,
            None,
            _("Variable '%(var)s' cannot be served in %(b)s: %(why)s")
            % {"var": label, "b": unit.symbol, "why": refused},
        )
    return source, unit, None


def _apply_variable_edits(feed, posted):
    """Validate and save the posted variable rows. Returns the list of problems (empty on success)."""
    from georiva.core.models import Collection, Variable

    by_id = {str(v.pk): v for v in feed.variables().select_related("unit", "source_unit")}
    collections = {str(c.pk): c for c in Collection.objects.filter(catalog=feed.catalog)}
    errors, updates, creations = [], [], []
    new_slugs = set()
    component_units = _component_units(feed)

    for row in posted:
        long_name = (row.get("long_name") or "").strip()

        try:
            vmin, vmax = float(row.get("value_min")), float(row.get("value_max"))
            Variable.validate_value_range(vmin, vmax)
        except (TypeError, ValueError):
            errors.append(_("Variable '%s' needs numeric min and max values.") % (long_name or row.get("key")))
            continue
        except ValidationError:
            errors.append(_("Variable '%s': min value must be less than max.") % (long_name or row.get("key")))
            continue

        if row.get("new_derived"):
            spec = row.get("derived") or {}
            label = long_name or _("New derived variable")
            problems = validate_derived(spec, label)
            collection = collections.get(str(row.get("collection_value")))
            slug = derived_slug(long_name)
            if not long_name or not slug:
                problems.append(_("Enter a name for the new derived variable."))
            if collection is None:
                problems.append(_("Variable '%s': choose one of the feed's collections.") % label)
            elif (
                Variable.objects.filter(collection=collection, slug=slug).exists() or (collection.pk, slug) in new_slugs
            ):
                problems.append(
                    _("Variable '%(var)s': this collection already has a variable '%(slug)s'.")
                    % {"var": label, "slug": slug}
                )
            if problems:
                errors.extend(problems)
                continue
            u_unit, u_assumed = component_units.get(spec["u_source"].strip(), (None, False))
            v_unit, v_assumed = component_units.get(spec["v_source"].strip(), (None, False))
            agree = bool(u_unit and v_unit and same_unit(u_unit.symbol, v_unit.symbol))
            if u_unit and v_unit and not agree and not (u_assumed or v_assumed):
                errors.append(
                    _("Variable '%(var)s': U is in %(u)s but V is in %(v)s. Both components need the same unit.")
                    % {"var": label, "u": u_unit.symbol, "v": v_unit.symbol}
                )
                continue
            if agree:
                row = {**row, "incoming_unit_id": u_unit.pk}
            source, unit, problem = _check_units(row, label, None, is_direction(spec["transform"]))
            if problem:
                errors.append(problem)
                continue
            new_slugs.add((collection.pk, slug))
            creations.append((collection, slug, long_name, spec, source, unit, bool(row.get("water")), vmin, vmax))
            continue

        variable = by_id.get(str(row.get("key")))
        if variable is None:
            errors.append(_("Unknown variable in the form — reload the page and try again."))
            continue
        label = f"{variable.name} ({variable.slug})"
        source, unit, problem = _check_units(row, label, variable, is_direction(variable.transform_type))
        if problem:
            errors.append(problem)
            continue
        updates.append((variable, source, unit, bool(row.get("water")), vmin, vmax, long_name))

    if errors:
        return errors

    with transaction.atomic():
        for variable, source, unit, water, vmin, vmax, long_name in updates:
            variable.source_unit, variable.unit, variable.water = source, unit, water
            # Typed in the output unit, stored in the incoming one (ADR 0046 §3).
            variable.set_served_range(vmin, vmax)
            if long_name:
                variable.name = long_name
            variable.save(update_fields=["source_unit", "unit", "water", "value_min", "value_max", "name"])
        for collection, slug, long_name, spec, source, unit, water, vmin, vmax in creations:
            variable = Variable(
                collection=collection,
                slug=slug,
                name=long_name,
                transform_type=spec["transform"],
                sources=derived_sources(spec["u_source"].strip(), spec["v_source"].strip()),
                source_unit=source,
                unit=unit,
                water=water,
            )
            variable.set_served_range(vmin, vmax)
            variable.save()
    return []


def push_feed_edit(request, pk):
    """The Configuration tab: a push feed's settings and its variables' name, unit and range.
    Collections stay as they are."""
    from georiva.core.models import Unit
    from georiva.ingestion.push_feed_tabs import get_feed, tab_context

    feed = get_feed(request, pk)
    form = PushFeedEditForm(request.POST or None, instance=feed)
    variables_json = ""

    if request.method == "POST":
        variables_json = request.POST.get("variables_json", "")
        try:
            posted = json.loads(variables_json) if variables_json else []
        except ValueError:
            posted = None
            messages.error(request, _("Invalid variable data — please try again."))

        if posted is not None and form.is_valid():
            problems = _apply_variable_edits(feed, posted)
            if problems:
                for problem in problems:
                    messages.error(request, problem)
            else:
                form.save()
                messages.success(request, _("Push feed '%s' updated.") % feed.name)
                return redirect("push_feed_edit", pk=feed.pk)

    rows = _variable_rows(feed)
    if variables_json:
        # A rejected save shows what the person typed, not what is stored.
        try:
            typed = {str(r.get("key")): r for r in json.loads(variables_json)}
            for row in rows:
                t = typed.get(row["key"])
                if t:
                    row.update(
                        long_name=t.get("long_name", row["long_name"]),
                        unit_id=t.get("unit_id") or row["unit_id"],
                        value_min=t.get("value_min", row["value_min"]),
                        value_max=t.get("value_max", row["value_max"]),
                    )
        except (ValueError, AttributeError):
            pass

    return render(
        request,
        "georivaingestion/push_feed_edit.html",
        {
            **tab_context(feed, "configuration"),
            "form": form,
            "variable_rows": rows,
            "source_options": _source_options(feed),
            "collection_options": [{"id": c.pk, "name": c.name} for c in feed.catalog.collections.order_by("name")],
            "degree_unit_id": degree_unit().pk,
            "units": list(Unit.objects.order_by("name").values("id", "name", "symbol")),
        },
    )


MANAGE_SENDERS = "georivaingestion.manage_push_senders"


def can_manage_senders(user) -> bool:
    return user.has_perm(MANAGE_SENDERS)


def _forbidden_unless_manager(request):
    """A plain 403: Wagtail's admin turns ``PermissionDenied`` into a redirect home."""
    if not can_manage_senders(request.user):
        return HttpResponseForbidden(_("You do not have permission to manage push senders."))


def georiva_push_download(request):
    """The push feed's sender script, served by the instance it will send to (ADR 0034)."""
    from pathlib import Path

    from django.http import FileResponse

    from georiva.ingestion import sender

    script = Path(sender.__file__).with_name("georiva_push.py")
    return FileResponse(script.open("rb"), as_attachment=True, filename=script.name, content_type="text/x-python")


def _show_secret(request, feed, sender, secret, rotated=False):
    """Render the Senders tab with the new secret. This response is the only place it ever appears."""
    from georiva.ingestion.machine_senders import rclone_config
    from georiva.ingestion.push_feed_tabs import push_feed_senders

    return push_feed_senders(
        request,
        feed.pk,
        issued={
            "sender": sender,
            "secret": secret,
            "rotated": rotated,
            "rclone": rclone_config(feed, sender.label, sender.access_key, secret),
            "endpoint": settings.MINIO_PUBLIC_ENDPOINT,
        },
    )


def push_sender_add(request, pk):
    from georiva.ingestion.machine_senders import add_sender
    from georiva.ingestion.models import PushFeed

    if (denied := _forbidden_unless_manager(request)) is not None:
        return denied
    feed = get_org_object_or_404(request, PushFeed.objects.select_related("catalog__organisation"), pk=pk)
    if request.method != "POST":
        return redirect("push_feed_senders", pk=feed.pk)

    label = request.POST.get("label", "").strip()[:100]
    if not label:
        messages.error(request, _("Give the sender a label."))
        return redirect("push_feed_senders", pk=feed.pk)

    sender, secret = add_sender(feed, label, user=request.user)
    return _show_secret(request, feed, sender, secret)


def push_sender_rotate(request, pk, sender_pk):
    from georiva.ingestion.machine_senders import rotate_sender

    if (denied := _forbidden_unless_manager(request)) is not None:
        return denied
    sender = _get_sender(request, pk, sender_pk)
    if request.method != "POST":
        return redirect("push_feed_senders", pk=pk)

    secret = rotate_sender(sender, user=request.user)
    return _show_secret(request, sender.push_feed, sender, secret, rotated=True)


def push_sender_revoke(request, pk, sender_pk):
    from georiva.ingestion.machine_senders import revoke_sender

    if (denied := _forbidden_unless_manager(request)) is not None:
        return denied
    sender = _get_sender(request, pk, sender_pk)
    if request.method != "POST":
        return redirect("push_feed_senders", pk=pk)

    label = sender.label
    revoke_sender(sender, user=request.user)
    messages.success(request, _("Sender '%s' revoked.") % label)
    return redirect("push_feed_senders", pk=pk)


def _get_sender(request, pk, sender_pk):
    from georiva.ingestion.models import PushSender

    return get_org_object_or_404(
        request,
        PushSender.objects.select_related("push_feed__catalog__organisation"),
        pk=sender_pk,
        push_feed_id=pk,
    )


def delivery_retry(request, pk, delivery_pk):
    """Send a rejected delivery's file back to ``incoming``; it is checked again there."""
    from georiva.ingestion.models import Delivery
    from georiva.ingestion.quarantine import retry

    delivery = get_org_object_or_404(
        request,
        Delivery.objects.select_related("push_feed__catalog__organisation", "push_sender"),
        pk=delivery_pk,
        push_feed_id=pk,
    )
    # Back to the chip and page the Retry was pressed on; only a query string, never another address.
    next_query = request.POST.get("next", "")
    query = QueryDict(next_query[1:]).urlencode() if next_query.startswith("?") else ""
    back = reverse("push_feed_page", args=[pk]) + (f"?{query}" if query else "")
    if request.method != "POST":
        return redirect(back)
    if delivery.status != Delivery.Status.REJECTED:
        messages.error(request, _("Only a rejected delivery can be retried."))
        return redirect(back)

    try:
        retry(delivery, request.user)
    except Exception:
        logger.exception("Retry of delivery %s failed", delivery.pk)
        messages.error(request, _("The file could not be moved back. It may have expired from quarantine."))
    else:
        messages.success(request, _("'%s' sent back for ingestion.") % delivery.original_filename)
    return redirect(back)
