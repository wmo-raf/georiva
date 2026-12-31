import json
import logging
from datetime import timedelta

from django import forms
from django.conf import settings
from django.contrib import messages
from django.core.exceptions import ValidationError
from django.db import transaction
from django.http import HttpResponseForbidden, QueryDict
from django.shortcuts import redirect, render
from django.urls import reverse
from django.utils.translation import gettext as _
from django.utils.translation import gettext_lazy

from georiva.core import feed_permissions
from georiva.core.unit_utils import same_unit
from georiva.ingestion.derived_variables import (
    degree_unit,
    derived_slug,
    derived_sources,
    is_direction,
    primary_source_name,
    validate_derived,
)
from georiva.ingestion.models import PushFeed
from georiva.organisations.access import get_org_object_or_404

logger = logging.getLogger(__name__)


def push_feed_delete(request, pk):
    from georiva.ingestion.push_feed_tabs import get_feed, tab_context

    feed = get_feed(request, pk)
    feed_permissions.require(feed_permissions.may_delete(request.user, feed))

    if request.method == "POST":
        name = feed.name
        feed.delete()
        messages.success(request, _("Push feed '%s' deleted.") % name)
        return redirect("feed_list")

    return render(
        request,
        "georivaingestion/push_feed_confirm_delete.html",
        tab_context(request, feed, None, trail=[{"url": None, "label": _("Delete")}], title=_("Delete push feed")),
    )


class PushFeedEditForm(forms.ModelForm):
    """A push feed's Feed step (ADR 0061 §2): what the wizard's Feed Settings asked, and where
    a run's time is read from. How its files' times are read is its File format step's.
    The two about runs are a forecast's alone (``PushFeed.forecast_feed_of``), and a feed's
    being one is settled when it is set up.

    Whether a collection keeps its past forecasts is the collection's to say, on
    its Forecast retention tab (ADR 0059), under the feed's Collections step."""

    expected_interval_hours = forms.FloatField(
        required=False,
        min_value=0,
        label=gettext_lazy("Expected interval (hours)"),
        help_text=gettext_lazy("How often a file is expected. Leave empty when there is no schedule to check."),
    )

    class Meta:
        model = PushFeed
        fields = [
            "name",
            "files_per_run",
            "reference_time_source",
        ]
        labels = {
            "reference_time_source": gettext_lazy("Run time from"),
        }

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        if not self.instance.is_forecast:
            del self.fields["files_per_run"], self.fields["reference_time_source"]
        interval = self.instance.expected_interval
        if interval is not None:
            self.initial["expected_interval_hours"] = interval.total_seconds() / 3600

    def save(self, commit=True):
        feed = super().save(commit=False)
        hours = self.cleaned_data.get("expected_interval_hours")
        feed.expected_interval = timedelta(hours=hours) if hours else None
        if commit:
            feed.save()
        return feed


class PushFeedFileFormatForm(forms.ModelForm):
    """A push feed's File format step (ADR 0061 §2): how a file's valid time is read, as the
    wizard's Sample File step asked it. Whether the feed is a forecast is shown, not offered."""

    class Meta:
        model = PushFeed
        fields = ["valid_time_format"]

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        field = self.fields["valid_time_format"]
        offered = PushFeed.ValidTimeFormat.offered_for(self.instance.catalog.file_format)
        # A blank first when what is stored is not offered, so a choice is made, never fallen into.
        blank = [] if self.instance.valid_time_format in dict(offered) else [("", "---------")]
        field.choices = blank + offered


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


def _incoming_unit(row):
    """The Unit the files carry for a posted row: its components', else the one the person gave."""
    from georiva.core.models import Unit
    from georiva.core.provisioning import resolve_unit

    if row.get("incoming_unit_id"):
        return Unit.objects.filter(pk=row["incoming_unit_id"]).first()
    symbol = (row.get("incoming_symbol") or "").strip()
    return resolve_unit(symbol) if symbol else None


def _check_units(row, label, direction):
    """(source, unit, problem): the units a new variable's row resolves to, or why it cannot be saved.

    The served unit must be one the incoming unit converts to — kg m-2 to mm
    only for a row marked water (ADR 0046 §6) — so a save never fails past this check."""
    from georiva.core.models import Unit
    from georiva.core.unit_utils import Conversion, ConversionRefused

    if direction:
        # Direction comes out of the extractor in degrees: one unit, nothing to convert.
        degree = degree_unit()
        return degree, degree, None

    unit = Unit.objects.filter(pk=row.get("unit_id")).first() if row.get("unit_id") else None
    if unit is None:
        return None, None, _("Variable '%s' needs an output unit.") % label

    source = _incoming_unit(row)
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


def _add_variables(feed, posted):
    """Validate and create the variables the posted rows add. Returns the list of problems (empty on success).

    Only a row that adds a variable is read. A row naming a variable that exists
    is ignored: its name, unit, water flag and range are its settings' (ADR 0059)."""
    from georiva.core.models import Variable

    collections = {str(c.pk): c for c in feed.filled_collections()}
    errors, creations = [], []
    new_slugs = set()
    component_units = _component_units(feed)

    for row in posted:
        if not isinstance(row, dict) or not row.get("new_derived"):
            continue
        long_name = (row.get("long_name") or "").strip()
        label = long_name or _("New derived variable")

        try:
            vmin, vmax = float(row.get("value_min")), float(row.get("value_max"))
            Variable.validate_value_range(vmin, vmax)
        except (TypeError, ValueError):
            errors.append(_("Variable '%s' needs numeric min and max values.") % label)
            continue
        except ValidationError:
            errors.append(_("Variable '%s': min value must be less than max.") % label)
            continue

        spec = row.get("derived") or {}
        problems = validate_derived(spec, label)
        collection = collections.get(str(row.get("collection_value")))
        slug = derived_slug(long_name)
        if not long_name or not slug:
            problems.append(_("Enter a name for the new derived variable."))
        if collection is None:
            problems.append(_("Variable '%s': choose one of the feed's collections.") % label)
        elif Variable.objects.filter(collection=collection, slug=slug).exists() or (collection.pk, slug) in new_slugs:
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
        source, unit, problem = _check_units(row, label, is_direction(spec["transform"]))
        if problem:
            errors.append(problem)
            continue
        new_slugs.add((collection.pk, slug))
        creations.append((collection, slug, long_name, spec, source, unit, bool(row.get("water")), vmin, vmax))

    if errors:
        return errors

    with transaction.atomic():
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
    """A push feed's Feed step (ADR 0061 §2): its name, how many files make a run, and how
    often one is expected."""
    from georiva.core.views.feed_settings import FEED, settings_context
    from georiva.ingestion.push_feed_tabs import get_feed

    feed = get_feed(request, pk)
    form = PushFeedEditForm(request.POST or None, instance=feed)
    editable = feed_permissions.editable_or_read_only(request, feed, form)
    if request.method == "POST" and form.is_valid():
        form.save()
        messages.success(request, _("Push feed '%s' updated.") % feed.name)
        return redirect("push_feed_edit", pk=feed.pk)
    return render(
        request,
        "georivaingestion/push_feed_edit.html",
        {**settings_context(request, feed, FEED), "form": form, "editable": editable},
    )


def push_feed_file_format(request, pk):
    """A push feed's File format step (ADR 0061 §2): how a file's time is read. Whether its
    files are forecasts was settled by the sample it was set up with, and is shown (§5)."""
    from georiva.core.views.feed_settings import FILE_FORMAT, settings_context
    from georiva.ingestion.push_feed_tabs import get_feed

    feed = get_feed(request, pk)
    form = PushFeedFileFormatForm(request.POST or None, instance=feed)
    editable = feed_permissions.editable_or_read_only(request, feed, form)
    if request.method == "POST" and form.is_valid():
        form.save()
        messages.success(request, _("File format of '%s' updated.") % feed.name)
        return redirect("push_feed_file_format", pk=feed.pk)
    return render(
        request,
        "georivaingestion/push_feed_file_format.html",
        {**settings_context(request, feed, FILE_FORMAT), "form": form, "editable": editable},
    )


def push_feed_add_derived(request, pk):
    """Add derived variables (wind speed or direction from U and V) to a push feed's collections,
    from its Collections step. Only new variables are read: one that exists is its settings'."""
    from georiva.ingestion.push_feed_tabs import get_feed

    feed = get_feed(request, pk)
    feed_permissions.require(feed_permissions.may_change(request.user, feed))
    back = reverse("push_feed_settings_collections", args=[feed.pk])
    if request.method != "POST":
        return redirect(back)
    try:
        posted = json.loads(request.POST.get("variables_json") or "[]")
    except ValueError:
        posted = None
    if not isinstance(posted, list):
        messages.error(request, _("Invalid variable data — please try again."))
        return redirect(back)
    problems = _add_variables(feed, posted)
    if problems:
        from georiva.ingestion.push_feed_tabs import push_feed_settings_collections

        for problem in problems:
            messages.error(request, problem)
        # Shown again, with why: nothing was added.
        return push_feed_settings_collections(request, feed.pk)
    messages.success(request, _("Variables added to '%s'.") % feed.name)
    return redirect(back)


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
    feed_permissions.require(feed_permissions.may_change(request.user, delivery.push_feed))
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
