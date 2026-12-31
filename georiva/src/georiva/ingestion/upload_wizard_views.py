import json
import logging
import math
import os
import tempfile
from datetime import timedelta
from pathlib import Path

from django.contrib import messages
from django.core.exceptions import ValidationError
from django.db import IntegrityError, transaction
from django.http import JsonResponse
from django.shortcuts import redirect, render
from django.template.defaultfilters import filesizeformat
from django.urls import reverse
from django.utils import timezone
from django.utils.text import slugify
from django.utils.translation import gettext as _

from georiva.core.feed_permissions import adds_a_feed
from georiva.core.time_statistic import INSTANT
from georiva.core.unit_utils import Conversion, ConversionRefused, proposes_water, same_unit, validate_unit
from georiva.formats.field_name import FieldName
from georiva.formats.registry import format_registry
from georiva.ingestion.derived_variables import (
    degree_unit,
    derived_slug,
    derived_sources,
    is_direction,
    primary_source_name,
    read_derived,
    source_block,
    validate_derived,
)
from georiva.organisations.access import scoped_queryset

logger = logging.getLogger(__name__)


def _push_feed():
    from georiva.ingestion.models import PushFeed

    return PushFeed


_WIZARD_SESSION_KEY = "georiva_upload_wizard"

# The sample only names variables and seeds their ranges. Anything bigger is
# refused before it is sent: the dev server holds a whole request body in memory.
SAMPLE_MAX_BYTES = 500 * 1024 * 1024
SCAN_MAX_POINTS = 1_000_000

STEP_LABELS = [
    _("Catalog"),
    _("Feed Settings"),
    _("Sample File"),
    _("Collection Setup"),
    _("Review"),
]


def _wizard_chrome(step):
    """Slim-header context for a wizard step (wagtailadmin/generic/base.html
    renders breadcrumbs_items/header_title), plus the step counters the
    progress pills read."""
    return {
        "breadcrumbs_items": [
            {"url": reverse("wagtailadmin_home"), "label": _("Home")},
            {"url": reverse("feed_list"), "label": _("Feeds")},
            {"url": None, "label": _("New push feed — %s") % STEP_LABELS[step - 1]},
        ],
        "header_title": _("New Push Feed — %s") % STEP_LABELS[step - 1],
        "header_icon": "upload",
        "step": step,
        "step_labels": STEP_LABELS,
    }


_FORMAT_EXAMPLES = {
    "YYYYMMDD": "20250115.grib2",
    "DDMMYYYY": "15012025.grib2",
    "YYYYMMDDHH": "2025011506.grib2",
    "YYYYMMDDHHMM": "202501150630.grib2",
    "DDMMYY": "150125.grib2",
    "YYMMDD": "250115.grib2",
}

_CATALOG_FORMAT_ACCEPT = {
    "grib2": ".grib2,.grib,.grb2,.grb",
    "netcdf": ".nc,.nc4,.netcdf",
    "geotiff": ".tif,.tiff",
    "zarr": ".zarr",
}

_CATALOG_FORMAT_LABEL = {
    "grib2": "GRIB / GRIB2",
    "netcdf": "NetCDF",
    "geotiff": "GeoTIFF",
    "zarr": "Zarr",
}


def _session_catalog(request, session):
    """The catalog a wizard session points at, if this organisation owns it.

    A wizard session outlives a move to another organisation's host, so the
    stored id is only meaningful once re-checked against the organisation now
    serving the request. Everything read out of the catalog goes through here.
    """
    if not session.get("catalog_id"):
        return None
    from georiva.core.models import Catalog

    return scoped_queryset(request, Catalog.objects.all()).filter(pk=session["catalog_id"]).first()


def _claimed_catalog_message(catalog):
    """Why a catalog cannot take a push feed: it already has a feed, and the message names it (ADR 0034)."""
    pull_feed = getattr(catalog, "data_feed", None)
    if pull_feed is not None:
        return _("This catalog already has a pull feed, \u201c%(name)s\u201d. A catalog has at most one feed.") % {
            "name": pull_feed.name
        }
    push_feed = getattr(catalog, "push_feed", None)
    if push_feed is not None:
        return _(
            "This catalog already has a push feed, \u201c%(name)s\u201d. A product that arrives in two "
            "shapes is two catalogs."
        ) % {"name": push_feed.name}
    return _("Please choose a catalog.")


def _catalog_format_from_session(request, session):
    """Return the file_format string for the catalog chosen in step 1."""
    if session.get("catalog_mode") == "create":
        return session.get("new_catalog_format") or ""
    catalog = _session_catalog(request, session)
    return catalog.file_format if catalog else ""


def _catalog_name_from_session(request, session):
    """Return the catalog display name from the session."""
    if session.get("catalog_mode") == "create":
        return session.get("new_catalog_name") or ""
    catalog = _session_catalog(request, session)
    return catalog.name if catalog else ""


def _show_filename_format(catalog_format: str) -> bool:
    """Return True only if the format plugin requires time extracted from the filename."""
    plugin = format_registry.get(catalog_format)
    if plugin is None:
        return True  # unknown format — show the field to be safe
    return plugin.time_from_filename


def _session(request):
    return request.session.get(_WIZARD_SESSION_KEY, {})


def _save_session(request, data):
    request.session[_WIZARD_SESSION_KEY] = data


# =============================================================================
# Step 1 — Catalog
# =============================================================================


@adds_a_feed(_push_feed)
def upload_wizard_step1(request):
    from georiva.core.models import Catalog
    from georiva.core.provisioning import catalog_slug_taken, slug_is_valid
    from georiva.organisations.access import require_active_org

    org = require_active_org(request)
    # A Catalog is either feed-managed or manually-managed, never both: a
    # DataFeed's deletion cascades to its Catalog, which would silently destroy
    # any manual Collections placed inside it. Only offer unclaimed Catalogs.
    #
    # Scoped to this organisation as well: the org segment is derived from the
    # chosen catalog, so offering another tenant's catalog here would file every
    # subsequent upload under *their* `{org}/` prefix — server-side misfiling of
    # national data, which is precisely what org-scoped storage exists to stop.
    all_catalogs = Catalog.objects.filter(organisation=org, data_feed__isnull=True, push_feed__isnull=True).order_by(
        "name"
    )
    file_format_choices = Catalog.FileFormat.choices

    if request.method == "POST":
        catalog_mode = request.POST.get("catalog_mode", "create")
        catalog_id = request.POST.get("catalog_id") or None
        new_catalog_name = request.POST.get("new_catalog_name", "").strip()
        new_catalog_slug = request.POST.get("new_catalog_slug", "").strip() or slugify(new_catalog_name)
        new_catalog_format = request.POST.get("new_catalog_format", "")
        new_catalog_description = request.POST.get("new_catalog_description", "").strip()

        errors = []
        if catalog_mode == "select" and not catalog_id:
            errors.append(_("Please choose a catalog."))
        if catalog_mode == "select" and catalog_id:
            if not Catalog.objects.filter(pk=catalog_id, organisation=org).exists():
                # Another organisation's catalog, or none at all. Same message
                # either way: this operator has no business learning which.
                errors.append(_("Please choose a catalog."))
            elif not all_catalogs.filter(pk=catalog_id).exists():
                errors.append(_claimed_catalog_message(Catalog.objects.get(pk=catalog_id)))
        if catalog_mode == "create":
            if not new_catalog_name:
                errors.append(_("Please enter a name for the new Catalog."))
            if not new_catalog_format:
                errors.append(_("Please choose a file format."))
            if new_catalog_name and not slug_is_valid(Catalog, new_catalog_slug):
                errors.append(
                    _("The slug must be 1 to 100 letters (a-z), digits and hyphens. Type one if the name makes none.")
                )
            elif new_catalog_slug and catalog_slug_taken(org, new_catalog_slug):
                errors.append(_("A Catalog with slug '%s' already exists.") % new_catalog_slug)

        if errors:
            for e in errors:
                messages.error(request, e)
        else:
            session = _session(request)
            session.update(
                {
                    "catalog_mode": catalog_mode,
                    "catalog_id": int(catalog_id) if catalog_mode == "select" and catalog_id else None,
                    "new_catalog_name": new_catalog_name if catalog_mode == "create" else None,
                    "new_catalog_slug": new_catalog_slug if catalog_mode == "create" else None,
                    "new_catalog_format": new_catalog_format if catalog_mode == "create" else None,
                    "new_catalog_description": new_catalog_description if catalog_mode == "create" else None,
                }
            )
            _save_session(request, session)
            return redirect("upload_wizard_step2")

    session = _session(request)
    if request.method == "POST":
        # Refused: what was typed stays on the page, and out of the session.
        session = {
            **session,
            "catalog_mode": catalog_mode,
            "new_catalog_name": new_catalog_name,
            "new_catalog_slug": new_catalog_slug,
            "new_catalog_format": new_catalog_format,
            "new_catalog_description": new_catalog_description,
        }
    return render(
        request,
        "georivaingestion/wizard_step1_catalog.html",
        {
            "all_catalogs": all_catalogs,
            "file_format_choices": file_format_choices,
            "session": session,
            **_wizard_chrome(1),
        },
    )


# =============================================================================
# Step 2 — Config name
# =============================================================================


@adds_a_feed(_push_feed)
def upload_wizard_step2(request):
    session = _session(request)
    if not session.get("catalog_mode"):
        return redirect("upload_wizard_step1")

    if request.method == "POST":
        from georiva.ingestion.models import PushFeed

        feed_name = request.POST.get("feed_name", "").strip()
        errors = []
        if not feed_name:
            errors.append(_("Please enter a name for this push feed."))
        if (
            session.get("catalog_mode") == "select"
            and session.get("catalog_id")
            and PushFeed.objects.filter(catalog_id=session["catalog_id"]).exists()
        ):
            errors.append(
                _("This catalog already has a push feed. A product that arrives in two shapes is two catalogs.")
            )

        expected_hours = None
        raw_hours = request.POST.get("expected_interval_hours", "").strip()
        if raw_hours:
            try:
                expected_hours = float(raw_hours)
                if not math.isfinite(expected_hours) or expected_hours <= 0:
                    raise ValueError
            except ValueError:
                errors.append(_("Expected interval must be a number of hours greater than 0."))

        if errors:
            for e in errors:
                messages.error(request, e)
        else:
            session["feed_name"] = feed_name
            session["expected_interval_hours"] = expected_hours
            _save_session(request, session)
            return redirect("upload_wizard_step3")

    default_feed_name = session.get("feed_name", "")
    if not default_feed_name:
        if session.get("catalog_mode") == "create" and session.get("new_catalog_name"):
            default_feed_name = f"{session['new_catalog_name']} push feed"
        elif session.get("catalog_id"):
            catalog = _session_catalog(request, session)
            if catalog is not None:
                default_feed_name = f"{catalog.name} push feed"

    return render(
        request,
        "georivaingestion/wizard_step2_name.html",
        {
            "session": session,
            "default_feed_name": default_feed_name,
            **_wizard_chrome(2),
        },
    )


# =============================================================================
# AJAX — sample file upload → variables JSON
# =============================================================================


def _nice_bounds(vmin: float, vmax: float) -> tuple[float, float]:
    """Round a data range outward to bounds suitable for styling/encoding ranges."""
    if vmin > vmax:
        vmin, vmax = vmax, vmin
    span = vmax - vmin
    if span == 0:
        span = abs(vmax) or 1.0
    step = 10 ** math.floor(math.log10(span))
    nmin = math.floor(vmin / step) * step
    nmax = math.ceil(vmax / step) * step
    if nmin == nmax:
        nmax = nmin + step
    return round(nmin, 6), round(nmax, 6)


def _thinned(data, max_points: int):
    """Every n-th value along each dimension, so at most ``max_points`` are read.

    The range only seeds editable styling bounds, so a strided sample is enough;
    reading the whole array is what can exhaust the web process.
    """
    if data.size <= max_points or not data.ndim:
        return data
    step = math.ceil((data.size / max_points) ** (1 / data.ndim))
    return data.isel({dim: slice(None, None, step) for dim in data.dims})


def _scan_value_range(plugin, file_path: str, raw_var: dict) -> dict:
    """Estimate a variable's data min/max from the sample file. Never raises."""
    kwargs = {}
    if raw_var.get("key") is not None:
        kwargs["key"] = raw_var["key"]
    try:
        with plugin.open_variable(file_path, raw_var.get("name", ""), **kwargs) as info:
            sample = _thinned(info.data, SCAN_MAX_POINTS).compute()
            vmin = float(sample.min())
            vmax = float(sample.max())
        if math.isnan(vmin) or math.isnan(vmax):
            return {"value_min": None, "value_max": None}
        vmin, vmax = _nice_bounds(vmin, vmax)
        return {"value_min": vmin, "value_max": vmax}
    except Exception as exc:
        logger.warning("Value range scan failed for %s: %s", raw_var.get("name"), exc)
        return {"value_min": None, "value_max": None}


def _resolve_unit(units_str: str) -> dict:
    """
    Match a scanned units string against existing Unit records.

    Returns unit_id when an existing Unit matches (exact symbol or pint
    equivalence, e.g. 'kelvin' matches 'K' but '0.1 mm' does not match 'mm'),
    or can_create=True when the string is pint-valid but no matching Unit
    exists yet.
    """
    from georiva.core.models import Unit
    from georiva.core.provisioning import unit_with_symbol

    units_str = (units_str or "").strip()
    if not units_str:
        return {"unit_id": None, "can_create": False}

    exact = unit_with_symbol(units_str)
    if exact:
        return {"unit_id": exact.pk, "can_create": False}

    try:
        validate_unit(units_str)
    except ValidationError:
        return {"unit_id": None, "can_create": False}

    for unit in Unit.objects.all():
        if same_unit(unit.symbol, units_str):
            return {"unit_id": unit.pk, "can_create": False}

    return {"unit_id": None, "can_create": True}


def _sample_too_big() -> str:
    return _(
        "The sample file is larger than %(size)s. Upload a smaller file with the same variables, "
        "such as a single time step, and drop the full files into the bucket."
    ) % {"size": filesizeformat(SAMPLE_MAX_BYTES)}


def _forecast_evidence(plugin, file_path: str, filename: str) -> dict:
    """Why the sample looks like a forecast, each reason in an operator's
    words, and whether its name carries the run time ingestion reads (#851).
    A proposal: the operator has the last word on "Forecast data?"."""
    from georiva.core.storage.filename import parse_filename

    reasons = []
    run = parse_filename(filename)["reference_time"]
    if run is not None:
        reasons.append(
            _("Its file name starts with a model run time (%(run)s UTC).") % {"run": run.strftime("%Y-%m-%d %H:%M")}
        )
    try:
        said = plugin.forecast_evidence(file_path)
    except Exception as exc:
        logger.warning("upload_wizard forecast evidence of %s: %s", filename, exc)
        said = ""
    if said:
        reasons.append(str(said))
    return {"reasons": reasons, "run_in_filename": run is not None}


def _long_name(name: str, long_name: str) -> str:
    """A variable's long name, with what tells it from others of the same: "Temperature (isobaricInhPa=850)"."""
    base = FieldName.parse(name).base
    return f"{long_name or base}{name.removeprefix(base)}"


def scan_sample(uploaded, *, file_format: str = "") -> dict:
    """Read an uploaded sample file: each variable it holds, with its scanned value range, its
    matched unit and what it declares of its time statistic, and why it looks like a forecast.

    Returns ``{"variables", "sample_filename", "forecast"}``, or ``{"error"}``. With
    ``file_format`` (a Catalog's), a sample of another format is refused: a feed reads one."""
    if not uploaded:
        return {"error": str(_("No file uploaded."))}
    if uploaded.size > SAMPLE_MAX_BYTES:
        return {"error": _sample_too_big()}

    ext = Path(uploaded.name).suffix.lower()
    tmp_path = None
    try:
        with tempfile.NamedTemporaryFile(suffix=ext, delete=False) as tmp:
            for chunk in uploaded.chunks():
                tmp.write(chunk)
            tmp.flush()
            os.fsync(tmp.fileno())
            tmp_path = tmp.name

        plugin = format_registry.get_for_file(tmp_path)
        if plugin is None:
            return {"error": str(_("Unsupported file format: %s") % uploaded.name)}
        if file_format and plugin.name != file_format:
            return {
                "error": str(
                    _("This is a %(found)s file. This feed reads %(expected)s files only.")
                    % {
                        "found": _CATALOG_FORMAT_LABEL.get(plugin.name, plugin.name),
                        "expected": _CATALOG_FORMAT_LABEL.get(file_format, file_format),
                    }
                )
            }

        raw_variables = plugin.list_variables(tmp_path)
        if not raw_variables:
            return {"error": str(_("No variables found in the uploaded file."))}

        variables = []
        for v in raw_variables:
            name = v.get("name", "")
            problem = v.get("problem") or ""
            entry = {
                "name": name,
                "long_name": _long_name(name, v.get("long_name", "")),
                # Why it cannot be read, where it cannot: shown, and not offered.
                "problem": problem,
                "units": v.get("units", ""),
                # What it measures, where the file says: its Variable's, when created (ADR 0066 §19).
                "standard_name": v.get("standard_name") or "",
                # What the file declares of the field's time statistic: its Variable's, when created (ADR 0051).
                **_declared_fields(v),
            }
            entry.update({"value_min": None, "value_max": None} if problem else _scan_value_range(plugin, tmp_path, v))
            entry.update(_resolve_unit(entry["units"]))
            variables.append(entry)

        forecast = _forecast_evidence(plugin, tmp_path, uploaded.name)
        plugin.clear_cache()
        return {"variables": variables, "sample_filename": uploaded.name, "forecast": forecast}

    except Exception as exc:
        logger.error("scan_sample error: %s", exc)
        return {"error": str(exc)}
    finally:
        if tmp_path and os.path.exists(tmp_path):
            os.unlink(tmp_path)


@adds_a_feed(_push_feed)
def upload_wizard_upload_sample(request):
    if request.method != "POST":
        return JsonResponse({"error": "Method not allowed"}, status=405)
    return JsonResponse(scan_sample(request.FILES.get("sample_file")))


# =============================================================================
# Step 3 — File, Format & variable selection
# =============================================================================


@adds_a_feed(_push_feed)
def upload_wizard_step3(request):
    from georiva.ingestion.models import PushFeed

    session = _session(request)
    if not session.get("feed_name"):
        return redirect("upload_wizard_step2")

    catalog_format = _catalog_format_from_session(request, session)
    format_choices = PushFeed.ValidTimeFormat.offered_for(catalog_format)
    accept_extensions = _CATALOG_FORMAT_ACCEPT.get(catalog_format, ",".join(_CATALOG_FORMAT_ACCEPT.values()))
    format_label = _CATALOG_FORMAT_LABEL.get(catalog_format, "NetCDF, GRIB2, or GeoTIFF")
    show_fmt = _show_filename_format(catalog_format)

    if request.method == "POST":
        sample_filename = request.POST.get("sample_filename", "").strip()
        variables_json_str = request.POST.get("variables_json", "").strip()
        selected_json_str = request.POST.get("selected_variables_json", "").strip()
        valid_time_format = request.POST.get("valid_time_format", "")
        is_forecast = request.POST.get("is_forecast") == "1"
        retain_past_forecasts = request.POST.get("retain_past_forecasts") == "1"

        if not show_fmt:
            valid_time_format = "CONTENT"

        errors = []
        # A forecast's alone: nothing else has runs to count the files of.
        files_per_run = 1
        if is_forecast:
            try:
                files_per_run = int(request.POST.get("files_per_run") or 1)
                if files_per_run < 1:
                    raise ValueError
            except ValueError:
                files_per_run = 1
                errors.append(_("Files per run must be a whole number, 1 or more."))
        if not sample_filename or not variables_json_str:
            errors.append(_("Please upload a sample file first."))
        if show_fmt and valid_time_format not in dict(format_choices):
            errors.append(_("Please choose a filename format."))

        variables = []
        if variables_json_str:
            try:
                variables = json.loads(variables_json_str)
            except (json.JSONDecodeError, ValueError):
                errors.append(_("Invalid variable data — please re-upload the file."))

        selected_names = []
        if selected_json_str:
            try:
                selected_names = json.loads(selected_json_str)
            except (json.JSONDecodeError, ValueError):
                errors.append(_("Invalid selection data — please try again."))

        unreadable = [v for v in variables if v.get("problem") and v.get("name") in selected_names]
        errors.extend(
            _("Variable '%(var)s' cannot be read: %(why)s") % {"var": v["name"], "why": v["problem"]}
            for v in unreadable
        )

        if not errors and not selected_names:
            errors.append(_("Please select at least one variable."))

        if errors:
            for e in errors:
                messages.error(request, e)
            return render(
                request,
                "georivaingestion/wizard_step3_combined.html",
                {
                    "session": session,
                    "format_choices": format_choices,
                    "format_examples": _FORMAT_EXAMPLES,
                    "accept_extensions": accept_extensions,
                    "format_label": format_label,
                    "show_filename_format": show_fmt,
                    "prefill_filename": sample_filename,
                    "prefill_variables_json": variables_json_str or "[]",
                    "prefill_selected_json": selected_json_str or "[]",
                    "prefill_format": valid_time_format,
                    "prefill_is_forecast": is_forecast,
                    "prefill_retain_past_forecasts": retain_past_forecasts,
                    "prefill_files_per_run": files_per_run,
                    "sample_max_bytes": SAMPLE_MAX_BYTES,
                    "sample_too_big": _sample_too_big(),
                    **_wizard_chrome(3),
                },
            )

        session.update(
            {
                "variables": variables,
                "selected_variable_names": selected_names,
                "sample_filename": sample_filename,
                "valid_time_format": valid_time_format,
                "is_forecast": is_forecast,
                "retain_past_forecasts": retain_past_forecasts,
                "files_per_run": files_per_run,
            }
        )
        _save_session(request, session)
        return redirect("upload_wizard_step4")

    # GET — prefill from session if navigating back
    prefill_filename = session.get("sample_filename", "")
    prefill_variables_json = json.dumps(session.get("variables", []))
    prefill_selected_json = json.dumps(session.get("selected_variable_names", []))
    prefill_format = session.get("valid_time_format", "")
    prefill_is_forecast = session.get("is_forecast", False)
    # Kept unless the operator says otherwise: a wizard default never deletes data (#851).
    prefill_retain_past_forecasts = session.get("retain_past_forecasts", True)

    return render(
        request,
        "georivaingestion/wizard_step3_combined.html",
        {
            "session": session,
            "format_choices": format_choices,
            "format_examples": _FORMAT_EXAMPLES,
            "accept_extensions": accept_extensions,
            "format_label": format_label,
            "show_filename_format": show_fmt,
            "prefill_filename": prefill_filename,
            "prefill_variables_json": prefill_variables_json,
            "prefill_selected_json": prefill_selected_json,
            "prefill_format": prefill_format,
            "prefill_is_forecast": prefill_is_forecast,
            "prefill_retain_past_forecasts": prefill_retain_past_forecasts,
            "prefill_files_per_run": session.get("files_per_run") or 1,
            "sample_max_bytes": SAMPLE_MAX_BYTES,
            "sample_too_big": _sample_too_big(),
            **_wizard_chrome(3),
        },
    )


# =============================================================================
# Step 4 — Collection setup
# =============================================================================


def setup_variables(scanned_variables, selected_names) -> list[dict]:
    """The scanned variables picked for a Collection Setup, each with its Water flag proposed
    from the file's own names, for the operator to confirm (ADR 0046 §6)."""
    return [
        {**v, "water": proposes_water(v["name"], v.get("long_name") or "", v.get("standard_name") or "")}
        for v in scanned_variables
        if v["name"] in selected_names
    ]


def check_collection_setup(collections, assignments, scanned_variables, *, catalog_id=None) -> list[str]:
    """What is wrong with a Collection Setup: the collections posted and each variable's assignment
    to one of them, against the variables the sample was scanned for. Empty when it can be saved.

    Fills in what the form leaves out as it goes: a collection's slug from its name, a derived
    variable's name from its display name, a direction's unit, the water flag. ``catalog_id``
    is the catalog they go into when it exists already, whose Variables are checked against too.
    """
    from georiva.core.models import Collection, Unit, Variable
    from georiva.core.provisioning import slug_is_valid

    errors = []
    if not collections:
        errors.append(_("Please define at least one collection."))

    new_names = {}  # slug → the new collection that has it
    for i, c in enumerate(collections):
        if not c.get("name", "").strip():
            errors.append(_("Collection %d has no name.") % (i + 1))
        if not c.get("slug", "").strip():
            c["slug"] = slugify(c.get("name", ""))
        if c.get("existing_id") is not None or not c.get("name", "").strip():
            continue
        if (c.get("time_resolution") or "") not in ("", *Collection.TimeResolution.values):
            errors.append(_("Choose a time resolution from the list for collection '%s'.") % c["name"])
        if not c["slug"]:
            errors.append(_("Collection '%s' needs a name with a Latin letter or digit in it.") % c["name"])
        elif not slug_is_valid(Collection, c["slug"]):
            errors.append(
                _("Collection '%(name)s' cannot have the slug '%(slug)s'. Choose a shorter or simpler name.")
                % {"name": c["name"], "slug": c["slug"]}
            )
        elif c["slug"] in new_names:
            # Saved, this one would be merged into the first without a word.
            errors.append(
                _("Collections '%(c1)s' and '%(c2)s' would both have the slug '%(slug)s'. Rename one of them.")
                % {"c1": new_names[c["slug"]], "c2": c["name"], "slug": c["slug"]}
            )
        else:
            new_names[c["slug"]] = c["name"]

    assigned_idxs = {a.get("collection_idx") for a in assignments}
    for i in range(len(collections)):
        if i not in assigned_idxs:
            errors.append(_("Collection '%s' has no variables assigned to it.") % collections[i].get("name", i + 1))

    for a in assignments:
        derived = a.get("derived")
        if derived:
            a["variable_name"] = derived_slug(a.get("long_name"))
            if not a["variable_name"]:
                errors.append(_("A derived variable needs a name."))
            errors.extend(validate_derived(derived, a.get("long_name") or "?"))
            file_units = {v["name"]: (v.get("units") or "").strip() for v in scanned_variables}
            u_units = file_units.get((derived.get("u_source") or "").strip(), "")
            v_units = file_units.get((derived.get("v_source") or "").strip(), "")
            if u_units and v_units and not same_unit(u_units, v_units):
                errors.append(
                    _("Variable '%(var)s': U is in %(u)s but V is in %(v)s. Both components need the same unit.")
                    % {"var": a.get("long_name") or "?", "u": u_units, "v": v_units}
                )
            if is_direction(derived.get("transform")):
                # Direction is always degrees: one unit, nothing to convert.
                a.update(unit_id=degree_unit().pk, unit_create="", units="", source_symbol="", source_unit_id=None)
        elif a.get("variable_name") and not slugify(a["variable_name"]):
            # Its slug comes from its name in the file, which nothing on the page can change.
            errors.append(
                _(
                    "File variable '%s' has no Latin letter or digit in its name, so it cannot be stored. "
                    "Leave it out, or rename it in the files."
                )
                % a["variable_name"]
            )
        var_label = a.get("variable_name", "?")
        vmin, vmax = a.get("value_min"), a.get("value_max")
        if (
            not isinstance(vmin, (int, float))
            or not isinstance(vmax, (int, float))
            or isinstance(vmin, bool)
            or isinstance(vmax, bool)
        ):
            errors.append(_("Variable '%s' needs numeric min and max values.") % var_label)
        else:
            # The rule lives on the model (ADR 0022); the wizard only
            # rewords it with the variable's label for the step summary.
            try:
                Variable.validate_value_range(vmin, vmax)
            except ValidationError:
                errors.append(_("Variable '%s': min value must be less than max.") % var_label)

        unit_id = a.get("unit_id")
        unit_create = (a.get("unit_create") or "").strip()
        output_symbol = unit_create
        if not unit_id and not unit_create:
            errors.append(_("Variable '%s' needs a unit.") % var_label)
        elif unit_create:
            try:
                validate_unit(unit_create)
            except ValidationError:
                errors.append(_("Variable '%s': unit '%s' is not a valid unit symbol.") % (var_label, unit_create))
        else:
            output = Unit.objects.filter(pk=unit_id).first()
            output_symbol = output.symbol if output else ""

        # Values are served converted from the incoming unit (ADR 0046 §4), so
        # the pair must convert — of water only when the operator says so (§6).
        a["water"] = bool(a.get("water"))
        incoming_symbol = _incoming_symbol(a)
        if derived and is_direction(derived.get("transform")):
            pass
        elif not incoming_symbol:
            errors.append(_("Variable '%s' needs its incoming unit: set the unit the file carries.") % var_label)
        elif output_symbol:
            try:
                Conversion.between(incoming_symbol, output_symbol, water=a["water"])
            except ConversionRefused as refused:
                errors.append(
                    _("Variable '%(var)s' cannot be served in %(b)s: %(why)s")
                    % {"var": var_label, "b": output_symbol, "why": refused}
                )

    # Duplicate source_name check: each variable_name must map to exactly
    # one collection per catalog (unambiguous collection resolution for
    # GRIB/NetCDF ingestion).
    source_name_to_collection = {}
    for a in assignments:
        if a.get("derived"):
            continue
        source_name = a.get("variable_name", "").strip()
        coll_idx = a.get("collection_idx")
        if not source_name or coll_idx is None or coll_idx >= len(collections):
            continue
        coll = collections[coll_idx]
        coll_slug = coll.get("slug", "").strip() or slugify(coll.get("name", ""))
        coll_name = coll.get("name", f"Collection {coll_idx + 1}")
        if source_name in source_name_to_collection:
            existing_slug, existing_name = source_name_to_collection[source_name]
            if existing_slug != coll_slug:
                errors.append(
                    _(
                        "Variable '%(var)s' is assigned to both '%(c1)s' and '%(c2)s' — "
                        "each source_name must map to exactly one collection per catalog."
                    )
                    % {"var": source_name, "c1": existing_name, "c2": coll_name}
                )
        else:
            source_name_to_collection[source_name] = (coll_slug, coll_name)

    # A derived variable's slug comes from its name: unique within its collection.
    seen_slugs = set()
    for a in assignments:
        slug = a["variable_name"] if a.get("derived") else slugify(a.get("variable_name", ""))
        key = (a.get("collection_idx"), slug)
        if a.get("derived") and key in seen_slugs:
            errors.append(_("Two variables in one collection would both be '%s'.") % slug)
        seen_slugs.add(key)

    if catalog_id:
        for a in assignments:
            idx = a.get("collection_idx")
            if not a.get("derived") or idx is None or idx >= len(collections):
                continue
            coll_slug = collections[idx].get("slug", "").strip() or slugify(collections[idx].get("name", ""))
            if Variable.objects.filter(
                collection__catalog_id=catalog_id, collection__slug=coll_slug, slug=a["variable_name"]
            ).exists():
                errors.append(
                    _("Collection '%(coll)s' already has a variable '%(slug)s'.")
                    % {"coll": collections[idx].get("name", coll_slug), "slug": a["variable_name"]}
                )

    # Also check against the Variables the catalog already has.
    if catalog_id:
        for ev in Variable.objects.filter(collection__catalog_id=catalog_id).select_related("collection"):
            for source_name, (new_slug, new_name) in source_name_to_collection.items():
                if slugify(source_name) == ev.slug and ev.collection.slug != new_slug:
                    errors.append(
                        _(
                            "Variable '%(var)s' is already assigned to collection '%(existing)s' "
                            "in this catalog — cannot also assign it to '%(new)s'."
                        )
                        % {"var": source_name, "existing": ev.collection.name, "new": new_name}
                    )
    return errors


@adds_a_feed(_push_feed)
def upload_wizard_step4(request):
    from georiva.core.models import Collection
    from georiva.core.unit_utils import units_offered_json

    session = _session(request)
    if not session.get("selected_variable_names"):
        return redirect("upload_wizard_step3")

    all_variables = session.get("variables", [])
    selected_variables = setup_variables(all_variables, session.get("selected_variable_names", []))

    catalog_name = _catalog_name_from_session(request, session)
    collection_base_name = f"{catalog_name} Collection" if catalog_name else "Collection"
    units = units_offered_json()

    def _render(prefill_collections_json="[]", prefill_assignments_json="[]"):
        return render(
            request,
            "georivaingestion/wizard_step4_collections.html",
            {
                "session": session,
                "selected_variables_json": json.dumps(selected_variables),
                "source_options_json": json.dumps(
                    [{"name": v["name"], "symbol": v.get("units", "")} for v in all_variables if not v.get("problem")]
                ),
                "degree_unit_id": degree_unit().pk,
                "collection_base_name": collection_base_name,
                "time_resolutions": Collection.TimeResolution.choices,
                "units_json": json.dumps(units),
                "prefill_collections_json": prefill_collections_json,
                "prefill_assignments_json": prefill_assignments_json,
                **_wizard_chrome(4),
            },
        )

    if request.method == "POST":
        collections_json_str = request.POST.get("collections_json", "").strip()
        assignments_json_str = request.POST.get("assignments_json", "").strip()

        errors = []
        collections = []
        assignments = []

        try:
            collections = json.loads(collections_json_str) if collections_json_str else []
        except (json.JSONDecodeError, ValueError):
            errors.append(_("Invalid collection data — please try again."))

        try:
            assignments = json.loads(assignments_json_str) if assignments_json_str else []
        except (json.JSONDecodeError, ValueError):
            errors.append(_("Invalid assignment data — please try again."))

        errors.extend(
            check_collection_setup(
                collections, assignments, session.get("variables", []), catalog_id=session.get("catalog_id")
            )
        )

        if errors:
            for e in errors:
                messages.error(request, e)
            return _render(collections_json_str or "[]", assignments_json_str or "[]")

        session.update({"collections": collections, "assignments": assignments})
        _save_session(request, session)
        return redirect("upload_wizard_step5")

    return _render(
        json.dumps(session.get("collections", [])),
        json.dumps(session.get("assignments", [])),
    )


# =============================================================================
# Step 5 — Review
# =============================================================================


@adds_a_feed(_push_feed)
def upload_wizard_step5(request):
    from georiva.core.models import Collection

    session = _session(request)
    if not session.get("assignments"):
        return redirect("upload_wizard_step4")

    catalog_display = None
    if session.get("catalog_mode") == "create":
        catalog_display = session.get("new_catalog_name")
    elif session.get("catalog_id"):
        catalog = _session_catalog(request, session)
        catalog_display = catalog.name if catalog is not None else None

    resolutions = dict(Collection.TimeResolution.choices)
    collections_display = []
    for idx, coll in enumerate(session.get("collections", [])):
        variables = [a for a in session.get("assignments", []) if a.get("collection_idx") == idx]
        collections_display.append(
            {
                "name": coll["name"],
                "slug": coll["slug"],
                "time_resolution": resolutions.get(coll.get("time_resolution"), ""),
                "variables": variables,
            }
        )

    return render(
        request,
        "georivaingestion/wizard_step5_review.html",
        {
            "session": session,
            "catalog_display": catalog_display,
            "collections_display": collections_display,
            **_wizard_chrome(5),
        },
    )


# =============================================================================
# Provision — create DB records
# =============================================================================


def _incoming_symbol(assignment: dict) -> str:
    """The symbol of the unit the file's values arrive in: the scan's, or the one the person picked."""
    from georiva.core.models import Unit

    symbol = (assignment.get("source_symbol") or assignment.get("units") or "").strip()
    if symbol:
        return symbol
    unit_id = assignment.get("source_unit_id")
    unit = Unit.objects.filter(pk=unit_id).first() if unit_id else None
    return unit.symbol if unit else ""


def _source_unit_for_assignment(assignment: dict):
    """The Unit the file's values arrive in, or None when the file did not say."""
    from georiva.core.provisioning import resolve_unit

    symbol = _incoming_symbol(assignment)
    return resolve_unit(symbol) if symbol else None


def _unit_for_assignment(assignment: dict):
    """Resolve the Unit for an assignment: existing pk or resolve/create from symbol."""
    from georiva.core.models import Unit
    from georiva.core.provisioning import resolve_unit

    if assignment.get("unit_id"):
        return Unit.objects.get(pk=assignment["unit_id"])
    symbol = (assignment.get("unit_create") or "").strip()
    if not symbol:
        raise ValueError(
            _("Variable '%s' has no unit — please revisit Collection Setup.") % assignment.get("variable_name", "?")
        )
    return resolve_unit(symbol)


def provision_collections(catalog, collections, *, new_collection_fields=None) -> dict:
    """The Collections a Collection Setup names, by their index in it: one of the catalog's
    own for an ``existing_id``, else the one its slug names, created with ``new_collection_fields``
    when the catalog has none. A time resolution it was given is kept, but never over one the
    Collection has. Called inside the caller's transaction."""
    from georiva.core.models import Collection

    found = {}
    for idx, coll_data in enumerate(collections):
        if coll_data.get("existing_id"):
            found[idx] = Collection.objects.get(catalog=catalog, pk=coll_data["existing_id"])
            continue
        resolution = coll_data.get("time_resolution") or ""
        collection, created = Collection.objects.get_or_create(
            catalog=catalog,
            slug=coll_data["slug"],
            defaults={"name": coll_data["name"], "time_resolution": resolution, **(new_collection_fields or {})},
        )
        if resolution and not created and not collection.time_resolution:
            # Only while it is still blank: another may have set it since it was read (ADR 0059 §4).
            Collection.objects.filter(pk=collection.pk, time_resolution="").update(
                time_resolution=resolution, modified=timezone.now()
            )
            collection.refresh_from_db(fields=["time_resolution", "modified"])
        found[idx] = collection
    return found


def _free_slug(collection, slug: str) -> str:
    """``slug``, or the first ``slug-2``, ``slug-3``… no Variable of the collection has."""
    from georiva.core.models import Variable

    taken = set(Variable.objects.filter(collection=collection, slug__startswith=slug).values_list("slug", flat=True))
    candidate, n = slug, 1
    while candidate in taken:
        n += 1
        candidate = f"{slug}-{n}"
    return candidate


def _what_it_reads(variable):
    """What a stored Variable reads: its file variable's name, or the two a derived one is computed
    from and how. Empty when it names no source."""
    if primary := primary_source_name(variable):
        return primary
    derived = read_derived(variable) or {}
    return tuple(derived.values()) if derived.get("u_source") else ""


def _get_or_create_variable(collection, slug, fields):
    """The collection's Variable under ``slug``, created when there is none. One there that reads
    something else is another variable whose name makes the same slug (``T.2m`` and ``T2m``): this
    one is then the collection's Variable that reads the same, or a new one under a free slug."""
    from georiva.core.models import Variable

    variable, created = Variable.objects.get_or_create(collection=collection, slug=slug, defaults=fields)
    held = "" if created else _what_it_reads(variable)
    wanted = _what_it_reads(Variable(transform_type=fields["transform_type"], sources=fields["sources"]))
    if not held or held == wanted:
        return variable
    for other in Variable.objects.filter(collection=collection).order_by("pk"):
        if _what_it_reads(other) == wanted:
            return other
    return Variable.objects.create(collection=collection, slug=_free_slug(collection, slug), **fields)


def provision_variables(collections, assignments, scanned_variables, *, fresh_slugs=False) -> list:
    """Create the Variables a Collection Setup assigns, each in ``collections[collection_idx]``:
    a file variable read as it is, or wind speed or direction from two of them. Returns them.

    By default a Variable whose slug its collection already has is left as it is: provisioning
    again must not clobber a hand-tuned one (styling, transform, ranges). One that reads another
    file variable is not that Variable, and this one gets a slug of its own. With ``fresh_slugs``
    every assignment is a new Variable, under the first slug its collection does not have.
    Called inside the caller's transaction."""
    from georiva.core.models import Variable

    scanned = {v.get("name"): v for v in scanned_variables}
    variables = []
    for assignment in assignments:
        collection = collections[assignment["collection_idx"]]
        variable_name = assignment["variable_name"]
        unit = _unit_for_assignment(assignment)
        derived = assignment.get("derived")
        if derived:
            transform = derived["transform"]
            sources = derived_sources(derived["u_source"], derived["v_source"])
        else:
            transform = Variable.TransformType.PASSTHROUGH
            sources = [source_block("primary", variable_name)]

        # The range was typed in the output unit; it is stored in the
        # unit the files carry (ADR 0046 §3).
        source_unit = _source_unit_for_assignment(assignment) or unit
        water = bool(assignment.get("water"))
        seeding = Variable(source_unit=source_unit, unit=unit, water=water)
        seeding.set_served_range(assignment["value_min"], assignment["value_max"])

        fields = {
            "name": assignment.get("long_name") or variable_name,
            "source_long_name": (assignment.get("source_long_name") or "").strip(),
            "transform_type": transform,
            # A file that names no unit is taken to hold the one chosen for it.
            "source_unit": source_unit,
            "unit": unit,
            "water": water,
            "value_min": seeding.value_min,
            "value_max": seeding.value_max,
            "sources": sources,
            # A vector computed from two fields measures neither of them.
            "standard_name": "" if derived else _standard_name(variable_name, scanned.get(variable_name), source_unit),
            # A vector computed from two fields is instant, whatever they are.
            **(INSTANT.fields() if derived else _declared_fields(scanned.get(variable_name))),
        }
        slug = slugify(variable_name)
        if fresh_slugs:
            variable = Variable.objects.create(collection=collection, slug=_free_slug(collection, slug), **fields)
        else:
            variable = _get_or_create_variable(collection, slug, fields)
        variables.append(variable)
    return variables


def _standard_name(variable_name, scanned, source_unit) -> str:
    """What a field measures: the standard name the file declares, else the one its name says (``tp``,
    ``T2``) — a field of a model's output rarely declares one (ADR 0066 §19)."""
    from georiva.harvest.standard_names import standard_name_for

    unit = source_unit.symbol if source_unit is not None else ""
    declared = (scanned or {}).get("standard_name") or ""
    return standard_name_for(FieldName.parse(variable_name).base, declared=declared, unit=unit)


@adds_a_feed(_push_feed)
def upload_wizard_provision(request):
    from georiva.core.models import Catalog
    from georiva.ingestion.models import PushFeed
    from georiva.organisations.access import require_active_org

    if request.method != "POST":
        return redirect("upload_wizard_step5")

    session = _session(request)
    if not session.get("valid_time_format"):
        messages.warning(request, _("Please complete all steps first."))
        return redirect("upload_wizard_step1")
    # The catalog may have been changed for one of another format after the sample was read.
    offered = PushFeed.ValidTimeFormat.offered_for(_catalog_format_from_session(request, session))
    if session["valid_time_format"] not in dict(offered):
        messages.error(request, _("Please choose a filename format."))
        return redirect("upload_wizard_step3")

    try:
        with transaction.atomic():
            if session.get("catalog_mode") == "create":
                catalog, _created = Catalog.objects.get_or_create(
                    organisation=require_active_org(request),
                    slug=session["new_catalog_slug"],
                    defaults={
                        "name": session["new_catalog_name"],
                        "file_format": session["new_catalog_format"],
                        "description": session.get("new_catalog_description") or "",
                    },
                )
            else:
                try:
                    # Scoped again at the point of use, not just in step 1: a
                    # wizard session outlives a switch to another organisation's
                    # host, so the stored id may no longer belong to the org this
                    # request is served for.
                    catalog = Catalog.objects.get(pk=session["catalog_id"], organisation=require_active_org(request))
                except Catalog.DoesNotExist:
                    messages.error(request, _("Selected catalog no longer exists."))
                    return redirect("upload_wizard_step1")

            # Re-validate ownership at provision time: the step-1 queryset already
            # excludes feed-claimed Catalogs, but the session may be stale (a feed
            # claimed the Catalog since) or the POST crafted. In create mode the
            # get_or_create above may also have fetched an existing claimed
            # Catalog by slug rather than creating one.
            if getattr(catalog, "data_feed", None) is not None or getattr(catalog, "push_feed", None) is not None:
                messages.error(request, _claimed_catalog_message(catalog))
                return redirect("upload_wizard_step1")

            created_collections = provision_collections(catalog, session.get("collections", []))

            hours = session.get("expected_interval_hours")
            feed = PushFeed.objects.create(
                catalog=catalog,
                name=session["feed_name"],
                is_forecast=session.get("is_forecast", False),
                valid_time_format=session["valid_time_format"],
                files_per_run=session.get("files_per_run") or 1,
                expected_interval=timedelta(hours=hours) if hours else None,
            )
            # Its collections hold the answer; a session from before the question keeps forecasts (#851).
            feed.mark_collections(retain_past_forecasts=session.get("retain_past_forecasts", True))

            provision_variables(created_collections, session.get("assignments", []), session.get("variables", []))

    except IntegrityError:
        messages.error(
            request,
            _("This catalog already has a push feed."),
        )
        return redirect("upload_wizard_step5")
    except Exception as exc:
        messages.error(request, _("Provisioning failed: %s") % exc)
        return redirect("upload_wizard_step5")

    request.session.pop(_WIZARD_SESSION_KEY, None)
    messages.success(
        request,
        _("Push feed '%s' created with %d variable(s).") % (feed.name, feed.variables().count()),
    )
    # On the new feed's page, as every wizard ends (ADR 0061 §6).
    return redirect("push_feed_page", pk=feed.pk)


def _declared_fields(scanned: dict | None) -> dict:
    """The time statistic the sample file declared of a field, as Variable
    fields: `instant` where it declared nothing (ADR 0051)."""
    scanned = scanned or {}
    statistic = scanned.get("time_statistic") or INSTANT.statistic
    window = scanned.get("statistic_window") or ""
    return {"time_statistic": statistic, "statistic_window": "" if statistic == INSTANT.statistic else window}
