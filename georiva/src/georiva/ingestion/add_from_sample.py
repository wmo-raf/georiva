"""A push feed adds a collection or a file variable after setup, from a new sample file
(ADR 0061 §6), under its Collections step.

Two pages, the New Push Feed Wizard's Sample File and Collection Setup with what the feed has
settled left out: the sample must be of the feed's catalog's format, how its files' times are
read and whether they are forecasts are the feed's already, and only the file's variables the
feed does not read yet are offered. A variable goes into one of the catalog's collections or a
new one. Saving creates the Collections and Variables as the wizard's provisioning does.

The scan is kept server-side, in a session key of this flow's own keyed by the feed: what is
offered, and what can be saved, is what the file held, never what a browser posts back.
"""

import json

from django.contrib import messages
from django.db import transaction
from django.http import JsonResponse
from django.shortcuts import redirect, render
from django.urls import reverse
from django.utils.text import slugify
from django.utils.translation import gettext as _

from georiva.core import feed_permissions
from georiva.core.unit_utils import units_offered_json
from georiva.ingestion.push_feed_tabs import get_feed

SESSION_KEY = "georiva_push_add_sample"


def _state(request, feed) -> dict:
    return request.session.get(SESSION_KEY, {}).get(str(feed.pk), {})


def _save_state(request, feed, state):
    stored = request.session.get(SESSION_KEY, {})
    stored[str(feed.pk)] = state
    request.session[SESSION_KEY] = stored


def _forget(request, feed):
    stored = request.session.get(SESSION_KEY, {})
    stored.pop(str(feed.pk), None)
    request.session[SESSION_KEY] = stored


def read_source_names(feed) -> set[str]:
    """The file variables the feed reads already, each as a variable of its own."""
    from georiva.ingestion.derived_variables import primary_source_name

    return {name for name in map(primary_source_name, feed.variables()) if name}


def _context(request, feed, label, **more):
    from georiva.core.views.feed_settings import COLLECTIONS, settings_context

    trail = [{"url": None, "label": _("Add from a sample file")}]
    if label:
        trail = [{"url": reverse("push_feed_add_sample", args=[feed.pk]), "label": _("Add from a sample file")}]
        trail.append({"url": None, "label": label})
    return {
        **settings_context(request, feed, COLLECTIONS, trail=trail, title=_("Add from a sample file")),
        **more,
    }


def push_feed_add_sample(request, pk):
    """The Sample File page: a sample of the feed's format is scanned (``push_feed_add_sample_scan``)
    and the variables the feed does not read yet are offered, to pick from."""
    from georiva.ingestion.upload_wizard_views import (
        _CATALOG_FORMAT_ACCEPT,
        _CATALOG_FORMAT_LABEL,
        SAMPLE_MAX_BYTES,
        _sample_too_big,
    )

    feed = get_feed(request, pk)
    feed_permissions.require(feed_permissions.may_change(request.user, feed))
    state = _state(request, feed)

    if request.method == "POST":
        try:
            picked = json.loads(request.POST.get("selected_variables_json") or "[]")
        except ValueError:
            picked = None
        offered = {v["name"] for v in state.get("variables", []) if not v.get("problem")}
        if not state.get("variables"):
            messages.error(request, _("Please upload a sample file first."))
        elif not isinstance(picked, list) or not picked:
            messages.error(request, _("Please select at least one variable."))
        elif not set(picked) <= offered:
            messages.error(request, _("Invalid selection data — please try again."))
        else:
            state["selected_variable_names"] = [name for name in picked if name in offered]
            _save_state(request, feed, state)
            return redirect("push_feed_add_sample_collections", pk=feed.pk)

    file_format = feed.catalog.file_format
    return render(
        request,
        "georivaingestion/push_feed_add_sample.html",
        _context(
            request,
            feed,
            None,
            scan_url=reverse("push_feed_add_sample_scan", args=[feed.pk]),
            accept_extensions=_CATALOG_FORMAT_ACCEPT.get(file_format, ""),
            format_label=_CATALOG_FORMAT_LABEL.get(file_format, file_format),
            sample_max_bytes=SAMPLE_MAX_BYTES,
            sample_too_big=_sample_too_big(),
            prefill={
                "sample_filename": state.get("sample_filename", ""),
                "variables": state.get("variables", []),
                "already_read": state.get("already_read", []),
                "selected": state.get("selected_variable_names", []),
            },
        ),
    )


def push_feed_add_sample_scan(request, pk):
    """Scan an uploaded sample for the feed: refused unless of its catalog's format. Answers
    with the file's variables the feed does not read yet, and names the ones it does."""
    from georiva.ingestion.upload_wizard_views import scan_sample

    feed = get_feed(request, pk)
    feed_permissions.require(feed_permissions.may_change(request.user, feed))
    if request.method != "POST":
        return JsonResponse({"error": "Method not allowed"}, status=405)

    scan = scan_sample(request.FILES.get("sample_file"), file_format=feed.catalog.file_format)
    if "error" in scan:
        return JsonResponse({"error": scan["error"]})

    read = read_source_names(feed)
    new = [v for v in scan["variables"] if v["name"] not in read]
    already = [v["name"] for v in scan["variables"] if v["name"] in read]
    if not new:
        return JsonResponse({"error": str(_("This feed already reads every variable in this file."))})

    _save_state(
        request,
        feed,
        {
            "sample_filename": scan["sample_filename"],
            "scanned": scan["variables"],
            "variables": new,
            "already_read": already,
        },
    )
    return JsonResponse({"variables": new, "already_read": already, "sample_filename": scan["sample_filename"]})


def _new_collection_fields(feed) -> dict:
    """A new collection is a forecast exactly when the feed is one, as the wizard set its
    collections; it keeps its past forecasts as the feed's collections do, or, when they do not
    agree or there are none, keeps them: a default never deletes data (#851). A derived product's
    output in the feed's catalog has no say."""
    kept = set(feed.filled_collections().values_list("retain_past_forecasts", flat=True))
    return {"is_forecast": feed.is_forecast, "retain_past_forecasts": kept.pop() if len(kept) == 1 else True}


def _check_collections(feed, collections) -> list[str]:
    """Settle the posted collections against the catalog: one it has is named by its id and takes
    its own name and slug; a new one's slug, from its name, must be one the catalog does not have."""
    from georiva.core.models import Collection

    catalog_collections = {c.pk: c for c in Collection.objects.filter(catalog=feed.catalog)}
    taken = {c.slug for c in catalog_collections.values()}
    errors = []
    for coll in collections:
        if coll.get("existing_id") is not None:
            try:
                existing = catalog_collections.get(int(coll["existing_id"]))
            except (TypeError, ValueError):
                existing = None
            if existing is None:
                errors.append(_("Choose one of the feed's collections."))
                continue
            coll.update(existing_id=existing.pk, name=existing.name, slug=existing.slug)
            continue
        name = (coll.get("name") or "").strip()
        coll["name"], coll["slug"] = name, slugify(name)
        if not coll["slug"]:
            continue  # check_collection_setup says so, and when two new ones have one slug
        if coll["slug"] in taken:
            errors.append(
                _("This feed already has a collection '%(slug)s'. Choose it instead, or name the new one differently.")
                % {"slug": coll["slug"]}
            )
    return errors


def _already_added(feed, collections, assignments) -> list[str]:
    """The posted variables the feed has by now, by name: file variables it reads, and wind speeds
    or directions their collection already computes from the same two. The page offered none of
    the first, so they were added since it was loaded, most likely by this same form sent twice.
    ``collections`` have been through ``_check_collections``, which settles their slugs."""
    from georiva.ingestion.derived_variables import read_derived

    read = read_source_names(feed)
    computed = {
        (v.collection.slug, d["transform"], d["u_source"], d["v_source"])
        for v in feed.variables().select_related("collection")
        if (d := read_derived(v))
    }
    added = []
    for a in assignments:
        if d := a.get("derived"):
            slug = collections[a["collection_idx"]].get("slug")
            u, v = (d.get("u_source") or "").strip(), (d.get("v_source") or "").strip()
            if (slug, d.get("transform"), u, v) in computed:
                added.append(a.get("long_name") or "?")
        elif a["variable_name"] in read:
            added.append(a["variable_name"])
    return added


def push_feed_add_sample_collections(request, pk):
    """The Collection Setup page: each picked variable into one of the feed's collections or a
    new one, with its name, units, water flag and range; and wind speed or direction from two of
    the file's variables. Saving creates them all or none, and once: a second submission of the
    same variables adds nothing."""
    from georiva.core.models import Collection
    from georiva.ingestion.derived_variables import degree_unit
    from georiva.ingestion.models import PushFeed
    from georiva.ingestion.upload_wizard_views import (
        check_collection_setup,
        provision_collections,
        provision_variables,
        setup_variables,
    )

    feed = get_feed(request, pk)
    feed_permissions.require(feed_permissions.may_change(request.user, feed))
    state = _state(request, feed)
    if not state.get("selected_variable_names"):
        return redirect("push_feed_add_sample", pk=feed.pk)

    scanned = state.get("scanned", [])
    picked = setup_variables(state.get("variables", []), state["selected_variable_names"])
    prefill = {"collections": [], "assignments": []}

    if request.method == "POST":
        errors = []
        try:
            collections = json.loads(request.POST.get("collections_json") or "[]")
            assignments = json.loads(request.POST.get("assignments_json") or "[]")
        except ValueError:
            collections, assignments = None, None
        if not all(
            isinstance(posted, list) and all(isinstance(item, dict) for item in posted)
            for posted in (collections, assignments)
        ):
            errors.append(_("Invalid collection data — please try again."))
            collections, assignments = [], []
        prefill = {"collections": collections, "assignments": assignments}

        names = {v["name"] for v in picked}
        if any(not a.get("derived") and a.get("variable_name") not in names for a in assignments):
            errors.append(_("Invalid assignment data — please try again."))
        if any(
            not isinstance(a.get("collection_idx"), int) or not 0 <= a["collection_idx"] < len(collections)
            for a in assignments
        ):
            errors.append(_("Choose a collection for every variable."))
        with transaction.atomic():
            # One submission of a feed at a time: a double click sends two, and the second must
            # see what the first added.
            PushFeed.objects.select_for_update().get(pk=feed.pk)
            collection_errors = _check_collections(feed, collections)
            if not errors and (added := _already_added(feed, collections, assignments)):
                _forget(request, feed)
                messages.info(
                    request,
                    _("'%(feed)s' already reads %(variables)s, so nothing more was added.")
                    % {"feed": feed.name, "variables": ", ".join(added)},
                )
                return redirect("push_feed_settings_collections", pk=feed.pk)
            errors.extend(collection_errors)
            # Variables of the catalog are not checked by slug: the feed reads none of these files'
            # variables yet, and a slug its collection has already is made free as it is saved.
            errors.extend(check_collection_setup(collections, assignments, scanned))

            if not errors:
                found = provision_collections(
                    feed.catalog, collections, new_collection_fields=_new_collection_fields(feed)
                )
                feed.mark_collections()
                variables = provision_variables(found, assignments, scanned, fresh_slugs=True)
        if not errors:
            _forget(request, feed)
            messages.success(request, _added_message(feed, collections, found, variables))
            return redirect("push_feed_settings_collections", pk=feed.pk)
        for error in errors:
            messages.error(request, error)

    return render(
        request,
        "georivaingestion/push_feed_add_sample_collections.html",
        _context(
            request,
            feed,
            _("Collections"),
            setup={
                "selected_variables": picked,
                "source_options": [
                    {"name": v["name"], "symbol": v.get("units", "")} for v in scanned if not v.get("problem")
                ],
                "existing": [{"id": c.pk, "name": c.name, "slug": c.slug} for c in feed.collections().order_by("name")],
                "collection_base": f"{feed.catalog.name} Collection",
                "units": units_offered_json(),
                "prefill_collections": prefill["collections"],
                "prefill_assignments": prefill["assignments"],
            },
            degree_unit_id=degree_unit().pk,
            time_resolutions=Collection.TimeResolution.choices,
            sample_filename=state.get("sample_filename", ""),
        ),
    )


def _added_message(feed, collections, found, variables) -> str:
    new = [found[i].name for i, coll in enumerate(collections) if coll.get("existing_id") is None]
    added = ", ".join(f"{v.name} ({v.collection.name})" for v in variables)
    if new:
        return _("Added to '%(feed)s': new collection %(collections)s; variables %(variables)s.") % {
            "feed": feed.name,
            "collections": ", ".join(new),
            "variables": added,
        }
    return _("Added to '%(feed)s': variables %(variables)s.") % {"feed": feed.name, "variables": added}
