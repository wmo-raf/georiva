"""A Harvest feed's own Settings steps (ADR 0061 §2): its Upstream, and what each of its
Variables is read from, with "Add from the catalog" under it (§6). Its Schedule is
``data_feed_edit``; its Catalog and Collection are the steps every feed has
(``core.views.feed_settings``)."""

import time

from django.contrib import messages
from django.db import transaction
from django.shortcuts import get_object_or_404, redirect, render
from django.urls import reverse
from django.utils.translation import gettext as _

from georiva.core import feed_permissions
from georiva.core.models import Variable
from georiva.core.models.variable import VECTOR_TRANSFORMS
from georiva.organisations.access import scoped_queryset

from .models import HarvestFeed, vectors_over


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
            "may_change": feed_permissions.may_change(request.user, feed),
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
            "may_change": feed_permissions.may_change(request.user, feed),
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
    # The feed's to change, not the Collection's.
    editable = feed_permissions.editable_or_read_only(request, feed, form)
    if request.method == "POST" and form.is_valid():
        row = form.save()
        _say_mapped(request, feed, variable, form.was, row)
        if row is None and variable.transform_type in VECTOR_TRANSFORMS:
            # A vector has no Mapping tab once it is not mapped (ADR 0048).
            return redirect("harvest_settings_variables", pk=feed.pk)
        return redirect(frame.return_url("mapping"))
    return frame.render(
        request,
        "georivaharvest/settings_variable_mapping.html",
        "mapping",
        {"form": form, "editable": editable, "cancel_url": frame.cancel_url(), "harvest": feed},
    )


def _say_mapped(request, feed, variable, was, row) -> None:
    """Tell the operator what saving a Variable's mapping changed, and harvest again where what was
    harvested before is to follow it (#1077). ``was`` is what it was read from
    (``VariableMapping.read_from``), None when it was not; ``row`` is its mapping now."""
    from georiva.core.storage.asset_location import remote_q

    vector = variable.transform_type in VECTOR_TRANSFORMS
    if row is None:
        if vector:
            messages.success(request, _("“%s” is computed from its two parts again.") % variable.name)
            if was:
                transaction.on_commit(feed.run_now)
            return
        messages.success(request, _("“%s” is no longer harvested.") % variable.name)
        if feed.is_store and was and (over := vectors_over(variable.collection, was["field"])):
            messages.warning(
                request,
                _(
                    "%(names)s cannot be computed without it. If the store has it under another name, "
                    "map it to that instead of unmapping it."
                )
                % {"names": _quoted(over)},
            )
        return

    messages.success(request, _("“%(name)s” is now read from %(key)s.") % {"name": variable.name, "key": row.field_key})
    if was == row.read_from:
        return
    transaction.on_commit(feed.run_now)
    if was is None or was["field"] == row.field_key:
        return
    if feed.is_store and (over := vectors_over(variable.collection, row.field_key)):
        messages.info(request, _("%(names)s is now computed from it too.") % {"names": _quoted(over)})
        apart = [vector for vector in over if not vector.vector_components.one_selection]
        if apart:
            messages.warning(
                request,
                _("%(names)s is not harvested until both its parts are read at the same values. Change the other too.")
                % {"names": _quoted(apart)},
            )
    if variable.assets.filter(harvested_by=feed).exclude(remote_q()).exists():
        messages.warning(
            request,
            _("Its files already copied into GeoRiva's storage stay as they are, read from %s.") % was["field"],
        )


def _quoted(variables) -> str:
    return ", ".join(f"“{variable.name}”" for variable in variables)


# ── Add from the catalog: Variables after setup, from a fresh survey (ADR 0061 §6) ──

_ADD_KEY = "georiva_harvest_add"

#: How many surveys of one feed's Upstream a session keeps open to add from: one per tab, near enough.
_OPEN_ADDS = 5


def harvest_add_variables(request, pk):
    """Add Variables to a feed from its Upstream after setup (ADR 0061 §6), with
    the wizard's own picker over a fresh survey; offered only what the feed
    does not read yet.

    As "Re-check upstream" does (#695), opening the page starts a survey off
    the request and sends the operator to it by its token (`?check=`); that
    page waits for it, and reloading it starts nothing. What was read of a
    store's fields to colour them by is kept in the session under the token.
    Saving acts on the survey the page showed; a check this session did not
    open is never saved."""
    from . import background_survey
    from .wizard_views import _wait_for

    feed = _harvest(request, pk)
    feed_permissions.require(feed_permissions.may_change(request.user, feed))
    here = reverse("harvest_add_variables", kwargs={"pk": feed.pk})
    checks = request.session.get(_ADD_KEY, {})
    opened = checks.get(str(feed.pk), {})
    token = request.GET.get("check")

    if not token:
        token = background_survey.start(feed.upstream_url, feed.upstream_collection_id, feed.store_href)
        opened = {**opened, token: {"since": time.time()}}
        checks[str(feed.pk)] = dict(sorted(opened.items(), key=lambda check: check[1]["since"])[-_OPEN_ADDS:])
        request.session[_ADD_KEY] = checks
        return redirect(f"{here}?check={token}")
    if token not in opened:
        messages.error(request, _("That check of the catalog was not started here. GeoRiva is checking it again."))
        return redirect(here)

    wait = _wait_for(token, opened[token]["since"])
    if wait.found is None:
        if request.method == "POST":
            # Never saved blind: a save acts on a survey the operator was shown.
            if wait.running:
                messages.error(request, _("The catalog is still being checked, so nothing was added yet."))
                return redirect(f"{here}?check={token}")
            messages.error(request, _("That check of the catalog is no longer kept, so nothing was added."))
            return redirect(here)
        if wait.error:
            messages.error(request, wait.error)
        return render(
            request,
            "georivaharvest/settings_add_checking.html",
            {**_add_chrome(request, feed), "harvest": feed, "wait": wait, "again": here, "check": token},
        )

    found = wait.found
    refusal = _add_refusal(feed, found)
    if refusal:
        return render(
            request,
            "georivaharvest/settings_add_refused.html",
            {
                **_add_chrome(request, feed),
                "harvest": feed,
                "reason": refusal,
                "recheck_url": reverse("harvest_recheck_upstream", kwargs={"pk": feed.pk}),
            },
        )

    if feed.is_store:
        return _add_fields(request, feed, found, opened[token], token)
    return _add_images(request, feed, found, token)


def harvest_add_variables_read(request, pk):
    """Read one map of each field ticked on "Add from the catalog" for a store
    feed, as the operator ticks it: the wizard's own read (`read_fields_answer`)."""
    from django.http import JsonResponse

    from .wizard_views import _wait_for, read_fields_answer

    feed = _harvest(request, pk)
    feed_permissions.require(feed_permissions.may_change(request.user, feed))
    opened = request.session.get(_ADD_KEY, {}).get(str(feed.pk), {})
    token = request.GET.get("check")
    if request.method != "POST" or token not in opened:
        return JsonResponse({"error": _("This check of the catalog was not started here.")}, status=409)
    found = _wait_for(token, opened[token]["since"]).found
    if found is None or not feed.is_store or _add_refusal(feed, found):
        return JsonResponse({"error": _("There is no data store to read from.")}, status=409)
    work = _store_work(feed, found, opened[token])
    keep = _keep_samples(request, feed, token, work)
    return read_fields_answer(request, work, keep, pinned=set(feed.pinned_chunk_locations))


def _keep_samples(request, feed, token: str, work: dict):
    """The `keep()` of a read to add from: what was read is kept with its check, in the
    session as it stands once the read has ended (another tab may have moved it on)."""
    from .wizard_views import read_session_again, samples_read

    before = dict(work["samples"])

    def keep() -> bool:
        read_session_again(request)
        checks = request.session.get(_ADD_KEY, {})
        check = checks.get(str(feed.pk), {}).get(token)
        if check is not None:
            check["samples"] = samples_read(check.get("samples") or {}, before, work["samples"])
            request.session[_ADD_KEY] = checks
        return True

    return keep


def _add_chrome(request, feed) -> dict:
    """A page under the feed's Images and files (or Maps and places) step."""
    from georiva.core.views.feed_settings import VARIABLES, settings_context

    label = _("Add from the catalog")
    return settings_context(request, feed, VARIABLES, trail=[{"url": None, "label": label}], title=label)


def _add_refusal(feed, found) -> str:
    """Why nothing can be added from what the survey found, or "": the collection
    is no longer published the way the feed was set up for, or — a store — the
    feed's harvests are stopped or the store moved, either of which a saved
    "Check the catalog again" settles first."""
    if not found.harvestable or found.shape.value != feed.upstream_shape:
        return found.reason or _("This collection is no longer published the way it was when this feed was set up.")
    if feed.upstream_refusal:
        return _(
            "This feed's harvests are stopped, so nothing added would be shown: %(why)s The collection can be used "
            "again now. Check the catalog again and save, then add from it."
        ) % {"why": feed.upstream_refusal}
    if feed.is_store and found.store.href != feed.store_href:
        return _("This collection's data has moved. Check the catalog again to follow it, then add from it.")
    return ""


def _already(feed) -> list[str]:
    """The names of the Variables the feed reads already, for the page to say so."""
    rows = feed.variable_mappings.select_related("variable").order_by("variable__name")
    return [row.variable.name for row in rows]


def _close_adds(request, feed) -> None:
    """Saving closes every survey of the feed this session has open to add from."""
    checks = request.session.get(_ADD_KEY, {})
    if checks.pop(str(feed.pk), None) is not None:
        request.session[_ADD_KEY] = checks


def _place_is_pinned(feed, location: dict) -> bool:
    """Whether the feed reads files from `location` already."""
    if location["bucket"]:
        return feed.pinned_buckets.get(location["bucket"]) == location["host"]
    return location["host"] in feed.allowed_asset_hosts


def _added(request, feed, made) -> None:
    """Tell the operator what was added; harvest it now."""
    names = ", ".join(f"“{variable.name}”" for variable in made)
    messages.success(
        request,
        _("Added %(names)s. GeoRiva is looking at the catalog again to show them.") % {"names": names},
    )
    transaction.on_commit(feed.run_now)
    _close_adds(request, feed)


# ── For a feed of images ──


def _image_survey(feed, found) -> dict:
    """The survey as the wizard keeps it, with each image the feed reads already
    marked `read`, which is not offered, and each place it reads files from
    already not asked about again. Neither is taken out: the page's boxes are
    numbered by place in this list, and a Variable mapped while the page is
    open must not shift them onto something else (#1077)."""
    from . import background_survey

    survey = background_survey.as_session(found)
    read = {row.asset_key for row in feed.variable_mappings.all()}
    for asset in survey["assets"]:
        asset["read"] = asset["key"] in read
    for location in survey["locations"]:
        if _place_is_pinned(feed, location):
            location.update(pinned=True, asked=location["proposed"], proposed=False)
    return survey


def _add_images(request, feed, found, token):
    from .setup import SetupRefused, add_harvest_variables
    from .wizard_views import _seen, image_pins, image_step_context, planned_images, settle_images

    survey = _image_survey(feed, found)
    posted = request.POST if request.method == "POST" else None
    if posted is not None:
        chosen, confirmed, errors = settle_images(survey, posted, _("Choose at least one to add."))
        if not errors:
            buckets, hosts = image_pins(chosen, confirmed)
            try:
                made = add_harvest_variables(
                    feed,
                    planned_images(chosen),
                    pinned_buckets=buckets,
                    asset_hosts=hosts,
                    surveyed_assets=_seen(found.assets),
                )
            except SetupRefused as refused:
                errors = [str(refused)]
        if not errors:
            _added(request, feed, made)
            return redirect("harvest_settings_variables", pk=feed.pk)
        for error in errors:
            messages.error(request, error)

    context = image_step_context(survey, posted)
    return render(
        request,
        "georivaharvest/settings_add_images.html",
        {
            **_add_chrome(request, feed),
            **context,
            "harvest": feed,
            "check": token,
            "already": _already(feed),
            "anything": any(row["readable"] for row in context["rows"]),
            "cancel_url": reverse("harvest_settings_variables", kwargs={"pk": feed.pk}),
        },
    )


# ── For a feed over an Upstream store ──


def _store_work(feed, found, opened: dict) -> dict:
    """What the wizard's fields picker works on, for a feed that exists: the
    survey with what the feed reads already marked and so not offered — an
    array whose every value it reads, or one value of an extra axis — in its
    place still, as an image is (`_image_survey`); the store's own place not asked about again when the feed
    reads from it, and what was read of each field so far."""
    from . import background_survey

    survey = background_survey.as_session(found)
    read = {row.field_key for row in feed.variable_mappings.all()}
    for array in survey["store"]["arrays"]:
        if array["offered"]:
            array["read"] = _mark_read_values(array, read) if array["selectable"] else array["path"] in read
    own = survey["locations"][0] if survey["locations"] else None
    if own is not None and own["proposed"] and _place_is_pinned(feed, own):
        own.update(pinned=True, proposed=False)
    return {
        "upstream_url": feed.upstream_url,
        "survey": survey,
        "samples": dict(opened.get("samples") or {}),
        "read": read,
    }


def _mark_read_values(array: dict, read: set[str]) -> bool:
    """Whether the feed reads an array with extra axes at every value; where it
    has one such axis, the values it reads are marked on it (`read`). With
    several axes, each is kept whole, and a combination read already is refused on save."""
    from georiva.core.selection import field_key, selection_of, split_field_key

    axes = array["selectable"]
    if len(axes) != 1:
        combinations = 1
        for axis in axes:
            combinations *= len(axis["values"])
        mine = sum(1 for key in read if split_field_key(key)[0] == array["path"] and split_field_key(key)[1])
        return mine >= combinations
    axis = axes[0]
    axis["read"] = [
        value for value in axis["values"] if field_key(array["path"], selection_of({axis["name"]: value})) in read
    ]
    return len(axis["read"]) == len(axis["values"])


def _add_fields(request, feed, found, opened: dict, token):
    from .setup import SetupRefused, add_harvest_variables
    from .wizard_views import (
        _republish,
        _seen_arrays,
        planned_fields,
        settle_store_fields,
        store_pins,
        store_step_context,
    )

    work = _store_work(feed, found, opened)
    pinned = set(feed.pinned_chunk_locations)
    posted = request.POST if request.method == "POST" else None
    if posted is not None:
        choice = settle_store_fields(
            request, work, _keep_samples(request, feed, token, work), _("Choose at least one to add."), pinned
        )
        if choice is not None:
            twice = [field["name"] for field in choice["chosen"] if field["key"] in work["read"]]
            try:
                if twice:
                    raise SetupRefused(_("This feed reads %(names)s already. Untick it.") % {"names": ", ".join(twice)})
                work.update(choice)
                buckets, hosts = store_pins(choice["confirmed"])
                made = add_harvest_variables(
                    feed,
                    planned_fields(work),
                    pinned_buckets=buckets,
                    asset_hosts=hosts,
                    pinned_chunk_locations={
                        place: region for place, region in choice["chunk_places"].items() if place not in pinned
                    },
                    surveyed_assets=_seen_arrays(found.store.arrays),
                )
            except SetupRefused as refused:
                messages.error(request, str(refused))
            else:
                # The tile server reads each of the feed's maps with its places (ADR 0044 §9).
                transaction.on_commit(lambda: _republish(feed))
                _added(request, feed, made)
                return redirect("harvest_settings_variables", pk=feed.pk)

    context = store_step_context(work, posted, pinned)
    read_url = reverse("harvest_add_variables_read", kwargs={"pk": feed.pk})
    return render(
        request,
        "georivaharvest/settings_add_fields.html",
        {
            **_add_chrome(request, feed),
            **context,
            "harvest": feed,
            "check": token,
            "already": _already(feed),
            "anything": bool(context["rows"]),
            "read_url": f"{read_url}?check={token}",
            "cancel_url": reverse("harvest_settings_variables", kwargs={"pk": feed.pk}),
        },
    )
