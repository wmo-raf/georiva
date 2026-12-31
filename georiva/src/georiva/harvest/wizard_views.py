"""
The Harvest Feed Wizard: a Harvest feed from an Upstream's address, and nothing
else an operator must already know (ADR 0042 §2).

Five steps: the catalog's address; pick a collection; what the Upstream survey
found; choose which images to show and confirm where their files are read
from; schedule and save. The survey does the knowing — collection ids, asset
keys, hosts and buckets are found, never typed — and the wizard stops at step 3
for a collection that cannot be harvested, saying why.

The same five steps set a feed up from an Upstream store (ADR 0044 §1). Step 4
then offers the store's fields in place of images, asks about each place its
data lives in turn, and reads one map of each chosen field with the places
confirmed and no others: that read is where a Variable's value range comes
from and the proof that the store can be read at all (§11, §12). Step 5 gives
a forecast store a Rolling window (§7). Its first harvest starts as it is
saved, like any other feed's, and its maps can be shown as their steps are listed.

A collection's survey runs off the request, and step 3 waits for it, saying
what it is waiting on: opening a large store takes longer than a web request
should (#667). What a survey learnt is kept for the rest of the wizard
session, so going back a step or reloading one does not read the Upstream
again; "Re-check upstream" on a feed always reads afresh.

A session holds one wizard, whatever number of tabs it is open in. So the forms
of steps 4 and 5 say what they were opened on, and one sent after the wizard has
moved on is refused: a page saves what it shows or nothing (#1077).

What an operator reads here is in their words: no "STAC", "S3" or "COG", and
of a store no "Zarr", "chunk" or "codec".
"""

import hashlib
import itertools
import json
import re
import time
from collections import Counter
from dataclasses import asdict, dataclass
from dataclasses import field as dataclass_field
from datetime import UTC, datetime, timedelta
from urllib.parse import urlsplit

from django.contrib import messages
from django.db import IntegrityError, transaction
from django.http import JsonResponse
from django.shortcuts import get_object_or_404, redirect, render
from django.template.loader import render_to_string
from django.urls import reverse
from django.utils.text import slugify
from django.utils.translation import gettext as _
from django.views.decorators.http import require_POST
from wagtail.admin import messages as admin_messages

# The Push Feed Wizard's Sample File needs the same two things of a scanned
# variable — a Unit for its unit string, and bounds rounded outward — and has them.
from georiva.core import feed_permissions
from georiva.core.feed_permissions import adds_a_feed
from georiva.core.selection import chooses, described, field_key, selection_of
from georiva.core.time_statistic import INSTANT, PRECEDING_INTERVAL, RUN_START, SINCE_RESET, Declared
from georiva.core.unit_utils import Conversion, ConversionRefused, proposes_water, units_offered
from georiva.ingestion.upload_wizard_views import _nice_bounds, _resolve_unit
from georiva.organisations.access import require_active_org, scoped_queryset

from . import background_survey
from .asset_hosts import WEB, AssetHostAllowlist, chunk_place
from .forms import fixed_field_problem
from .models import DEFAULT_ROLLING_WINDOW_DAYS, MAX_ROLLING_WINDOW_DAYS
from .setup import FeedPlan, PlannedVariable, SetupRefused, provision_harvest_feed
from .survey import Shape, collection_card, reason_for, survey_catalog
from .upstream import StoreField, UpstreamTimedOut, UpstreamUnreachable

_SESSION_KEY = "georiva_harvest_wizard"

STEP_LABELS = [
    _("Catalog address"),
    _("Collection"),
    _("What was found"),
    _("Images and files"),
    _("Schedule and save"),
]

#: How often a feed looks for what is new, as an operator chooses it.
CADENCES = [
    (360, _("Every 6 hours")),
    (720, _("Twice a day")),
    (1440, _("Once a day")),
    (10080, _("Once a week")),
]
DEFAULT_CADENCE = 1440
#: A store's: a forecast has several runs a day, each arriving step by step
#: over hours, and asking which steps it holds costs one small read (#685).
STORE_CADENCES = [
    (15, _("Every 15 minutes")),
    (30, _("Every 30 minutes")),
    (60, _("Every hour")),
    (180, _("Every 3 hours")),
    *CADENCES,
]
DEFAULT_STORE_CADENCE = 60


def _cadences(store) -> list[tuple[int, str]]:
    """The cadences an operator may choose from for this feed."""
    return STORE_CADENCES if store else CADENCES


def _default_cadence(store) -> int:
    """The cadence chosen for an operator who chooses none."""
    return DEFAULT_STORE_CADENCE if store else DEFAULT_CADENCE


def _chrome(step, *, store=False):
    labels = list(STEP_LABELS)
    if store:
        labels[3] = _("Maps and places")
    label = labels[step - 1]
    return {
        "breadcrumbs_items": [
            {"url": reverse("wagtailadmin_home"), "label": _("Home")},
            {"url": reverse("feed_list"), "label": _("Feeds")},
            {"url": None, "label": _("Show data from an online catalog — %s") % label},
        ],
        "header_title": _("Show data from an online catalog — %s") % label,
        "header_icon": "globe",
        "step": step,
        "step_labels": labels,
    }


def _session(request):
    return request.session.get(_SESSION_KEY, {})


def _save(request, data):
    request.session[_SESSION_KEY] = data


def read_session_again(request) -> None:
    """Take up the session as it is kept now. Another tab may have changed it while this
    request read an Upstream, which can take a minute, and saving writes all of it."""
    now = request.session.load()
    request.session.clear()
    request.session.update(now)


def samples_read(kept: dict, before: dict, after: dict) -> dict:
    """The samples `kept` in the session now, with what one read changed of them: the
    read began with `before` and ended with `after`."""
    dropped = set(before) - set(after)
    changed = {key: sample for key, sample in after.items() if before.get(key) != sample}
    return {**{key: sample for key, sample in kept.items() if key not in dropped}, **changed}


# ── Which page a form was sent from: several tabs share one wizard (#1077) ──

#: What was chosen on step 4, and step 5 shows.
_CHOICES = ("chosen", "vectors", "confirmed", "chunk_places", "declined_places")


def _shown_by(session: dict, *, choices: bool = False) -> str:
    """A mark of what a page shows: the collection's survey and, with `choices`, what was
    chosen of it on step 4. Empty when no collection was surveyed."""
    if not session.get("survey"):
        return ""
    shown = [session.get(key) for key in ("upstream_url", "collection_id", "survey", *(_CHOICES if choices else ()))]
    return hashlib.sha256(json.dumps(shown, sort_keys=True).encode()).hexdigest()


def _page_marks(session: dict, *, choices: bool = False) -> dict:
    """What a form says of the page it is on (`includes/wizard_page.html`)."""
    return {
        "wizard_page": _shown_by(session, choices=choices),
        "wizard_collection": session.get("collection_id", ""),
    }


def _sent_from_another(request, session: dict, *, choices: bool = False) -> bool:
    """Whether a posted form was opened on something else than the wizard now has open."""
    shown = _shown_by(session, choices=choices)
    return not shown or request.POST.get("wizard_page") != shown


def _moved_on(request, session: dict) -> str:
    """What became of the wizard since the posted page was opened, for the operator."""
    now = session.get("checking") or (session if session.get("survey") else None)
    if now is None:
        return _("Nothing was saved: this wizard was finished, or started again, in another tab or window.")
    page_id = request.POST.get("wizard_collection", "")
    if page_id == now["collection_id"]:
        return _(
            "Nothing was saved: what is set up here for “%(now)s” was changed in another tab or window after this "
            "page was opened. It is shown now as it stands. Look it over, then continue."
        ) % {"now": now["collection_title"]}
    page = next((card["title"] or page_id for card in session.get("collections", []) if card["id"] == page_id), "")
    if not page:
        return _(
            "Nothing was saved: that page was for another collection. “%(now)s” was opened in another tab or window "
            "since, and is shown now. The wizard sets up one collection at a time."
        ) % {"now": now["collection_title"]}
    return _(
        "Nothing was saved: that page was for “%(page)s”. “%(now)s” was opened in another tab or window since, and is "
        "shown now. The wizard sets up one collection at a time: finish “%(now)s”, then set up “%(page)s”. Choosing "
        "“%(page)s” now drops what was chosen for “%(now)s”."
    ) % {"page": page, "now": now["collection_title"]}


def _say_moved_on(request, session: dict) -> None:
    """Tell the operator the page they sent was not saved and why, with somewhere to go from there."""
    if session.get("collections"):
        button = admin_messages.button(reverse("harvest_wizard_step2"), _("Choose a collection"))
    else:
        button = admin_messages.button(reverse("feed_list"), _("See your feeds"))
    admin_messages.error(request, _moved_on(request, session), buttons=[button])


def _client(url: str):
    from .models import HarvestFeed

    return HarvestFeed(upstream_url=url).survey_client()


def _unreadable(why) -> str:
    if isinstance(why, UpstreamTimedOut):
        return _too_slow(why)
    return _(
        "This catalog could not be read: %(why)s. GeoRiva can only show catalogs that can be read without an account."
    ) % {"why": why}


def _too_slow(why) -> str:
    return _(
        "The catalog took too long to answer (%(why)s). Nothing was set up. A busy catalog often answers when "
        "asked again a moment later: try again."
    ) % {"why": why}


# ── Step 1: the catalog's address ───────────────────────────────────────────


def _harvest_feed():
    from georiva.harvest.models import HarvestFeed

    return HarvestFeed


@adds_a_feed(_harvest_feed)
def harvest_wizard_step1(request):
    require_active_org(request)
    session = _session(request)
    address = session.get("upstream_url", "")

    retry = False
    if request.method == "POST":
        address = request.POST.get("upstream_url", "").strip().rstrip("/")
        if address == session.get("upstream_url") and session.get("collections"):
            # Read already in this wizard session: what was found there still stands.
            return redirect("harvest_wizard_step2")
        error, found, retry = _survey_address(address)
        if error:
            messages.error(request, error)
        else:
            # A new address is a new start: nothing found at another one carries over.
            _save(
                request,
                {
                    "upstream_url": address,
                    "collections": [collection_card(c) for c in found.collections],
                    "described": found.described,
                },
            )
            return redirect("harvest_wizard_step2")

    return render(
        request, "georivaharvest/wizard_step1_address.html", {"address": address, "retry": retry, **_chrome(1)}
    )


def _survey_address(address: str):
    """`(error, None, whether trying again may help)` or `(None, the catalog's
    survey, False)` for the address an operator gave."""
    parts = urlsplit(address)
    if parts.scheme not in ("http", "https") or not parts.hostname:
        return _("Please give the catalog's web address, starting with https://."), None, False
    try:
        found = survey_catalog(_client(address))
    except UpstreamUnreachable as why:
        return _unreadable(why), None, isinstance(why, UpstreamTimedOut)
    if not found.collections:
        return (reason_for(Shape.NO_API) if not found.has_api else _("This catalog lists no collections.")), None, False
    return None, found, False


# ── Step 2: pick a collection ───────────────────────────────────────────────


@adds_a_feed(_harvest_feed)
def harvest_wizard_step2(request):
    require_active_org(request)
    session = _session(request)
    if not session.get("collections"):
        return redirect("harvest_wizard_step1")

    if request.method == "POST":
        collection_id = request.POST.get("collection_id", "")
        chosen = next((c for c in session["collections"] if c["id"] == collection_id), None)
        if chosen is None:
            messages.error(request, _("Please choose a collection."))
        else:
            title = chosen["title"] or collection_id
            known = session.get("surveys", {}).get(collection_id)
            if session.get("checking", {}).get("collection_id") == collection_id:
                # Already being surveyed: the wait goes on, and nothing is asked twice.
                pass
            elif known is not None:
                # Surveyed already in this wizard session: not read again.
                _choose(session, collection_id, title, known)
            else:
                _forget_choices_unless(session, collection_id)
                session.pop("survey", None)
                session["checking"] = {
                    "token": background_survey.start(session["upstream_url"], collection_id),
                    "collection_id": collection_id,
                    "collection_title": title,
                    "since": time.time(),
                }
            _save(request, session)
            return redirect("harvest_wizard_step3")

    collections = session["collections"]
    # The card already chosen: the one picked earlier in this session (still being
    # looked at, or looked at already), or the only one there is.
    picked = session.get("checking", {}).get("collection_id") or session.get("collection_id")
    chosen = next((c for c in collections if c["id"] == picked), None)
    if chosen is None and len(collections) == 1:
        chosen = collections[0]
    return render(
        request,
        "georivaharvest/wizard_step2_collection.html",
        {"session": session, "collections": collections, "chosen": chosen, **_chrome(2)},
    )


def _forget_choices_unless(session: dict, collection_id: str) -> None:
    """What was chosen for another collection does not carry over."""
    if session.get("collection_id") != collection_id:
        for stale in ("chosen", "confirmed", "samples", "chunk_places", "declined_places"):
            session.pop(stale, None)


def _choose(session: dict, collection_id: str, title: str, survey: dict) -> None:
    """Make `survey` the one the wizard goes on from."""
    _forget_choices_unless(session, collection_id)
    session.pop("checking", None)
    session.setdefault("surveys", {})[collection_id] = survey
    session.update({"collection_id": collection_id, "collection_title": title, "survey": survey})


# ── Step 3: what the survey found ───────────────────────────────────────────


@adds_a_feed(_harvest_feed)
def harvest_wizard_step3(request):
    require_active_org(request)
    session = _session(request)
    if session.get("checking"):
        waiting = _collect(request, session)
        if waiting is not None:
            return waiting
    survey = session.get("survey")
    if not survey:
        return redirect("harvest_wizard_step2" if session.get("collections") else "harvest_wizard_step1")

    return render(
        request,
        "georivaharvest/wizard_step3_found.html",
        {
            "session": session,
            "survey": survey,
            "readable": [asset for asset in survey["assets"] if asset["readable"]],
            "hosts": sorted({location["host"] for location in survey["locations"] if location["readable"]}),
            "offered": len(_offered(survey["store"])) if survey["store"] else 0,
            **_chrome(3, store=bool(survey["store"])),
        },
    )


@dataclass(frozen=True)
class _Wait:
    """Where a survey running off the request has got to, for a page waiting on it."""

    #: What it found, once it has: a `CollectionSurvey`.
    found: object = None
    #: What it is waiting on, in an operator's words, while it runs.
    waiting_on: str = ""
    #: Why it came to nothing, for the operator; empty unless it did.
    error: str = ""
    waited: int = 0
    #: Its technical facts, by key, for whoever supports the operator (#825); empty unless it came to nothing.
    details: dict = dataclass_field(default_factory=dict)

    @property
    def running(self) -> bool:
        return self.found is None and not self.error


def _wait_for(token: str, since: float) -> _Wait:
    """Where the survey under `token`, started at `since`, has got to. One that
    never answered, or was lost, came to nothing once waited on long enough."""
    answer = background_survey.collect(token)
    waited = time.time() - since
    state = answer["state"] if answer else None
    if state == background_survey.FOUND:
        return _Wait(found=answer["found"], waited=int(waited))
    if state == background_survey.CHECKING and waited <= background_survey.GIVE_UP_SECONDS:
        return _Wait(waiting_on=answer.get("waiting_on", ""), waited=int(waited))
    if state == background_survey.FAILED:
        error = _too_slow(answer["why"]) if answer.get("timed_out") else _unreadable(answer["why"])
        return _Wait(error=error, waited=int(waited), details=answer.get("details") or {})
    elif state == background_survey.CHECKING:
        error = _too_slow(_("GeoRiva stopped waiting after %(seconds)d seconds") % {"seconds": int(waited)})
    else:
        error = _("GeoRiva lost track of this check of the catalog before it finished. Nothing was changed: try again.")
    return _Wait(error=error, waited=int(waited))


def _collect(request, session: dict):
    """The page to show while a collection's survey runs, or when it came to
    nothing; `None` once it has found something, which is then the survey the
    wizard goes on from."""
    checking = session["checking"]
    wait = _wait_for(checking["token"], checking["since"])
    if wait.found is not None:
        survey = background_survey.as_session(wait.found)
        _choose(session, checking["collection_id"], checking["collection_title"], survey)
        _save(request, session)
        return None
    if wait.error:
        # It came to nothing: nothing is kept, and trying again starts afresh.
        session.pop("checking", None)
        _save(request, session)
        messages.error(request, wait.error)
    return render(
        request,
        "georivaharvest/wizard_step3_checking.html",
        {"session": session, "checking": checking, "wait": wait, **_chrome(3)},
    )


# ── Step 4: choose images, confirm where their files are ────────────────────


@adds_a_feed(_harvest_feed)
def harvest_wizard_step4(request):
    require_active_org(request)
    session = _session(request)
    survey = session.get("survey")
    another = request.method == "POST" and _sent_from_another(request, session)
    if another:
        _say_moved_on(request, session)
    if not survey or not survey["harvestable"]:
        return redirect("harvest_wizard_step3" if survey or session.get("checking") else "harvest_wizard_step1")
    if another:
        return redirect("harvest_wizard_step4")
    if survey["store"]:
        return _step4_store(request, session)

    posted = request.POST if request.method == "POST" else None

    if posted is not None:
        chosen, confirmed, errors = settle_images(survey, posted, _("Choose at least one kind of image to show."))
        if errors:
            for error in errors:
                messages.error(request, error)
        else:
            session.update({"chosen": chosen, "confirmed": confirmed})
            _save(request, session)
            return redirect("harvest_wizard_step5")

    return render(
        request,
        "georivaharvest/wizard_step4_images.html",
        {
            "session": session,
            **image_step_context(survey, posted, session.get("chosen"), session.get("confirmed", [])),
            **_page_marks(session),
            **_chrome(4),
        },
    )


def _read_already(names: list[str]) -> str:
    """What to say of a box ticked for what the feed has come to read since the page was opened."""
    return _(
        "This feed reads %(names)s already: it was mapped after this page was opened, so nothing was added. "
        "Check what is left, then save again."
    ) % {"names": _named(names)}


def _asked_places(survey: dict) -> list[tuple[int, dict]]:
    """Each place an images step asks about, with its number on the page. A place the
    feed has come to read from since the survey is not asked about and keeps its number,
    so a yes for one place is never read as a yes for another (#1077)."""
    asked = [location for location in survey["locations"] if location["proposed"] or location.get("asked")]
    return [(index, location) for index, location in enumerate(asked) if location["proposed"]]


def settle_images(survey: dict, posted, none_chosen: str) -> tuple[list[dict], list[dict], list[str]]:
    """`(the images chosen, the places confirmed, what is wrong)` of a posted
    images step: the wizard's step 4, or images added to a feed after setup."""
    read = [
        asset["title"] or asset["key"]
        for index, asset in enumerate(survey["assets"])
        if asset.get("read") and posted.get(f"use_{index}")
    ]
    if read:
        return [], [], [_read_already(read)]
    chosen, errors = _chosen_images(survey, posted)
    confirmed = [location for index, location in _asked_places(survey) if posted.get(f"allow_{index}")]
    if not chosen and not errors:
        errors.append(none_chosen)
    errors += _unconfirmed(chosen, survey, confirmed)
    return chosen, confirmed, errors


def image_step_context(survey: dict, posted, chosen=None, confirmed=()) -> dict:
    """What the images picker (`includes/pick_images.html`) shows: a card per
    image, and each place to confirm, as posted or as chosen earlier."""

    return {
        "rows": _image_rows(survey, chosen, posted),
        "locations": [
            {
                **location,
                "index": index,
                "allowed": bool(posted.get(f"allow_{index}")) if posted is not None else location in confirmed,
            }
            for index, location in _asked_places(survey)
        ],
        "units": units_offered(),
    }


def _place(asset: dict) -> tuple[str, str]:
    location = asset.get("location") or {}
    return location.get("host", ""), location.get("bucket", "")


def _image_rows(survey: dict, chosen, posted) -> list[dict]:
    """One row per raster asset the survey saw: what the form shows for it.

    What was posted wins, then what was chosen on an earlier visit, then what
    the Sample item suggests. One the feed reads already has no row, and keeps
    its number: a row's is its place in the survey.
    """
    earlier = {image["key"]: image for image in chosen or []}
    rows = []
    for index, asset in enumerate(survey["assets"]):
        if asset.get("read"):
            continue
        low, high = asset["value_min"], asset["value_max"]
        if low is not None and high is not None:
            low, high = _nice_bounds(low, high)
        row = {
            **asset,
            "index": index,
            "use": asset["readable"] and (not earlier or asset["key"] in earlier),
            **_name_offered(asset["title"] or asset["key"]),
            # Its card is the one a store's field has (`settings_card.html`): what only a field has, it has empty.
            "label": asset["title"] or asset["key"],
            "ident": asset["key"],
            "path": "",
            "about": "",
            "forecast": False,
            "component": False,
            "fixed": False,
            **_unit_row(asset["unit"], asset["key"], asset["title"]),
            "low": low,
            "high": high,
        }
        if asset["key"] in earlier:
            image = earlier[asset["key"]]
            row.update(name=image["name"], **_units_chosen_earlier(row, image))
        if posted is not None:
            row["use"] = asset["readable"] and bool(posted.get(f"use_{index}"))
            row.update(
                **_name_posted(row, posted.get(f"name_{index}", row["name"])),
                **_units_posted(row, index, posted),
            )
        rows.append(row)
    return rows


def _whole(value) -> int | None:
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _number(value) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if number == number and abs(number) != float("inf") else None


# ── Names: what is offered fits its field, and what was typed is checked against it ──


def _most(model, field: str = "name") -> int:
    """How many characters a name or short name of `model` may have."""
    return model._meta.get_field(field).max_length


def _too_long(value: str, most: int) -> str:
    """What to say beside a box holding more than its field can keep; nothing when it fits (#1077)."""
    if len(value) <= most:
        return ""
    return _("This is %(length)d characters long. Use %(most)d characters or fewer.") % {
        "length": len(value),
        "most": most,
    }


def _short_name(name: str) -> str:
    """The short name offered for a catalog: letters, digits and hyphens — an upstream id
    often has underscores — and no longer than one may be."""
    from georiva.core.models import Catalog

    return slugify(name).replace("_", "-")[: _most(Catalog, "slug")].rstrip("-")


def _variable_name(said: str) -> str:
    """The name offered for a Variable, from what the Upstream calls it."""
    from georiva.core.models import Variable

    return said[: _most(Variable)].strip()


def _name_offered(said: str) -> dict:
    """What a row first says of its name, and how long one may be."""
    from georiva.core.models import Variable

    return {"name": _variable_name(said), "name_most": _most(Variable), "name_error": ""}


def _name_posted(row: dict, name: str) -> dict:
    """A row's name as it was posted, with what is wrong with it if the row is to be shown."""
    return {"name": name, "name_error": _too_long(name.strip(), row["name_most"]) if row["use"] else ""}


def _settled_name(index, said: str, posted) -> tuple[str, list[str]]:
    """`(the name an operator gave one row, or the one offered when they gave none, what is wrong with it)`."""
    from georiva.core.models import Variable

    name = posted.get(f"name_{index}", "").strip() or _variable_name(said)
    if not _too_long(name, _most(Variable)):
        return name, []
    return name, [_("The name “%(start)s…” is too long: see beside it below.") % {"start": name[:40]}]


# ── Units: what the Upstream's values are in, and what they are shown in ────
#
# A harvested Variable's source unit is the Upstream's own (ADR 0046 §9): lifted
# from what it declares, shown and not asked. The operator chooses the served
# unit, and confirms the Water flag the field's name proposes (§6). The value
# range is typed and read in the unit it is shown in and kept in the source unit.
# Where the Upstream declares no unit, the operator says what its values are in, and
# the range is in that unit too: the page says so, and names none (`range_unit_id` is `None`).


def _declared_unit(declared: str):
    """The Unit an Upstream's own unit string names — made, when pint knows it
    and no Unit is it yet — or `None` when it declares none GeoRiva can read."""
    from georiva.core.models import Unit

    declared = (declared or "").strip()
    resolved = _resolve_unit(declared)
    if resolved["unit_id"] is not None:
        return Unit.objects.get(pk=resolved["unit_id"])
    if not resolved["can_create"]:
        return None
    try:
        with transaction.atomic():
            unit, _created = Unit.objects.get_or_create(symbol=declared, defaults={"name": declared})
    except IntegrityError:
        return None
    return unit


def _shown_range(source_id, unit_id, water: bool, low, high) -> tuple:
    """A range kept in the source unit, as it is shown in the served unit; as kept when the two cannot be converted."""
    from georiva.core.models import Unit

    units = Unit.objects.in_bulk([pk for pk in (source_id, unit_id) if pk is not None])
    if low is None or high is None or source_id not in units or unit_id not in units:
        return low, high
    try:
        served = Conversion.between(units[source_id].symbol, units[unit_id].symbol, water=water)
    except ConversionRefused:
        return low, high
    return served.forward(low), served.forward(high)


def _unit_row(declared: str, *names: str) -> dict:
    """What a row first says of units: the source unit lifted from the Upstream
    (`None` when it declares none, and the operator is asked), the served unit
    as the provider gives it, and the Water flag its names propose."""
    source = _declared_unit(declared)
    water = proposes_water(*names)
    return {
        "source_unit": source,
        "declared_unit": declared,
        "source_unit_id": source.pk if source else None,
        "unit_id": source.pk if source else None,
        "range_unit_id": source.pk if source else None,
        "water": water,
        "water_proposed": water,
    }


def _units_chosen_earlier(row: dict, earlier: dict) -> dict:
    """A row as it was chosen on an earlier visit, its range shown in the served unit;
    in the source unit where that is the operator's to give, and so may still change."""
    low, high = earlier["value_min"], earlier["value_max"]
    if row["source_unit"]:
        low, high = _shown_range(earlier["source_unit_id"], earlier["unit_id"], earlier["water"], low, high)
    return {
        "source_unit_id": earlier["source_unit_id"],
        "unit_id": earlier["unit_id"],
        "range_unit_id": earlier["unit_id"] if row["source_unit"] else None,
        "water": earlier["water"],
        "low": low,
        "high": high,
    }


def _range_unit_posted(index, posted) -> int | None:
    """The unit a posted range was typed in, as its page said: `None` for the provider's
    own, which the page could not name. A form that says nothing was typed in the served unit."""
    said = posted.get(f"range_unit_{index}")
    return _whole(posted.get(f"unit_{index}") if said is None else said)


def _units_posted(row: dict, index: int, posted) -> dict:
    """A row as it was posted."""
    unit_id = _whole(posted.get(f"unit_{index}"))
    return {
        "source_unit_id": row["source_unit"].pk if row["source_unit"] else _whole(posted.get(f"source_unit_{index}")),
        "unit_id": unit_id,
        "range_unit_id": _range_unit_posted(index, posted),
        "water": bool(posted.get(f"water_{index}")),
        "low": posted.get(f"low_{index}", ""),
        "high": posted.get(f"high_{index}", ""),
    }


def _settled_units(index: int, declared: str, name: str, posted) -> tuple[dict, list[str]]:
    """The source unit, served unit, Water flag and value range — in the source
    unit — an operator settled on for one row, and what is wrong with them.

    The range was typed in the unit it was shown in, which the form says
    (`_range_unit_posted`).
    """
    from georiva.core.models import Unit

    source = _declared_unit(declared)
    source_id = source.pk if source else _whole(posted.get(f"source_unit_{index}"))
    unit_id = _whole(posted.get(f"unit_{index}"))
    shown_id = _range_unit_posted(index, posted) or source_id
    water = bool(posted.get(f"water_{index}"))
    low, high = _number(posted.get(f"low_{index}")), _number(posted.get(f"high_{index}"))
    units = Unit.objects.in_bulk([pk for pk in (source_id, unit_id, shown_id) if pk is not None])

    errors = []
    if source_id not in units:
        errors.append(_("Say which unit the provider’s values of “%(name)s” are in.") % {"name": name})
    if unit_id not in units:
        errors.append(_("Choose a unit for “%(name)s”.") % {"name": name})
    if low is None or high is None or low >= high:
        errors.append(
            _("Give “%(name)s” a lowest and a highest value to colour by, the lowest first.") % {"name": name}
        )
    if not errors:
        source_symbol = units[source_id].symbol
        try:
            typed_in = Conversion.between(source_symbol, units[unit_id].symbol, water=water)
        except ConversionRefused as refused:
            errors.append(
                _("“%(name)s” cannot be shown in %(unit)s: %(why)s")
                % {"name": name, "unit": units[unit_id].symbol, "why": refused}
            )
        else:
            if shown_id != unit_id and shown_id in units:
                try:
                    typed_in = Conversion.between(source_symbol, units[shown_id].symbol, water=water)
                except ConversionRefused:
                    pass  # Not a unit these values can be in: the range was typed in the served unit.
            low, high = typed_in.inverse(low), typed_in.inverse(high)
    settled = {"source_unit_id": source_id, "unit_id": unit_id, "water": water, "value_min": low, "value_max": high}
    return settled, errors


def _chosen_images(survey: dict, posted) -> tuple[list[dict], list[str]]:
    """The images an operator ticked, each with the name, unit and range they
    settled on, and what is wrong with any of them."""
    chosen, errors = [], []
    for index, asset in enumerate(survey["assets"]):
        if not asset["readable"] or not posted.get(f"use_{index}"):
            continue
        name, wrong = _settled_name(index, asset["title"] or asset["key"], posted)
        errors += wrong
        units, wrong = _settled_units(index, asset["unit"], name, posted)
        errors += wrong
        host, bucket = _place(asset)
        chosen.append(
            {"key": asset["key"], "title": asset["title"], "name": name, **units, "host": host, "bucket": bucket}
        )
    return chosen, errors


def _unconfirmed(chosen: list[dict], survey: dict, confirmed: list[dict]) -> list[str]:
    """An error for each place a chosen image's file lives that nobody agreed to read from."""
    agreed = {(location["host"], location["bucket"]) for location in confirmed}
    # The catalog's own place, and — for a feed that exists — a place it reads from already.
    agreed |= {
        (location["host"], location["bucket"])
        for location in survey["locations"]
        if location["own"] or location.get("pinned")
    }
    missing = sorted({image["host"] for image in chosen if (image["host"], image["bucket"]) not in agreed})
    return [
        _("“%(host)s” holds files of the images you chose. Allow GeoRiva to read from it, or leave those images out.")
        % {"host": host}
        for host in missing
    ]


# ── Step 4, for an Upstream store: choose fields, confirm where its data is ──

#: How many fields one message names before it says how many more there are.
_NAMED_IN_A_MESSAGE = 5


def _offered(store: dict) -> list[dict]:
    """The store's arrays an operator may pick from: those that can become
    Variables, but for one whose every value the feed reads already."""
    return [array for array in _arrays(store) if not array.get("read")]


def _arrays(store: dict) -> list[dict]:
    """The store's arrays that can become Variables, each with its place in the
    survey's list and the name it is shown by. What a feed reads already is
    marked and not taken out — an array `read`, a value of an extra axis in
    its axis's `read` — so that the rest keep their places (#1077).

    A store with levels names dozens of its fields alike — "Temperature",
    "Pressure" — and tells them apart only by their paths (#685). A field whose
    own name another offered field shares is shown by its path, spelt as words.
    """
    offered = [{**array, "index": index} for index, array in enumerate(store["arrays"]) if array["offered"]]
    titles = Counter(array["title"] for array in offered if array["title"])
    for array in offered:
        title = array["title"]
        array["label"] = title if title and titles[title] == 1 else _spelt(array["path"]) or array["path"]
        array["forecast"] = "run" in array["axes"]
        array["component"] = _is_component(array)
        # Each extra axis, with its values, for the operator to tick one or more of (#830):
        # those the feed reads already apart, and `size` counting both.
        array["choices"] = [
            {
                "position": position,
                "name": axis["name"],
                "label": axis["name"].replace("_", " "),
                "size": len(axis["values"]),
                "values": [value for value in _axis_values(axis) if value["value"] not in axis.get("read", ())],
                "read": [value for value in _axis_values(axis) if value["value"] in axis.get("read", ())],
            }
            for position, axis in enumerate(array.get("selectable") or [])
        ]
        # Its card is the one an image's is (`settings_card.html`): what only an image has, it has empty.
        array.update(key="", ident=array["path"], warning="")
    return offered


def _axis_values(axis: dict) -> list[dict]:
    """Each value of an extra axis, with its place on it and how it is shown."""
    return [
        {"position": at, "value": value, "shown": f"{value} {axis['unit']}".strip()}
        for at, value in enumerate(axis["values"])
    ]


def _read_and_ticked(store: dict, posted) -> dict[str, str]:
    """Each field ticked on a page that the feed has come to read since it was
    opened, by its index there, with its name."""
    found = {}
    for array in _arrays(store):
        if not posted.get(f"use_{array['index']}"):
            continue
        values = {
            f"{array['index']}-{value['position']}": f"{array['label']} ({axis['label']} {value['shown']})"
            for axis in array["choices"]
            for value in axis["read"]
            if posted.get(f"pick_{array['index']}_{axis['position']}_{value['position']}")
        }
        found.update(values or ({str(array["index"]): array["label"]} if array.get("read") else {}))
    return found


#: How far apart two arrays' fields stand in the page's order: room for every combination of one's values.
_PLACES = 10**9


def _fields_of(array: dict, picked: list[list[int]]) -> list[dict]:
    """The fields an offered array becomes: itself, for an array with no extra
    axis; else one per combination of the values `picked` of each axis — each
    read at its Selection, and known by its field key (#830).

    A field is indexed on the page by its array's index, and for one with a
    Selection by where that combination stands among every combination of the
    axes' values (`3-0`, `3-2`): the same field has the same index whatever
    else is ticked."""
    if not array["choices"]:
        whole = {"index": str(array["index"]), "field": array["path"], "selection": {}}
        return [{**array, **whole, "order": array["index"] * _PLACES}]
    sizes = [axis["size"] for axis in array["choices"]]
    values = [array["selectable"][axis["position"]]["values"] for axis in array["choices"]]
    fields = []
    for combination in itertools.product(*picked):
        ordinal = 0
        for size, at in zip(sizes, combination, strict=True):
            ordinal = ordinal * size + at
        selection = selection_of(
            {axis["name"]: held[at] for axis, held, at in zip(array["choices"], values, combination, strict=True)}
        )
        units = {axis["name"]: (array["selectable"][axis["position"]].get("unit") or "") for axis in array["choices"]}
        said = described(selection, units=units)
        fields.append(
            {
                **array,
                "index": f"{array['index']}-{ordinal}",
                "order": array["index"] * _PLACES + ordinal + 1,
                "field": field_key(array["path"], selection),
                "selection": dict(selection),
                "label": f"{array['label']} ({said})",
                "ident": f"{array['path']} · {said}",
            }
        )
    return fields


def _picked(array: dict, posted, earlier: dict) -> list[list[int]]:
    """Which values of each of `array`'s extra axes are ticked: as posted, else as chosen on an earlier visit."""
    if posted is not None:
        return [
            [
                value["position"]
                for value in axis["values"]
                if posted.get(f"pick_{array['index']}_{axis['position']}_{value['position']}")
            ]
            for axis in array["choices"]
        ]
    chosen = [field.get("selection") or {} for field in earlier.values() if field.get("path") == array["path"]]
    return [
        [
            value["position"]
            for value in axis["values"]
            if any(said.get(axis["name"]) == value["value"] for said in chosen)
        ]
        for axis in array["choices"]
    ]


def _ticked_fields(offered: list[dict], posted) -> tuple[list[dict], list[str]]:
    """The fields of every array ticked on step 4, and what is wrong: an array
    with an extra axis ticked at none of its values."""
    fields, errors = [], []
    for array in offered:
        if not posted.get(f"use_{array['index']}"):
            continue
        picked = _picked(array, posted, {})
        for axis, values in zip(array["choices"], picked, strict=True):
            if not values:
                errors.append(
                    _("Choose at least one %(axis)s of “%(name)s”, or untick it.")
                    % {"axis": axis["label"], "name": array["label"]}
                )
        fields += _fields_of(array, picked)
    return fields, errors


def _spelt(path: str) -> str:
    """A field's path as words: `temperature_max_2m` is "Temperature max 2m"."""
    words = " ".join(_path_words(path))
    return words[:1].upper() + words[1:]


def _path_words(path: str) -> list[str]:
    """The words of a field's path: `pressure_level/temperature` is pressure, level, temperature."""
    return [word for word in re.split(r"[_/.\-]+", path) if word]


def _chunk_places(store: dict) -> list[dict]:
    """Each place the store declares its data lives in, as an operator is asked
    about it: named by its own name, never by an address (ADR 0044 §11)."""
    clouds = {
        "s3": _("Amazon's cloud storage"),
        "gs": _("Google's cloud storage"),
        WEB: _("the provider's own web server"),
    }
    places = []
    for index, declared in enumerate(store["chunk_locations"]):
        place = chunk_place(declared)
        region = store["chunk_regions"].get(declared, "")
        places.append(
            {
                "index": index,
                "declared": declared,
                "name": declared.partition("://")[2].rstrip("/"),
                "cloud": clouds.get(place.kind if place else "", ""),
                "region": region,
                # A place read by region can be read only once its region was found.
                "usable": place is not None and (place.kind != "s3" or bool(region)),
            }
        )
    return places


def _keep_samples(request, session: dict):
    """The `keep()` of a read for the wizard: what was read goes into the wizard as it
    stands once the read has ended, unless it has moved on to another collection."""
    before = dict(session.get("samples", {}))

    def keep() -> bool:
        read_session_again(request)
        now = _session(request)
        if _shown_by(now) != _shown_by(session):
            return False
        now["samples"] = samples_read(now.get("samples", {}), before, session.get("samples", {}))
        _save(request, now)
        return True

    return keep


def _step4_store(request, session):
    posted = request.POST if request.method == "POST" else None

    if posted is not None:
        choice = settle_store_fields(
            request, session, _keep_samples(request, session), _("Choose at least one kind of map to show.")
        )
        # As it is kept now: reading the store may have taken a while.
        now = _session(request)
        if _sent_from_another(request, now):
            _say_moved_on(request, now)
            return redirect("harvest_wizard_step4")
        if choice is not None:
            now.update(choice)
            _save(request, now)
            return redirect("harvest_wizard_step5")

    return render(
        request,
        "georivaharvest/wizard_step4_fields.html",
        {
            "session": session,
            **store_step_context(session, posted),
            **_page_marks(session),
            "read_url": reverse("harvest_wizard_step4_read"),
            **_chrome(4, store=True),
        },
    )


def _allowed_places(places: list[dict], posted, pinned) -> list[dict]:
    """The places a store's data may be read from: those the feed reads from already, and those allowed now."""
    return [
        place
        for place in places
        if place["usable"] and (place["declared"] in pinned or posted.get(f"allow_{place['index']}"))
    ]


def settle_store_fields(request, session: dict, keep, none_chosen: str, pinned=()) -> dict | None:
    """Act on a posted fields step of a store: the wizard's step 4, or fields
    added to a feed after setup, whose store places already `pinned` are
    allowed without asking. Reads one map of each field ticked that has none
    yet, and calls `keep()` so that what was read is kept, whatever comes next;
    `keep()` answers whether this step is still the one open, and nothing more is done when it is not.

    Returns what was chosen — `chosen`, `vectors`, `confirmed` (the store's own
    place, when it was asked about), `chunk_places` and `declined_places` — or
    `None` with a message for the operator: what is wrong, or that the values
    of a field ticked for the first time are now shown to be checked."""
    survey = session["survey"]
    own, posted = survey["locations"][0], request.POST
    if read := _read_and_ticked(survey["store"], posted):
        messages.error(request, _read_already(list(read.values())))
        return None
    places = _chunk_places(survey["store"])
    ticked, errors = _ticked_fields(_offered(survey["store"]), posted)
    allowed = _allowed_places(places, posted, pinned)
    unseen = False
    if not ticked and not errors:
        errors.append(none_chosen)
    if own["proposed"] and not posted.get("allow_store"):
        errors.append(
            _("“%(host)s” is where this collection is kept. Allow this feed to read from it, or nothing is shown.")
            % {"host": own["host"]}
        )
    if not errors:
        errors = _read_samples(session, ticked, allowed, places)
        # What was read is kept whatever comes next: the next try reads only what it lacks.
        if not keep():
            return None
    if not errors:
        chosen, errors, unseen = _chosen_fields(ticked, posted, session["samples"])
        vectors = _chosen_vectors(_vector_pairs(ticked), posted)
        errors = _mismatched_vectors(vectors, chosen) if not errors else errors
    if errors:
        for error in errors:
            messages.error(request, error)
        return None
    if unseen:
        messages.info(
            request,
            _(
                "GeoRiva read one map of each kind you chose, from the provider's newest complete data, and "
                "worked out the values below from it. Check them, then continue."
            ),
        )
        return None
    return {
        "chosen": chosen,
        "vectors": vectors,
        "confirmed": [own] if own["proposed"] else [],
        "chunk_places": {place["declared"]: place["region"] for place in allowed},
        "declined_places": [place for place in places if place not in allowed],
    }


def store_step_context(session: dict, posted, pinned=()) -> dict:
    """What the fields picker (`includes/pick_fields.html`) shows: the store's
    own place and each place its data lives, the fields on offer and how each
    ticked one appears. A place in `pinned` is one the feed reads from already."""

    store = session["survey"]["store"]
    own = session["survey"]["locations"][0]
    return {
        **_store_fields(session, _offered(store), posted),
        "unoffered": [array for array in store["arrays"] if not array["offered"]],
        "own": {
            **own,
            "allowed": bool(posted.get("allow_store")) if posted is not None else bool(session.get("confirmed")),
        },
        "places": [
            {
                **place,
                "pinned": place["declared"] in pinned,
                "allowed": place["declared"] in pinned
                or (
                    bool(posted.get(f"allow_{place['index']}"))
                    if posted is not None
                    else place["declared"] in session.get("chunk_places", {})
                ),
            }
            for place in _chunk_places(store)
        ],
        "units": units_offered(),
    }


def _store_fields(session: dict, offered: list[dict], posted) -> dict:
    """Each field on offer, the ticked and read ones with how each appears, and
    the winds over them: what the page shows, and what a read sends back."""
    earlier = {field["key"]: field for field in session.get("chosen") or []}
    rows, details = _field_rows(offered, earlier, session.get("samples", {}), posted)
    pairs = _offered_vectors(_vector_pairs(details), session.get("vectors") or [], posted)
    return {"rows": rows, "details": details, "pairs": pairs}


@adds_a_feed(_harvest_feed)
@require_POST
def harvest_wizard_step4_read(request):
    """Read one map of each field ticked on step 4 that has none yet, as the
    operator ticks it, and send back how the asked-for ones appear.

    Posted: the whole step 4 form, and `want` for each field whose card the
    page lacks. Answered with JSON: `cards` (each field's settings card, by
    its index), `winds` (the wind cards over every pair now ticked and read)
    and `problems` (why a ticked field was not read, by its index). What is
    read is kept in the session, as Continue would keep it: it reads the same
    way, through `_read_samples`, and is the path without a script. `error`
    says why nothing was read, or kept, for a page the wizard has moved on from.
    """
    require_active_org(request)
    session = _session(request)
    survey = session.get("survey")
    if not survey or not survey["harvestable"] or not survey["store"]:
        if session.get("checking"):
            return JsonResponse({"error": _moved_on(request, session)}, status=409)
        return JsonResponse({"error": _("This wizard has no data store to read from.")}, status=409)
    answer = None
    if not _sent_from_another(request, session):
        answer = read_fields_answer(request, session, _keep_samples(request, session))
    if answer is None:
        return JsonResponse({"error": _moved_on(request, _session(request))}, status=409)
    return answer


def read_fields_answer(request, session: dict, keep, pinned=()) -> JsonResponse | None:
    """The answer to a read of the fields ticked on a fields step: the
    wizard's, or one adding fields to a feed after setup, whose store places
    already `pinned` are allowed without asking. Calls `keep()` once what was
    read is in `session["samples"]`; `None` when it answers that the step is no longer open."""

    survey = session["survey"]
    store, own = survey["store"], survey["locations"][0]
    places, offered, posted = _chunk_places(store), _offered(store), request.POST
    ticked, _errors = _ticked_fields(offered, posted)
    wanted = set(posted.getlist("want"))

    problems: dict[str, str] = {}
    if own["proposed"] and not posted.get("allow_store"):
        for field in ticked:
            problems[field["field"]] = _("Allow reading from “%(host)s” above first.") % {"host": own["host"]}
    else:
        _read_samples(session, ticked, _allowed_places(places, posted, pinned), places, problems)
        if not keep():
            return None

    shown = _store_fields(session, offered, posted)
    units = units_offered()
    already = dict.fromkeys(_read_and_ticked(store, posted), _("This feed reads it already. Untick it."))
    return JsonResponse(
        {
            "cards": {
                row["index"]: render_to_string(
                    "georivaharvest/includes/settings_card.html", {"row": row, "units": units}, request
                )
                for row in shown["details"]
                if row["index"] in wanted
            },
            "winds": [
                render_to_string("georivaharvest/includes/wind_card.html", {"pair": pair}, request)
                for pair in shown["pairs"]
            ],
            "problems": already
            | {field["index"]: problems[field["field"]] for field in ticked if field["field"] in problems},
        }
    )


def _read_samples(
    session: dict, ticked: list[dict], allowed: list[dict], places: list[dict], problems: dict | None = None
) -> list[str]:
    """Read one map of each ticked field that has no sample yet, following the
    store's data into the places allowed and nowhere else, and keep what was
    read in the session. Returns what went wrong, for the operator; and, given
    `problems`, says there why each field that was not read was not, by its path.

    A sample stands for as long as every place it was read with is still
    allowed: taking a place away reads again without it (ADR 0044 §11).
    """
    store = session["survey"]["store"]
    following = {place["declared"]: place["region"] for place in allowed}
    samples = session.setdefault("samples", {})
    wanted = [
        field
        for field in ticked
        if field["field"] not in samples or not set(samples[field["field"]]["places"]) <= set(following)
    ]
    if not wanted:
        return []

    read = _client(session["upstream_url"]).sample_store(
        store["href"],
        [StoreField(field["path"], tuple(field["axes"]), selection_of(field["selection"])) for field in wanted],
        following,
    )
    elsewhere: dict[str, list[str]] = {}
    kept_at: dict[str, str] = {}
    errors = []
    problems = {} if problems is None else problems
    for array in wanted:
        key = array["field"]
        sample, name = read.get(key), array["label"]
        if sample is not None and sample.readable:
            samples[key] = {
                "low": sample.value_min,
                "high": sample.value_max,
                "places": sorted(following),
                "steps": list(sample.held_steps),
                # What the array declares of its time statistic: its Variable's, when created (ADR 0051).
                **(sample.declared or INSTANT).fields(),
                "comment": sample.comment,
                "standard_name": sample.standard_name,
            }
            continue
        samples.pop(key, None)
        if sample is not None and sample.elsewhere:
            kept_at[key] = _where(sample.elsewhere, places)
            elsewhere.setdefault(kept_at[key], []).append(name)
        else:
            why = sample.problem if sample is not None else _("it was not read")
            errors.append(_("“%(name)s” could not be read: %(why)s.") % {"name": name, "why": why})
            problems[key] = _("It could not be read: %(why)s.") % {"why": why}
    by_name = {place["declared"]: place for place in places}
    for key, where in kept_at.items():
        place = by_name.get(where)
        said = {"place": place["name"] if place else where}
        if place is None:
            problems[key] = (
                _("Its data is kept somewhere this collection does not mention (%(place)s). Untick it.") % said
            )
        elif place["usable"]:
            problems[key] = (
                _("Its data is kept at “%(place)s”, which you have not allowed. Allow it above, or untick it.") % said
            )
        else:
            problems[key] = _("Its data is kept at “%(place)s”, which GeoRiva could not find. Untick it.") % said
    for where, names in elsewhere.items():
        said = {"names": _named(names), "place": by_name[where]["name"] if where in by_name else where}
        if where not in by_name:
            errors.append(
                _(
                    "%(names)s: the data is kept somewhere this collection does not mention (%(place)s), so "
                    "GeoRiva will not read it. Leave it out."
                )
                % said
            )
        elif by_name[where]["usable"]:
            errors.append(
                _(
                    "%(names)s: the data is kept at “%(place)s”, which you have not allowed this feed to read "
                    "from. Allow it, or leave it out."
                )
                % said
            )
        else:
            errors.append(
                _("%(names)s: the data is kept at “%(place)s”, which GeoRiva could not find. Leave it out.") % said
            )
    return errors


def _where(address: str, places: list[dict]) -> str:
    """The declared place the data at `address` is in, or — when it is in none
    of them — the address cut back to the place it names."""
    for place in places:
        if address.startswith(place["declared"]):
            return place["declared"]
    scheme, _separator, rest = address.partition("://")
    return f"{scheme}://{rest.partition('/')[0]}/"


def _named(names: list[str]) -> str:
    """A few names, quoted, and how many more there are."""
    said = ", ".join(f"“{name}”" for name in names[:_NAMED_IN_A_MESSAGE])
    more = len(names) - _NAMED_IN_A_MESSAGE
    return said if more <= 0 else _("%(names)s and %(count)d more") % {"names": said, "count": more}


def _field_rows(offered: list[dict], earlier: dict, samples: dict, posted) -> tuple[list[dict], list[dict]]:
    """`(one row per array on offer, one per field ticked and read)`.

    An array's row says whether it is ticked and, for one with extra axes,
    which of their values are (#830). Each of its fields that has been read
    carries what its Variable will be — name, unit, description and value
    range: what was posted wins, then what was chosen on an earlier visit,
    then what the collection says of it and the map that was read shows."""
    rows, details = [], []
    proposed = _proposed_fixed_fields(samples)
    for array in offered:
        use = (
            bool(posted.get(f"use_{array['index']}"))
            if posted is not None
            else any(field.get("path", key) == array["path"] for key, field in earlier.items())
        )
        picked = _picked(array, posted, earlier)
        rows.append(
            {
                **array,
                "use": use,
                "choices": [
                    {**axis, "values": [{**value, "picked": value["position"] in at} for value in axis["values"]]}
                    for axis, at in zip(array["choices"], picked, strict=True)
                ],
            }
        )
        if use:
            rows_read = (_field_row(field, earlier, samples, posted, proposed) for field in _fields_of(array, picked))
            details += [row for row in rows_read if row]
    return rows, details


def _field_row(array: dict, earlier: dict, samples: dict, posted, proposed: set) -> dict | None:
    """How one ticked field will appear, once it has been read; `None` before."""
    index, key = array["index"], array["field"]
    row = {**array, "use": True, "detailed": False}
    sample = samples.get(key)
    if sample:
        low, high = _field_bounds(array, sample["low"], sample["high"])
        row.update(
            detailed=True,
            **_name_offered(row["label"]),
            **_unit_row(array["unit"], array["path"], array["title"]),
            low=low,
            high=high,
            about=array["description"],
            forecast="run" in array["axes"],
            fixed=key in proposed,
            # A statistic is never at a run's first step, and would be refused (``fixed_field_problem``).
            offers_fixed="run" in array["axes"]
            and not fixed_field_problem(sample.get("time_statistic", INSTANT.statistic)),
            asks_window=_asks_window(sample),
            windows=_windows(array),
            comment=sample.get("comment", ""),
            window="",
            reset_hours="",
        )
        if key in earlier:
            field = earlier[key]
            row.update(
                name=field["name"],
                about=field["description"],
                fixed=field.get("fixed", False),
                window=field.get("statistic_window", ""),
                reset_hours=field.get("statistic_reset_hours") or "",
                **_units_chosen_earlier(row, field),
            )
        if posted is not None and f"name_{index}" in posted:
            row.update(
                **_name_posted(row, posted.get(f"name_{index}", "")),
                about=posted.get(f"about_{index}", ""),
                fixed=bool(posted.get(f"fixed_{index}")),
                window=posted.get(f"window_{index}", ""),
                reset_hours=posted.get(f"reset_hours_{index}", ""),
                **_units_posted(row, index, posted),
            )
        # One ticked already is shown whatever it is, so that it can be unticked.
        row["offers_fixed"] = row["offers_fixed"] or (row["forecast"] and row["fixed"])
    return row if row["detailed"] else None


def _asks_window(sample: dict) -> bool:
    """Whether the person must say what window a field's statistic is over: its
    array says it is a sum and not since when (#1037)."""
    return Declared(sample.get("time_statistic", INSTANT.statistic), sample.get("statistic_window", "")).window_unstated


def _windows(array: dict) -> list[tuple[str, str]]:
    """The windows a field's statistic may be over, as `(value, words)`. Only a
    forecast has a run it can be since the start of."""
    since_start = [(RUN_START, _("Since the forecast run started"))] if "run" in array["axes"] else []
    return [
        *since_start,
        (SINCE_RESET, _("Since its last reset: it starts again every few hours")),
        (PRECEDING_INTERVAL, _("The time since the step before")),
    ]


def _settled_window(array: dict, name: str, sample: dict, posted) -> tuple[dict, list[str]]:
    """`(the time statistic's window, as Variable fields, what is wrong with it)`:
    what the array says, or where it does not say, what the person chose."""
    from georiva.core.models.variable import MAX_RESET_HOURS

    if not _asks_window(sample):
        return {
            "statistic_window": sample.get("statistic_window", INSTANT.window),
            "statistic_reset_hours": sample.get("statistic_reset_hours"),
        }, []
    window = posted.get(f"window_{array['index']}", "")
    settled = {"statistic_window": window, "statistic_reset_hours": None}
    if window not in dict(_windows(array)):
        return settled, [_("Say what each value of “%(name)s” adds up.") % {"name": name}]
    if window == SINCE_RESET:
        hours = posted.get(f"reset_hours_{array['index']}", "").strip()
        if not (hours.isascii() and hours.isdigit() and 1 <= int(hours) <= MAX_RESET_HOURS):
            wrong = _("Say how many hours come between resets of “%(name)s”: a whole number, 1 to %(most)s.")
            return settled, [wrong % {"name": name, "most": MAX_RESET_HOURS}]
        settled["statistic_reset_hours"] = int(hours)
    return settled, []


def _proposed_fixed_fields(samples: dict) -> set[str]:
    """The fields whose sample shows them time-invariant: their run held whole
    holds its first step only, while another field read beside them holds more.
    Alone, one step proves nothing — every field of a run just begun holds one (#782)."""
    if not any(len(sample.get("steps") or ()) > 1 for sample in samples.values()):
        return set()
    return {path for path, sample in samples.items() if list(sample.get("steps") or ()) == [0]}


def _field_bounds(array: dict, low: float, high: float) -> tuple[float, float]:
    """The range a field is coloured by, from the one map of it that was read:
    rounded outward, and for one component of a vector — a wind's U or V — the
    same either side of zero. One map of U may blow mostly east and one of V
    mostly south; read alone each would lean its own way (#685)."""
    low, high = _nice_bounds(low, high)
    if _is_component(array) and low < 0 < high:
        widest = max(-low, high)
        return -widest, widest
    return low, high


def _is_component(array: dict) -> bool:
    """Whether a field is one component of a vector: so its name says, or its path has a lone `u` or `v`."""
    if "component" in f"{array['title']} {array['description']}".lower():
        return True
    return bool({"u", "v"} & set(_path_words(array["path"].lower())))


def _chosen_fields(ticked: list[dict], posted, samples: dict) -> tuple[list[dict], list[str], bool]:
    """`(the fields chosen, what is wrong with any of them, whether one has
    not been put to the operator yet)`. A field ticked for the first time comes
    back with nothing typed for it: its values are shown before they are taken."""
    if any(f"name_{array['index']}" not in posted for array in ticked):
        return [], [], True
    chosen, errors = [], []
    for array in ticked:
        index = array["index"]
        sample = samples.get(array["field"]) or {}
        name, wrong = _settled_name(index, array["label"], posted)
        errors += wrong
        units, wrong = _settled_units(index, array["unit"], name, posted)
        errors += wrong
        fixed = "run" in array["axes"] and bool(posted.get(f"fixed_{index}"))
        statistic = sample.get("time_statistic", INSTANT.statistic)
        if fixed and (problem := fixed_field_problem(statistic)):
            errors.append(f"“{name}”: {problem}")
        window, wrong = _settled_window(array, name, sample, posted)
        errors += wrong
        chosen.append(
            {
                # Its field key: its path, with its Selection after it where it has one (#830).
                "key": array["field"],
                "path": array["path"],
                "selection": array["selection"],
                "title": array["title"],
                "name": name,
                **units,
                "description": posted.get(f"about_{index}", "").strip(),
                "fixed": fixed,
                "time_statistic": statistic,
                **window,
                "standard_name": sample.get("standard_name", ""),
            }
        )
    return chosen, errors, False


# ── Step 4, for an Upstream store: wind speed and direction over a u and a v (ADR 0048) ──


def _vector_kinds() -> tuple[tuple[str, str], ...]:
    """What a vector over two fields can be shown as: the word for it, and the transform that computes it."""
    from georiva.core.models import Variable

    return (
        ("speed", Variable.TransformType.VECTOR_MAGNITUDE),
        ("direction", Variable.TransformType.VECTOR_DIRECTION),
    )


#: A path's word that names one part of a vector: `u` or `v`, with a height before or after (`10u`, `u10`).
_PART = re.compile(r"^(\d*)([uU])(\d*)$")

#: What separates the words of a path, kept when it is split.
_SEPARATORS = re.compile(r"([_/.\-]+)")


def _vector_pairs(fields: list[dict]) -> list[dict]:
    """Each two of `fields` that are one vector's eastward and northward parts:
    paths alike word for word but one, `u` in the first where the second has
    `v` (`wind_u_10m` and `wind_v_10m`), read at the same Selection (#830).
    With the path each of its quantities is named by — the `u` read as the
    quantity's word (`wind_speed_10m`) — and the Selection's values after it."""
    by_key = {field["field"]: field for field in fields}
    pairs = []
    for field in fields:
        parts = _SEPARATORS.split(field["path"])
        for at, word in enumerate(parts):
            found = _PART.match(word)
            if not found:
                continue
            v_path = "".join([*parts[:at], word.replace("u", "v").replace("U", "V"), *parts[at + 1 :]])
            selection = selection_of(field["selection"])
            v_field = by_key.get(field_key(v_path, selection))
            if v_field is None:
                continue
            before, _part, after = found.groups()
            values = [str(value) if isinstance(value, str) else f"{name}_{value}" for name, value in selection]
            named = {
                kind: "_".join(
                    [
                        "".join([*parts[:at], "_".join(filter(None, [before, kind, after])), *parts[at + 1 :]]),
                        *values,
                    ]
                )
                for kind, _transform in _vector_kinds()
            }
            pairs.append(
                {
                    "index": field["index"],
                    "v_index": v_field["index"],
                    # Its card follows the later of its two parts' cards.
                    "after": max((field, v_field), key=lambda part: part["order"])["index"],
                    "u": field["field"],
                    "v": v_field["field"],
                    "u_label": field["ident"],
                    "v_label": v_field["ident"],
                    "named": named,
                }
            )
            break
    return pairs


def _offered_vectors(pairs: list[dict], earlier: list[dict], posted) -> list[dict]:
    """Each pair, with its quantities on offer: shown by name, and ticked as
    posted, or as chosen on an earlier visit — never before the operator ticks it."""
    chosen = {(vector["u"], vector["transform"]) for vector in earlier}
    offered = []
    for pair in pairs:
        offers = []
        for kind, transform in _vector_kinds():
            name = f"{kind}_{pair['index']}"
            offers.append(
                {
                    "kind": kind,
                    "name": name,
                    "label": _spelt(pair["named"][kind]),
                    "chosen": bool(posted.get(name)) if posted is not None else (pair["u"], transform) in chosen,
                }
            )
        offered.append({**pair, "offers": offers})
    return offered


def _chosen_vectors(pairs: list[dict], posted) -> list[dict]:
    """The quantities an operator ticked, each to become a vector Variable over its pair."""
    return [
        {
            "u": pair["u"],
            "v": pair["v"],
            "transform": transform,
            "slug": pair["named"][kind],
            "name": _spelt(pair["named"][kind]),
        }
        for pair in pairs
        for kind, transform in _vector_kinds()
        if posted.get(f"{kind}_{pair['index']}")
    ]


def _mismatched_vectors(vectors: list[dict], chosen: list[dict]) -> list[str]:
    """Why a chosen speed or direction cannot be shown: its parts are stored in
    different units, so they are not one vector's (ADR 0048)."""
    units = {field["key"]: field["source_unit_id"] for field in chosen}
    pairs = {(vector["u"], vector["v"]) for vector in vectors if units.get(vector["u"]) != units.get(vector["v"])}
    return [
        _(
            "%(u)s and %(v)s are stored in different units, so GeoRiva cannot show a wind from them. "
            "Untick its speed and direction."
        )
        % {"u": u, "v": v}
        for u, v in sorted(pairs)
    ]


def _statistic_of(field: dict) -> dict:
    """A chosen field's time statistic, as Variable fields; `instant` for one chosen before it was kept."""
    return Declared(
        field.get("time_statistic", INSTANT.statistic),
        field.get("statistic_window", INSTANT.window),
        field.get("statistic_reset_hours"),
    ).fields()


def _planned_vectors(session: dict) -> list[PlannedVariable]:
    """The vector Variables chosen in step 4. A speed is in its parts' units and
    coloured from calm to the furthest either part reaches; a direction is in
    degrees, all the way round. Each is over time what both its parts are, where
    they are the same: a wind over two means is a mean (ADR 0051, #1077)."""
    from georiva.core.models import Unit, Variable

    parts = {field["key"]: field for field in session.get("chosen") or []}
    planned = []
    for vector in session.get("vectors") or []:
        u, v = parts.get(vector["u"]), parts.get(vector["v"])
        if u is None or v is None:
            continue
        if vector["transform"] == Variable.TransformType.VECTOR_MAGNITUDE:
            reach = max(abs(bound) for part in (u, v) for bound in (part["value_min"], part["value_max"]))
            units = {"unit_id": u["unit_id"], "source_unit_id": u["source_unit_id"], "value_max": reach}
        else:
            degrees, _created = Unit.objects.get_or_create(symbol="°", defaults={"name": "Degrees"})
            units = {"unit_id": degrees.pk, "source_unit_id": degrees.pk, "value_max": 360.0}
        planned.append(
            PlannedVariable(
                asset_key="",
                slug=vector["slug"],
                name=vector["name"],
                value_min=0.0,
                components=(vector["u"], vector["v"]),
                transform=vector["transform"],
                **units,
                **(_statistic_of(u) if _statistic_of(u) == _statistic_of(v) else {}),
            )
        )
    return planned


# ── Step 5: schedule and save ───────────────────────────────────────────────


@adds_a_feed(_harvest_feed)
def harvest_wizard_step5(request):
    from georiva.core.models import Catalog

    organisation = require_active_org(request)
    session = _session(request)
    another = request.method == "POST" and _sent_from_another(request, session, choices=True)
    if another:
        _say_moved_on(request, session)
    if not session.get("chosen") or not session.get("survey"):
        earlier = session.get("survey") or session.get("checking")
        return redirect("harvest_wizard_step4" if earlier else "harvest_wizard_step1")
    if another:
        return redirect("harvest_wizard_step5")

    # Only unclaimed catalogs of this organisation's: a catalog has one feed (ADR 0034).
    catalogs = Catalog.objects.filter(
        organisation=organisation, data_feed__isnull=True, push_feed__isnull=True
    ).order_by("name")
    title = session["collection_title"]
    store = session["survey"]["store"]
    # A forecast store's window rolls on run time; any other feed's is fixed (ADR 0044 §7).
    rolling = bool(store) and store["has_runs"]
    name_limits = _name_limits()
    form = {
        "catalog_mode": "create",
        "catalog_id": None,
        "new_catalog_name": title[: name_limits["new_catalog_name"]].strip(),
        "new_catalog_slug": _short_name(title),
        "feed_name": title[: name_limits["feed_name"]].strip(),
        "window_start": "",
        "window_end": "",
        "rolling_window_days": str(DEFAULT_ROLLING_WINDOW_DAYS),
        "interval_minutes": _default_cadence(store),
    }

    name_errors = {}
    if request.method == "POST":
        form.update({name: request.POST.get(name, "").strip() for name in form})
        form["new_catalog_slug"] = form["new_catalog_slug"] or _short_name(form["new_catalog_name"])
        plan, errors = _plan(form, session)
        name_errors = _name_errors(form)
        if name_errors:
            errors.append(_("Nothing was saved: see what is wrong beside each name marked below."))
        if not errors:
            try:
                feed = provision_harvest_feed(organisation, plan)
            except SetupRefused as refused:
                errors = [str(refused)]
        if errors:
            for error in errors:
                messages.error(request, error)
        else:
            request.session.pop(_SESSION_KEY, None)
            # The first harvest, so the operator's next look at the feed shows data.
            transaction.on_commit(feed.run_now)
            if feed.is_store:
                # Its steps are listed from now on, and the tile server draws each from the store (ADR 0044 §9).
                messages.success(
                    request,
                    _(
                        "“%(name)s” is set up. GeoRiva is now listing what the data store holds; nothing is being "
                        "copied. Its maps can be shown as soon as their steps are listed."
                    )
                    % {"name": feed.name},
                )
            else:
                messages.success(
                    request,
                    _("“%(name)s” is set up. GeoRiva is now listing what the catalog has; nothing is being copied.")
                    % {"name": feed.name},
                )
            return redirect("data_feed_detail", pk=feed.pk)

    return render(
        request,
        "georivaharvest/wizard_step5_save.html",
        {
            "session": session,
            "form": form,
            "name_limits": name_limits,
            "name_errors": name_errors,
            **_page_marks(session, choices=True),
            "catalogs": catalogs,
            "cadences": _cadences(store),
            "shown": [*session["chosen"], *(session.get("vectors") or [])],
            "confirmed": session.get("confirmed", []),
            "store": store,
            "rolling": rolling,
            "max_rolling_days": MAX_ROLLING_WINDOW_DAYS,
            "places": [place for place in _chunk_places(store) if place["declared"] in session.get("chunk_places", {})]
            if store
            else [],
            "declined_places": session.get("declined_places", []) if store else [],
            **_chrome(5, store=bool(store)),
        },
    )


def _name_limits() -> dict[str, int]:
    """How long each name typed on step 5 may be, by its box."""
    from georiva.core.models import Catalog
    from georiva.harvest.models import HarvestFeed

    return {
        "feed_name": _most(HarvestFeed),
        "new_catalog_name": _most(Catalog),
        "new_catalog_slug": _most(Catalog, "slug"),
    }


def _name_errors(form: dict) -> dict[str, str]:
    """What is wrong with each name typed on step 5, by its box: too long to be kept, or a
    short name that cannot be one. A new catalog's are not looked at when another is used."""
    from georiva.core.models import Catalog
    from georiva.core.provisioning import slug_is_valid

    creating = form["catalog_mode"] != "select"
    found = {box: _too_long(form[box], most) for box, most in _name_limits().items() if creating or box == "feed_name"}
    slug = form["new_catalog_slug"]
    if creating and form["new_catalog_name"] and not found["new_catalog_slug"] and not slug_is_valid(Catalog, slug):
        found["new_catalog_slug"] = _(
            "Use letters (a-z), digits and hyphens. Type a short name if none could be made from the name."
        )
    return {box: error for box, error in found.items() if error}


def _day(value: str) -> tuple[datetime | None, bool]:
    """`(the day, True)` for a date as a browser sends it, `(None, True)` for none
    given, and `(None, False)` for anything else."""
    if not value:
        return None, True
    try:
        return datetime.strptime(value, "%Y-%m-%d").replace(tzinfo=UTC), True
    except ValueError:
        return None, False


def _plan(form: dict, session: dict) -> tuple[FeedPlan | None, list[str]]:
    store = session["survey"]["store"]
    rolling = bool(store) and store["has_runs"]
    errors = []
    if not form["feed_name"]:
        errors.append(_("Please give this feed a name."))
    start = end = days = None
    if rolling:
        days = _whole(form["rolling_window_days"])
        if days is None or not 1 <= days <= MAX_ROLLING_WINDOW_DAYS:
            errors.append(
                _("Please say how many days of forecasts to keep: a whole number from 1 to %(most)d.")
                % {"most": MAX_ROLLING_WINDOW_DAYS}
            )
    else:
        start, start_ok = _day(form["window_start"])
        end, end_ok = _day(form["window_end"])
        if not (start_ok and end_ok):
            errors.append(_("Please give dates as a day, month and year."))
        elif start and end and end < start:
            errors.append(_("The last date is before the first."))
        if end:
            # The day named is shown whole: to its last second, which is as finely as the Schedule
            # step shows an end and a catalog is asked for one (#1077).
            end += timedelta(days=1, seconds=-1)
    interval = _whole(form["interval_minutes"])
    if interval not in dict(_cadences(store)):
        errors.append(_("Please choose how often to look for new data."))
    catalog_id = _whole(form["catalog_id"]) if form["catalog_mode"] == "select" else None
    if form["catalog_mode"] == "select" and catalog_id is None:
        errors.append(_("Please choose a catalog."))
    if errors:
        return None, errors

    if store:
        return _store_plan(form, session, interval, catalog_id, start, end, days), []
    pinned_buckets, asset_hosts = image_pins(session["chosen"], session.get("confirmed", []))
    return (
        FeedPlan(
            name=form["feed_name"],
            upstream_url=session["upstream_url"],
            upstream_collection_id=session["collection_id"],
            variables=planned_images(session["chosen"]),
            interval_minutes=interval,
            window_start=start,
            window_end=end,
            catalog_id=catalog_id,
            new_catalog_name=form["new_catalog_name"],
            new_catalog_slug=form["new_catalog_slug"],
            pinned_buckets=pinned_buckets,
            asset_hosts=asset_hosts,
            surveyed_assets=_seen(session["survey"]["assets"]),
        ),
        [],
    )


def planned_images(chosen: list[dict]) -> list[PlannedVariable]:
    """A Variable for each image chosen, mapped from its asset key."""
    return [
        PlannedVariable(
            asset_key=image["key"],
            name=image["name"],
            unit_id=image["unit_id"],
            source_unit_id=image["source_unit_id"],
            water=image["water"],
            value_min=image["value_min"],
            value_max=image["value_max"],
        )
        for image in chosen
    ]


def image_pins(chosen: list[dict], confirmed: list[dict]) -> tuple[dict[str, str], list[str]]:
    """`(pinned buckets, asset hosts)`: only the confirmed places the chosen images are actually in."""
    used = {(image["host"], image["bucket"]) for image in chosen}
    buckets = {
        location["bucket"]: location["host"]
        for location in confirmed
        if location["bucket"] and (location["host"], location["bucket"]) in used
    }
    hosts = sorted(
        location["host"] for location in confirmed if not location["bucket"] and (location["host"], "") in used
    )
    return buckets, hosts


def planned_fields(session: dict) -> list[PlannedVariable]:
    """A Variable for each field of a store chosen, mapped from its array's
    path at its Selection (#830), then one for each wind chosen over two of them."""
    return [
        PlannedVariable(
            # By its array's path, at its Selection (#830); a field chosen before either was kept is its path.
            asset_key=field.get("path", field["key"]),
            selection=field.get("selection") or {},
            slug=_selection_slug(field.get("path", field["key"]), field.get("selection") or {}),
            name=field["name"],
            unit_id=field["unit_id"],
            source_unit_id=field["source_unit_id"],
            water=field["water"],
            value_min=field["value_min"],
            value_max=field["value_max"],
            description=field["description"],
            fixed_field=field.get("fixed", False),
            **_statistic_of(field),
            standard_name=field.get("standard_name", ""),
        )
        for field in session["chosen"]
    ] + _planned_vectors(session)


def _store_plan(form: dict, session: dict, interval, catalog_id, start, end, days) -> FeedPlan:
    """The plan for a feed over an Upstream store: its Variables are mapped
    from arrays by their full path, and its Pinned locations are the store's
    own place and each place its data lives that the operator confirmed."""
    store, confirmed = session["survey"]["store"], session.get("confirmed", [])
    return FeedPlan(
        name=form["feed_name"],
        upstream_url=session["upstream_url"],
        upstream_collection_id=session["collection_id"],
        variables=planned_fields(session),
        interval_minutes=interval,
        window_start=start,
        window_end=end,
        catalog_id=catalog_id,
        new_catalog_name=form["new_catalog_name"],
        new_catalog_slug=form["new_catalog_slug"],
        pinned_buckets=store_pins(confirmed)[0],
        asset_hosts=store_pins(confirmed)[1],
        surveyed_assets=_seen_arrays(store["arrays"]),
        store_href=store["href"],
        rolling_window_days=days,
        pinned_chunk_locations=dict(session.get("chunk_places", {})),
    )


def store_pins(confirmed: list[dict]) -> tuple[dict[str, str], list[str]]:
    """`(pinned buckets, asset hosts)` the store's own place pins, once confirmed."""
    buckets = {location["bucket"]: location["host"] for location in confirmed if location["bucket"]}
    return buckets, sorted(location["host"] for location in confirmed if not location["bucket"])


def _selection_slug(path: str, selection: dict) -> str:
    """The short name a field read at `selection` is given: its path's, with the
    values chosen after it; empty — its path's alone — for a field with none."""
    if not selection:
        return ""
    words = [str(value) if isinstance(value, str) else f"{name} {value}" for name, value in sorted(selection.items())]
    return slugify(" ".join([path, *words]))


def _seen_arrays(arrays) -> list[dict]:
    """The arrays of a store a survey offered, as a feed remembers them: by
    path, where an items feed remembers asset keys, with the values of each
    extra axis it offered them at (#830)."""
    seen = []
    for array in arrays:
        array = array if isinstance(array, dict) else {**asdict(array), "offered": array.offered}
        if array["offered"]:
            seen.append({"key": array["path"], "title": array["title"]})
            if array.get("selectable"):
                seen[-1]["selectable"] = array["selectable"]
    return seen


def seen_again(feed, store) -> list[dict]:
    """:func:`_seen_arrays` of a new survey of the store `feed` reads: those it was offered
    before that cross the 180° line stay, for it goes on reading them (#1077)."""
    kept = [asset for asset in feed.surveyed_assets or [] if asset.get("key") in store.crossing]
    return _seen_arrays(store.arrays) + kept


def _seen(assets) -> list[dict]:
    """The readable raster asset keys a survey saw, as a feed remembers them."""
    seen = []
    for asset in assets:
        asset = asset if isinstance(asset, dict) else asdict(asset)
        if asset["readable"]:
            seen.append({"key": asset["key"], "title": asset["title"]})
    return seen


# ── Re-check upstream, on a feed that exists ────────────────────────────────


_RECHECK_KEY = "georiva_harvest_recheck"

#: How many re-checks of one feed a session keeps open at once: one per tab, near enough.
_OPEN_CHECKS = 5


def harvest_recheck_upstream(request, pk):
    """Survey a feed's Upstream again and put to the operator what changed.
    Nothing is taken from it without their yes (ADR 0042 §9).

    The survey runs off the request (#695). Opening the page starts one —
    always afresh — and sends the operator to it by its token (`?check=`);
    that page waits for it, and reloading it starts nothing. Saving acts on
    the survey the page showed, kept server-side under the token: the Upstream
    is not read again, and only what that survey proposed can be taken. A
    check this session did not open is never saved.
    """
    from .models import HarvestFeed

    feed = get_object_or_404(scoped_queryset(request, HarvestFeed.objects.all()), pk=pk)
    feed_permissions.require(feed_permissions.may_change(request.user, feed))
    here = reverse("harvest_recheck_upstream", kwargs={"pk": feed.pk})
    checks = request.session.get(_RECHECK_KEY, {})
    opened = checks.get(str(feed.pk), {})
    token = request.POST.get("check") or request.GET.get("check")

    if request.method == "GET" and not token:
        token = background_survey.start(feed.upstream_url, feed.upstream_collection_id, feed.store_href)
        opened = {**opened, token: time.time()}
        checks[str(feed.pk)] = dict(sorted(opened.items(), key=lambda check: check[1])[-_OPEN_CHECKS:])
        request.session[_RECHECK_KEY] = checks
        return redirect(f"{here}?check={token}")
    if token not in opened:
        messages.error(request, _("That check of the catalog was not started here. GeoRiva is checking it again."))
        return redirect(here)

    wait = _wait_for(token, opened[token])
    if wait.found is None:
        if request.method == "POST":
            # Never saved blind: a save acts on a survey the operator was shown.
            if wait.running:
                messages.error(request, _("The catalog is still being checked, so nothing was saved yet."))
                return redirect(f"{here}?check={token}")
            gone = _("That check of the catalog is no longer kept, so nothing was saved. GeoRiva will check again.")
            messages.error(request, gone)
            return redirect(here)
        if wait.error:
            messages.error(request, wait.error)
        return render(
            request,
            "georivaharvest/recheck_checking.html",
            {"feed": feed, "wait": wait, "again": here, "check": token, **_recheck_chrome(request, feed)},
        )
    found = wait.found

    # Still the shape the feed was set up for: a feed's shape is fixed (ADR 0044 §1).
    fits = found.harvestable and found.shape.value == feed.upstream_shape
    if feed.is_store and found.shape is Shape.UNMAPPABLE_STORE:
        # Not over maps across the 180° line, where it reads nothing else: it reads them as before (#1077).
        read = {row.asset_key for row in feed.variable_mappings.all()}
        fits = bool(read) and read <= found.store.crossing
    reason = found.reason or _("This collection is no longer published the way it was when this feed was set up.")
    if feed.is_store:
        return _recheck_store(request, feed, found, fits, reason, token)

    allowed = feed.allowed_asset_hosts
    new = [
        location
        for location in found.proposed_locations
        if feed.pinned_buckets.get(location.bucket) != location.host
        if location.bucket or location.host not in allowed
    ]

    if request.method == "POST" and fits:
        # By place, not by position, and only those the survey shown proposed.
        ticked = set(request.POST.getlist("allow"))
        buckets, hosts = found.pins([location for location in new if f"{location.bucket}|{location.host}" in ticked])
        feed.pinned_buckets = {**feed.pinned_buckets, **buckets}
        feed.asset_hosts = sorted({*feed.asset_hosts, *hosts})
        feed.surveyed_assets = _seen(found.assets)
        feed.save()
        if buckets or hosts:
            messages.success(request, _("GeoRiva may now read this feed's files from the places you allowed."))
        else:
            messages.success(request, _("The catalog was checked again. Nothing about where its files are changed."))
        _close_checks(request, feed)
        return redirect("harvest_settings_upstream", pk=feed.pk)

    return render(
        request,
        "georivaharvest/recheck_upstream.html",
        {
            "feed": feed,
            "found": found,
            "fits": fits,
            "reason": reason,
            "new": [{"value": f"{location.bucket}|{location.host}", "host": location.host} for location in new],
            "readable": [asset for asset in found.assets if asset.readable],
            "check": token,
            **_recheck_chrome(request, feed),
        },
    )


def _close_checks(request, feed) -> None:
    """A save closes every re-check of the feed this session has open: each
    was a survey of the feed as it stood before, and is not saved over it."""
    checks = request.session.get(_RECHECK_KEY, {})
    if checks.pop(str(feed.pk), None) is not None:
        request.session[_RECHECK_KEY] = checks


def _recheck_chrome(request, feed) -> dict:
    """A re-check is a page under the feed's Upstream step, where what it may read is (ADR 0061 §6)."""
    from georiva.core.views.feed_settings import UPSTREAM, settings_context

    return settings_context(
        request,
        feed,
        UPSTREAM,
        trail=[{"url": None, "label": _("Check the catalog again")}],
        title=_("Check the catalog again"),
    )


def _recheck_store(request, feed, found, fits: bool, reason: str, token: str):
    """The re-check of a feed over an Upstream store (ADR 0044 §1, §8, §11).

    What it can find, each put to the operator separately: arrays newly seen
    (or gone), offered to the mapping; places the store's data is newly said to
    live in, pinned, and pins it no longer mentions, removed; a new address
    for the store, adopted — its rows follow at the next harvest, which
    rewrites their hrefs. A verdict that turned into a refusal is recorded on
    the feed: its harvests stop with that reason, and its rows stand, until a
    re-check that finds the store usable again is saved. A store that did not
    open is shown with why and recorded nowhere: it may open a moment later (#1077).
    """
    from .models import HarvestFeed

    if not fits:
        if found.reached_by_reading and feed.upstream_refusal != reason:
            HarvestFeed.objects.filter(pk=feed.pk).update(upstream_refusal=reason)
        return render(
            request,
            "georivaharvest/recheck_store.html",
            {
                "feed": feed,
                "found": found,
                "fits": False,
                "not_read": not found.reached_by_reading,
                "again": reverse("harvest_recheck_upstream", kwargs={"pk": feed.pk}),
                "reason": reason,
                "check": token,
                **_recheck_chrome(request, feed),
            },
        )

    store = found.store
    surveyed = {key for key, _label in feed.surveyed_asset_keys}
    # What this feed reads across the 180° line is refused to a new feed, not taken from this one.
    crossing = store.crossing & surveyed
    offered = {array.path for array in store.offered} | crossing
    new_arrays = [array for array in store.offered if array.path not in surveyed]
    gone_arrays = sorted(surveyed - offered)
    # An array still offered at other values of its extra axes (#830): offered again, and
    # each mapping read at a value no longer among them named, for the operator to change.
    selectable = feed.surveyed_selectable
    changed_arrays = [
        array
        for array in store.offered
        if array.path in surveyed and (array.selectable or []) != selectable.get(array.path, [])
    ]
    lost_selections = _lost_selections(feed, store)
    places = _chunk_places({"chunk_locations": store.chunk_locations, "chunk_regions": store.chunk_regions})
    new_places = [place for place in places if place["declared"] not in feed.pinned_chunk_locations]
    declared = {place["declared"] for place in places}
    gone_places = [
        {"declared": pinned, "name": pinned.partition("://")[2].rstrip("/")}
        for pinned in feed.pinned_chunk_locations
        if pinned not in declared
    ]
    moved_to = store.href if store.href != feed.store_href else ""
    own = found.locations[0] if found.locations else None
    # A store at a new host is read there only once that host is allowed: adopting the address allows it.
    own_to_pin = None
    if moved_to and own is not None and own.proposed:
        pinned = feed.pinned_buckets.get(own.bucket) == own.host if own.bucket else own.host in feed.allowed_asset_hosts
        own_to_pin = None if pinned else own
    # Judged now, as each harvest will judge it, by the feed's own rules: the
    # survey shown may be older than where the host resolves (ADR 0042 §9).
    moved_refusal = _store_address_refusal(feed, moved_to, own_to_pin) if moved_to else ""

    if request.method == "POST":
        posted = request.POST
        changed = []
        allow, forget = set(posted.getlist("allow_place")), set(posted.getlist("forget_place"))
        pins = dict(feed.pinned_chunk_locations)
        for place in new_places:
            if place["usable"] and place["declared"] in allow:
                pins[place["declared"]] = place["region"]
        for place in gone_places:
            if place["declared"] in forget:
                pins.pop(place["declared"], None)
        if pins != feed.pinned_chunk_locations:
            feed.pinned_chunk_locations = pins
            changed.append("pinned_chunk_locations")
        if moved_to and posted.get("adopt_store") == moved_to and moved_refusal:
            messages.error(
                request,
                _("The new address was not adopted: %(why)s. This feed still reads from %(old)s.")
                % {"why": moved_refusal, "old": feed.store_href},
            )
        elif moved_to and posted.get("adopt_store") == moved_to:
            feed.store_href = moved_to
            changed.append("store_href")
            if own_to_pin is not None:
                buckets, hosts = found.pins([own_to_pin])
                feed.pinned_buckets = {**feed.pinned_buckets, **buckets}
                feed.asset_hosts = sorted({*feed.asset_hosts, *hosts})
                changed += ["pinned_buckets", "asset_hosts"]
        if (new_arrays or gone_arrays or changed_arrays) and posted.get("offer_arrays"):
            feed.surveyed_assets = seen_again(feed, store)
            changed.append("surveyed_assets")
        if feed.upstream_refusal:
            # Seen usable again, and saved by the operator: its harvests may run.
            feed.upstream_refusal = ""
            changed.append("upstream_refusal")
        # Saved with nothing to confirm, this writes no field, and its collection
        # still becomes what the feed harvests (#760).
        feed.save(update_fields=changed)
        if "pinned_chunk_locations" in changed:
            _republish(feed)
        # The full pass over every run in the window, closed ones too: a store
        # rewritten upstream is noticed here, and an adopted address followed.
        transaction.on_commit(feed.run_now)
        if set(changed) - {"upstream_refusal"}:
            messages.success(request, _("The feed now follows what you confirmed. GeoRiva is looking at it again."))
        else:
            messages.success(request, _("The catalog was checked again. GeoRiva is looking at its data again."))
        _close_checks(request, feed)
        return redirect("harvest_settings_upstream", pk=feed.pk)

    return render(
        request,
        "georivaharvest/recheck_store.html",
        {
            "feed": feed,
            "found": found,
            "fits": True,
            "reason": reason,
            "new_arrays": new_arrays,
            "gone_arrays": gone_arrays,
            "changed_arrays": changed_arrays,
            "lost_selections": lost_selections,
            "crossing": [array for array in store.arrays if array.path in crossing],
            "unoffered": [array for array in store.arrays if not array.offered and array.path not in crossing],
            "new_places": new_places,
            "gone_places": gone_places,
            "moved_to": moved_to,
            "moved_refusal": moved_refusal,
            "new_host": own_to_pin.host if own_to_pin is not None else "",
            "check": token,
            **_recheck_chrome(request, feed),
        },
    )


def _lost_selections(feed, store) -> list[str]:
    """Each mapped Variable read at a Selection the store no longer offers, by
    name: its harvests stop until its mapping is changed (#830)."""
    offered = {array.path: {axis["name"]: axis["values"] for axis in array.selectable} for array in store.offered}
    lost = []
    for mapping in feed.variable_mappings.select_related("variable").exclude(selection={}):
        axes = offered.get(mapping.asset_key)
        selection = mapping.selection or {}
        if axes is None:
            continue  # a gone array is said so on its own
        if not chooses(selection, axes):
            lost.append(f"{mapping.variable.name} ({described(selection_of(selection))})")
    return lost


def _store_address_refusal(feed, href: str, own_to_pin) -> str:
    """Why `feed` may not adopt the store at `href`, or "": the Asset host
    allowlist's rules with the feed's word on plain `http`, the host it would
    pin on adopting counted as allowed."""
    hosts = {*feed.allowed_asset_hosts, *([own_to_pin.host] if own_to_pin is not None else [])}
    allowlist = AssetHostAllowlist(hosts, allow_http=feed.allow_http, resolve=feed.upstream_client().resolve_host)
    return allowlist.refusal(href) or ""


def _republish(feed) -> None:
    """Tell the tile server again what it reads each of the feed's Store assets
    with, now that its Pinned locations changed (ADR 0044 §9)."""
    from georiva.core.machine_plane.remote_assets import publish_remote_assets

    collection = feed.collection
    if collection is None:
        return
    for variable in feed.mapped_variables(collection).values():
        publish_remote_assets(variable)
