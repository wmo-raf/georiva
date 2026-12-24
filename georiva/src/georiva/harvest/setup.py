"""
Setting a Harvest feed up: everything the Harvest Feed Wizard saves, together or not at all (ADR 0042 §2).

One call creates the Catalog (or takes an unclaimed one), the feed with its
Pinned locations, the collection it harvests into, a Variable per chosen asset
— or, for an Upstream store, per chosen array (ADR 0044 §8) — and the Variable
mapping. A Variable that is already there is taken as it is:
what an operator has hand-tuned is never overwritten.

Another adds Variables to a feed that exists, from a fresh survey of its
Upstream (ADR 0061 §6): the same Variables and mapping rows, made the same way.
"""

from __future__ import annotations

import itertools
from dataclasses import dataclass, field
from datetime import datetime

from django.core.exceptions import ValidationError
from django.db import DataError, IntegrityError, models, transaction
from django.utils.text import slugify
from django.utils.translation import gettext as _


class SetupRefused(Exception):
    """The feed could not be set up, and nothing was saved. Its message is for the operator."""


@dataclass(frozen=True)
class PlannedVariable:
    #: The upstream asset key, or for an Upstream store the array's full path in it.
    asset_key: str
    name: str
    #: The served unit: the operator's choice of how its values are shown.
    unit_id: int
    #: The value range, in the source unit, as every stored number is (ADR 0046 §9).
    value_min: float
    value_max: float
    description: str = ""
    #: The unit the Upstream's bytes are in (ADR 0046 §9); the served unit when `None`.
    source_unit_id: int | None = None
    #: Whether its values are water, so that kg m-2 may be shown in mm (ADR 0046 §6).
    water: bool = False
    #: For a vector over two of the store's arrays (ADR 0048): their paths, u then
    #: v, and which quantity of them it is. It is not mapped: `asset_key` is empty.
    components: tuple[str, str] | None = None
    transform: str = ""
    #: Its short name, for a vector; any other's is its asset key's.
    slug: str = ""
    #: Whether the store holds its array at a run's first step only (#782).
    fixed_field: bool = False
    #: The value of each extra axis its array is read at, for one with any (#830).
    selection: dict = field(default_factory=dict)
    #: What its array declares of its time statistic (ADR 0051); `instant` when it says nothing.
    time_statistic: str = "instant"
    statistic_window: str = ""
    statistic_reset_hours: int | None = None
    #: The CF standard name its array declares, where it declares one (ADR 0066 §19).
    standard_name: str = ""


@dataclass(frozen=True)
class FeedPlan:
    name: str
    upstream_url: str
    upstream_collection_id: str
    variables: list[PlannedVariable]
    interval_minutes: int = 1440
    window_start: datetime | None = None
    window_end: datetime | None = None
    #: An unclaimed catalog of the organisation's to harvest into, by pk; or a new one's name and slug.
    catalog_id: int | None = None
    new_catalog_name: str = ""
    new_catalog_slug: str = ""
    pinned_buckets: dict[str, str] = field(default_factory=dict)
    asset_hosts: list[str] = field(default_factory=list)
    surveyed_assets: list[dict] = field(default_factory=list)
    #: What follows is an Upstream store's alone (ADR 0044): its address, the
    #: Rolling window of a forecast store, and the places its data is read from.
    store_href: str = ""
    rolling_window_days: int | None = None
    pinned_chunk_locations: dict[str, str] = field(default_factory=dict)


def provision_harvest_feed(organisation, plan: FeedPlan):
    """Create the feed `plan` describes, owned by `organisation`. Raises
    `SetupRefused` — having saved nothing — when it cannot."""
    from .models import HarvestFeed, UpstreamShape

    if not plan.variables:
        raise SetupRefused(_("Choose at least one kind of image to show."))
    slugs = _slugs(plan.variables)

    try:
        with transaction.atomic():
            feed = HarvestFeed.objects.create(
                catalog=_catalog(organisation, plan),
                name=plan.name,
                upstream_url=plan.upstream_url,
                upstream_collection_id=plan.upstream_collection_id,
                window_start=plan.window_start,
                window_end=plan.window_end,
                interval_minutes=plan.interval_minutes,
                pinned_buckets=dict(plan.pinned_buckets),
                asset_hosts=list(plan.asset_hosts),
                surveyed_assets=list(plan.surveyed_assets),
                upstream_shape=UpstreamShape.STORE if plan.store_href else UpstreamShape.ITEMS,
                store_href=plan.store_href,
                rolling_window_days=plan.rolling_window_days,
                pinned_chunk_locations=dict(plan.pinned_chunk_locations),
            )
            # A Variable curated here before is the operator's, as it stands.
            _create_variables(feed, feed.ensure_collection(), plan.variables, slugs, take_existing=True)
    except (IntegrityError, DataError) as clash:
        raise SetupRefused(_("This could not be saved: %(why)s") % {"why": clash}) from clash
    except ValidationError as refused:
        # A served unit the source unit cannot be shown in (ADR 0046 §4).
        raise SetupRefused(" ".join(refused.messages)) from refused
    return feed


def add_harvest_variables(
    feed,
    variables: list[PlannedVariable],
    *,
    pinned_buckets: dict[str, str] | None = None,
    asset_hosts: list[str] | None = None,
    pinned_chunk_locations: dict[str, str] | None = None,
    surveyed_assets: list[dict] | None = None,
) -> list:
    """Add `variables` to `feed`, which exists, from a fresh survey of its
    Upstream (ADR 0061 §6): each a new Variable of its collection with its row
    of the mapping, and the places the operator allowed pinned on the feed.

    A new Variable never takes one already there: a short name another
    Variable of the collection holds is given the first number free after it.
    Together or not at all: raises `SetupRefused`, having saved nothing, when it
    cannot. Returns the Variables made, in the order planned."""
    from georiva.core.models import Variable

    if not variables:
        raise SetupRefused(_("Choose at least one to add."))
    wanted = _slugs(variables)
    try:
        with transaction.atomic():
            collection = feed.ensure_collection()
            existing = Variable.objects.filter(collection=collection)
            taken = set(existing.values_list("slug", flat=True))
            slugs = []
            for slug in wanted:
                slugs.append(_free_slug(slug, taken))
                taken.add(slugs[-1])
            last = existing.aggregate(last=models.Max("sort_order"))["last"]
            made = _create_variables(
                feed,
                collection,
                variables,
                slugs,
                take_existing=False,
                first_position=0 if last is None else last + 1,
            )
            feed.pinned_buckets = {**feed.pinned_buckets, **(pinned_buckets or {})}
            feed.asset_hosts = sorted({*feed.asset_hosts, *(asset_hosts or [])})
            feed.pinned_chunk_locations = {**feed.pinned_chunk_locations, **(pinned_chunk_locations or {})}
            changed = ["pinned_buckets", "asset_hosts", "pinned_chunk_locations"]
            if surveyed_assets is not None:
                feed.surveyed_assets = list(surveyed_assets)
                changed.append("surveyed_assets")
            feed.save(update_fields=changed)
    except (IntegrityError, DataError) as clash:
        raise SetupRefused(_("This could not be saved: %(why)s") % {"why": clash}) from clash
    except ValidationError as refused:
        raise SetupRefused(" ".join(refused.messages)) from refused
    return made


def _slugs(variables: list[PlannedVariable]) -> list[str]:
    """The short name each planned Variable asks for; refused when one is empty or two are alike."""
    slugs = [slugify(variable.slug or variable.asset_key)[:100] for variable in variables]
    if "" in slugs or len(set(slugs)) < len(slugs):
        raise SetupRefused(_("Two of the chosen images would get the same short name. Choose one of them."))
    return slugs


def _free_slug(slug: str, taken: set[str]) -> str:
    """`slug`, or — when it is taken — it with the first number free after it."""
    if slug not in taken:
        return slug
    for number in itertools.count(2):
        suffix = f"-{number}"
        candidate = f"{slug[: 100 - len(suffix)]}{suffix}"
        if candidate not in taken:
            return candidate
    raise AssertionError("unreachable")


def _create_variables(
    feed, collection, variables: list[PlannedVariable], slugs: list[str], *, take_existing: bool, first_position=0
) -> list:
    """A Variable of `collection` per planned one, under its slug, and its row
    of the feed's Variable mapping; a vector over two arrays has none (ADR
    0048). Each takes its place in the order planned (#763). With
    `take_existing`, a Variable already under the slug is taken as it stands."""
    from georiva.core.models import Variable

    from .models import VariableMapping

    # A typed name was checked where it was typed; one made of a wind's paths was never shown to be.
    longest = Variable._meta.get_field("name").max_length
    made = []
    for position, (slug, planned) in enumerate(zip(slugs, variables, strict=True), start=first_position):
        fields = {
            "name": (planned.name or planned.asset_key or slug)[:longest],
            "unit_id": planned.unit_id,
            "source_unit_id": planned.source_unit_id or planned.unit_id,
            "water": planned.water,
            "value_min": planned.value_min,
            "value_max": planned.value_max,
            "description": planned.description,
            "sort_order": position,
            "time_statistic": planned.time_statistic,
            "statistic_window": planned.statistic_window,
            "statistic_reset_hours": planned.statistic_reset_hours,
            "standard_name": _standard_name(planned),
            **_vector_fields(planned),
        }
        if take_existing:
            variable, _created = Variable.objects.get_or_create(collection=collection, slug=slug, defaults=fields)
        else:
            variable = Variable.objects.create(collection=collection, slug=slug, **fields)
        if planned.components is None:
            VariableMapping.objects.create(
                feed=feed,
                asset_key=planned.asset_key,
                selection=dict(planned.selection),
                variable=variable,
                fixed_field=planned.fixed_field,
            )
        made.append(variable)
    return made


def _standard_name(planned: PlannedVariable) -> str:
    """What it measures: what its array declares, else what its short name says (ADR 0066 §19)."""
    from georiva.core.models import Unit

    from .standard_names import standard_name_for

    unit_id = planned.source_unit_id or planned.unit_id
    unit = Unit.objects.filter(pk=unit_id).values_list("symbol", flat=True).first() or ""
    return standard_name_for(
        planned.asset_key or planned.slug,
        declared=planned.standard_name,
        unit=unit,
        transform=planned.transform,
        components=planned.components or (),
    )


def _vector_fields(planned: PlannedVariable) -> dict:
    """What makes a planned vector a vector Variable: its transform, and its u
    and v named by their paths in the store (ADR 0048)."""
    if planned.components is None:
        return {}
    u, v = planned.components
    return {
        "transform_type": planned.transform,
        "sources": [
            {"type": "u_component", "value": {"source_name": u}},
            {"type": "v_component", "value": {"source_name": v}},
        ],
    }


def _catalog(organisation, plan: FeedPlan):
    """The catalog to harvest into: the organisation's own and unclaimed, or a new one."""
    from georiva.core.models import Catalog
    from georiva.core.provisioning import catalog_slug_taken

    if plan.catalog_id is None:
        slug = plan.new_catalog_slug or slugify(plan.new_catalog_name)
        if not plan.new_catalog_name or not slug:
            raise SetupRefused(_("Please enter a name for the new catalog."))
        if catalog_slug_taken(organisation, slug):
            raise SetupRefused(_("A catalog with the short name “%(slug)s” already exists.") % {"slug": slug})
        return Catalog.objects.create(
            organisation=organisation,
            name=plan.new_catalog_name,
            slug=slug,
            file_format=Catalog.FileFormat.ZARR if plan.store_href else Catalog.FileFormat.GEOTIFF,
        )

    # Scoped at the point of use: a wizard session outlives a move to another organisation's host.
    catalog = Catalog.objects.filter(pk=plan.catalog_id, organisation=organisation).first()
    if catalog is None:
        raise SetupRefused(_("Please choose a catalog."))
    if getattr(catalog, "data_feed", None) is not None or getattr(catalog, "push_feed", None) is not None:
        raise SetupRefused(_("This catalog already has a feed. A catalog has at most one feed."))
    return catalog
