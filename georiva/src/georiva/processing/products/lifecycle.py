"""Publishing a product, and the rest of its life: process versions followed, deleted, run, paused."""

from __future__ import annotations

import logging
from dataclasses import dataclass, field

from django.db import transaction
from django.utils import timezone

from ..units import unit_hash
from ..workflows import load
from ..workflows import run as workflow
from . import checks, drafts, events, forecast_runs, reading, signals, unit_list
from .constants import RUN

logger = logging.getLogger(__name__)


@dataclass
class PublishPlan:
    """What publishing a product does (ADR 0066 §12)."""

    #: The digest it is published at.
    digest: str
    #: It was never published: every unit runs.
    first: bool
    #: Its digest changed: every output is made again.
    rebuild: bool
    #: The units that run.
    run: list
    #: The units whose outputs are withdrawn: no longer made. Not those of a run that is open again, or
    #: has aged out of its forecast.
    retract: list
    #: What changed since it was published, in words (``drafts.what_changed``).
    changed: list = None
    #: Why each product reading what it makes stops running once it is published, in words
    #: (``checks.readers_held_by``).
    held: list = field(default_factory=list)


def plan(product) -> PublishPlan:
    """What publishing ``product`` — its draft, if it has one — would do. Raises
    ``ValidationError`` with every reason it cannot be published."""
    target = drafts.edited(product)
    checks.validate(target)
    digest = target.digest()
    wanted = unit_list.units(target)
    held = checks.readers_held_by(target)
    if not product.published_digest:
        return PublishPlan(digest, first=True, rebuild=False, run=wanted, retract=[], held=held)
    rebuild = digest != product.published_digest
    kept = {unit_hash(unit) for unit in unit_list.kept_units(target, read=forecast_runs.run_collections(product))}
    made = _made_units(product)
    retract = [unit for unit in made if unit_hash(unit) not in kept]
    changed = drafts.what_changed(product)
    if rebuild:
        return PublishPlan(digest, first=False, rebuild=True, run=wanted, retract=retract, changed=changed, held=held)
    live = {unit_hash(unit) for unit in unit_list.units(product)}
    added = [unit for unit in wanted if unit_hash(unit) not in live]
    return PublishPlan(digest, first=False, rebuild=False, run=added, retract=retract, changed=changed, held=held)


def _made_units(product) -> list[dict]:
    """The units of ``product`` with an output, as the engine recorded them."""
    from ..models import DerivationRun

    runs = DerivationRun.objects.filter(engine_type=product.engine_type, produced_item__isnull=False)
    return [run.unit_key for run in runs.order_by("pk")]


def publish(product) -> PublishPlan:
    """Validate ``product`` and make it — its draft, if it has one — live at its digest (ADR 0066 §12).

    A changed digest makes every output stale; the next run rebuilds them, and an
    output no unit makes any more is retracted. Changed variant values only
    retract the outputs of the removed units; the new ones are the plan's to run.
    A unit no longer made is forgotten whether or not it has an output: parked or
    failed, nothing makes it again.

    The product is read again, its row held, before it is planned: what is published is what
    is stored, not what was changed on ``product`` unsaved. An edit saved until then is
    published with it, a later one waits and is a draft beside it (``drafts.edit``).

    A product that was held back by this one and is no longer is caught up with what it missed.
    """
    from ..models import DerivedProduct

    with transaction.atomic():
        drafts.lock(product)
        planned = plan(product)
        target = drafts.edited(product)
        # The forecasts its outputs were made from: asked before it reads any other.
        read = [] if planned.first else forecast_runs.run_collections(product)
        same_lookback = checks.lookback(target) == checks.lookback(product)
        held = [] if planned.first or same_lookback else checks.held_by(product)
        product.graph, product.arguments, product.variants = target.graph, target.arguments, target.variants
        product.draft = None
        product.published_digest = planned.digest
        product.published_versions = workflow.process_versions(product.graph)
        product.published_at = timezone.now()
        product.state = DerivedProduct.State.LIVE
        product.save()
        if planned.rebuild:
            mark_outputs_stale(product)
        # The units gone first, their outputs recorded with their unit; then any other output
        # no unit makes any more (a range that moved).
        if not planned.first:
            _forget_units_gone(product, read)
            _retract_unmade(product, read)
        for reader in held:
            if not checks.held_back(reader):
                _queue_catch_up(reader)
    return planned


def mark_outputs_stale(product) -> int:
    """Every output of ``product`` is computed again on its next run, whatever its inputs did."""
    from georiva.core.models import Item

    stale = 0
    for item in Item.objects.filter(collection__in=reading.output_collections(product)):
        properties = dict(item.properties or {})
        derivation = dict(properties.get("derivation") or {})
        derivation["input_hash"] = ""
        properties["derivation"] = derivation
        item.properties = properties
        item.save(update_fields=["properties"])
        stale += 1
    return stale


def _retract_unmade(product, read) -> None:
    """Withdraw the outputs no unit of ``product`` makes any more (a fixed range that moved), but those of a
    run that is open again or has aged out of the forecasts it ``read``."""
    from georiva.core.models import Item
    from georiva.events.context import ensure_context

    # Read before the units are: an output made meanwhile, of a period that arrived, is not taken for one gone.
    outputs = [(c.slug, list(Item.objects.filter(collection=c))) for c in reading.output_collections(product)]
    made = {}
    for unit in unit_list.kept_units(product, read=read):
        made.setdefault(unit_list.variant_collection(product, unit)[0], set()).add(unit_list._output_key(product, unit))
    with ensure_context(actor="system:products", organisation_id=product.organisation_id):
        for slug, found in outputs:
            kept = made.get(slug, set())
            for item in [item for item in found if (item.time, item.reference_time) not in kept]:
                events.record_retracted(product, {}, item)
                Item.objects.filter(pk=item.pk).delete_locked()


def _forget_units_gone(product, read) -> None:
    """Forget the units ``product`` no longer makes, whatever became of them, so no sweep or arrival makes them
    again, and withdraw the output of each that has one."""
    from georiva.core.models import Item
    from georiva.events.context import ensure_context

    from ..models import DerivationRun

    # Read before the units are: one begun meanwhile, for a period that arrived, is not taken for one gone.
    known = dict(DerivationRun.objects.filter(engine_type=product.engine_type).values_list("unit_hash", "pk"))
    for unit in unit_list.kept_units(product, read=read):
        known.pop(unit_hash(unit), None)
    if not known:
        return
    runs = DerivationRun.objects.filter(pk__in=list(known.values()))
    with ensure_context(actor="system:products", organisation_id=product.organisation_id):
        for found in runs.select_related("produced_item__collection__catalog"):
            item = found.produced_item
            if item is not None:
                events.record_retracted(product, found.unit_key, item)
                Item.objects.filter(pk=item.pk).delete_locked()
        runs.delete()


def adopt_process_versions(product) -> bool:
    """Bring a live ``product`` whose only change is a later version of a process it calls to that
    version: published at its new digest, every output stale, so its next run makes each again
    (ADR 0066 §11). Whether it did."""
    from ..models import DerivedProduct

    if product.state != DerivedProduct.State.LIVE or not drafts._only_versions_changed(product):
        return False
    with transaction.atomic():
        drafts.lock(product)
        # Published or paused since it was read: what is stored now decides.
        if product.state != DerivedProduct.State.LIVE or not drafts._only_versions_changed(product):
            return False
        product.published_digest = product.digest()
        product.published_versions = workflow.process_versions(product.graph)
        product.save(update_fields=["published_digest", "published_versions", "modified"])
        mark_outputs_stale(product)
    logger.info("%s calls a later version of a process: every output is made again", product)
    return True


def follow_process_versions(product, *, dispatch=True) -> bool:
    """Rebuild ``product`` if a process it calls changed and nothing else did: every unit with an output
    run again, whatever its run mode — but those of a forecast run that is open again, made anew as it
    closes. Whether it did."""
    from ..models import DerivationRun

    if not adopt_process_versions(product):
        return False
    made = _made_units(product)
    among = {load._instant(unit[RUN]) for unit in made if RUN in unit}
    still_open = forecast_runs.open_runs(product, among=among)
    made = [unit for unit in made if not forecast_runs.is_of_run(unit, still_open)]
    if made:
        with signals.ensure_product_context(product):
            unit_list.run_units(product, only=made, dispatch=dispatch, reason=DerivationRun.RetryReason.INPUT_STALE)
    return True


def follow_every_process_version(*, dispatch=True) -> int:
    """:func:`follow_process_versions` for every live product: the number rebuilt."""
    from ..models import DerivedProduct

    rebuilt = 0
    for product in DerivedProduct.objects.filter(state=DerivedProduct.State.LIVE).select_related("organisation"):
        try:
            rebuilt += follow_process_versions(product, dispatch=dispatch)
        except Exception:  # one product that cannot run costs only itself
            logger.exception("Product %s could not follow its processes' versions", product.pk)
    return rebuilt


def delete(product, *, keep_outputs: bool) -> None:
    """Remove ``product`` (ADR 0066 §14).

    ``keep_outputs`` keeps its output collection and Items as plain data, written by
    no product; otherwise each output is retracted, recorded as such, and the
    collection goes with them. Its runs go either way.

    Refused (``ValueError``) while another product reads what it makes: that one would
    lose its input, kept or not. Those are deleted, or changed to read something
    else, first (``lineage.downstream``).
    """
    from .. import lineage

    readers = lineage.downstream(product)
    if readers:
        names = ", ".join(reader.name for reader in readers)
        raise ValueError(f"{product.name} is read by {names}: delete those or change what they read first")
    from georiva.core.models import Item
    from georiva.events.context import ensure_context

    from ..models import DerivationRun

    with transaction.atomic(), ensure_context(actor="system:products", organisation_id=product.organisation_id):
        for collection in reading.output_collections(product):
            if keep_outputs:
                type(collection).objects.filter(pk=collection.pk).update(derived_by="")
                continue
            for item in Item.objects.filter(collection=collection).select_related("collection__catalog"):
                events.record_retracted(product, {}, item)
                Item.objects.filter(pk=item.pk).delete_locked()
            collection.delete()
        DerivationRun.objects.filter(engine_type=product.engine_type).delete()
        product.delete()


def start(product, *, reason="manual_rerun"):
    """Publish ``product`` and run its units, one task each on ``georiva-processing``.

    A fixed product runs when it is published (ADR 0066 §9); a republished one runs
    what its plan says. Raises ``ValidationError`` when it cannot be published.
    """
    planned = publish(product)
    if not planned.run:
        return []
    return unit_list.run_units(product, only=planned.run, reason=reason)


def pause(product) -> None:
    """Stop ``product`` running, its outputs kept (ADR 0066 §12). Only a live product pauses."""
    from ..models import DerivedProduct

    if product.state != DerivedProduct.State.LIVE:
        raise ValueError(f"{product.name} is not live")
    product.state = DerivedProduct.State.PAUSED
    product.save(update_fields=["state", "modified"])


def resume(product) -> None:
    """Make a paused ``product`` live again, at the digest it was published at. What it missed is found and
    queued by a task of its own (``arrivals.catch_up``): there may be thousands of units."""
    from ..models import DerivedProduct

    if product.state != DerivedProduct.State.PAUSED:
        raise ValueError(f"{product.name} is not paused")
    product.state = DerivedProduct.State.LIVE
    product.save(update_fields=["state", "modified"])
    _queue_catch_up(product)


def _queue_catch_up(product) -> None:
    """Once this commits, have a task queue what ``product`` missed while it did not run."""

    def queue():
        from ..tasks import catch_up_product

        with signals.ensure_product_context(product):
            catch_up_product.delay(product.pk)

    # Robust: with the broker down the product is live all the same, and the sweep finds what it missed.
    transaction.on_commit(queue, robust=True)
