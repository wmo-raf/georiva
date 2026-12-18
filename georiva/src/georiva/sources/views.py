import json

from django.contrib import messages
from django.core.exceptions import PermissionDenied
from django.db.models import Count
from django.http import Http404
from django.shortcuts import redirect, render
from django.urls import reverse, reverse_lazy
from django.utils.translation import gettext as _
from django.utils.translation import ngettext
from wagtail.admin.forms import WagtailAdminModelForm

from georiva.organisations.access import get_org_object_or_404, get_via_scoped_parent_or_404
from georiva.sources.models import DataFeed
from georiva.sources.registry import data_feed_viewset_registry
from georiva.sources.utils import get_all_child_models, get_child_model_by_name


def _to_json_safe(value):
    """Coerce a form cleaned_data value to a JSON-serializable type for session storage."""
    if hasattr(value, "isoformat"):
        return value.isoformat()
    try:
        json.dumps(value)
        return value
    except (TypeError, ValueError):
        return str(value)


def _humanize_minutes(minutes):
    """Render an interval the way an operator says it: 6h, not 360 min."""
    if minutes and minutes % 1440 == 0:
        return ngettext("%(n)d day", "%(n)d days", minutes // 1440) % {"n": minutes // 1440}
    if minutes and minutes % 60 == 0:
        return ngettext("%(n)d hour", "%(n)d hours", minutes // 60) % {"n": minutes // 60}
    # Not ngettext: English has no distinct plural for the "min" abbreviation,
    # and passing identical forms just adds a duplicate catalogue entry.
    return _("%(n)d min") % {"n": minutes}


def _run_words(real_feed):
    """What a feed's runs are called on its pages. A harvest is a phase of its
    own, not a fetch (ADR 0042), so its pages do not call it one."""
    if real_feed.fetches_files:
        return {
            "activity": _("Acquisition Activity"),
            "explainer": _("Fetch runs pulling files from the source into storage."),
            "run": _("Fetch run"),
            "run_now": _("Fetch now"),
            "started": _("Fetch started for '%s'."),
            "already_running": _("A fetch of '%s' is already running, so another was not started."),
            "no_runs": _("No fetch runs yet for this feed."),
            "recover": _("Recover fetch run"),
        }
    return {
        "activity": _("Harvest Activity"),
        "explainer": _("Harvest runs indexing the upstream catalog as items whose assets point upstream."),
        "run": _("Harvest run"),
        "run_now": _("Harvest now"),
        "started": _("Harvest started for '%s'."),
        "already_running": _("A harvest of '%s' is already running, so another was not started."),
        "no_runs": _("No harvest runs yet for this feed."),
        "recover": _("Recover harvest run"),
    }


def _took(seconds):
    """How long a run took, the way the Activity list says it: 4m 12s."""
    if seconds is None:
        return ""
    seconds = int(round(seconds))
    minutes, seconds = divmod(seconds, 60)
    hours, minutes = divmod(minutes, 60)
    if hours:
        return f"{hours}h {minutes:02d}m"
    if minutes:
        return f"{minutes}m {seconds:02d}s"
    return f"{seconds}s"


def _run_row(feed, real_feed):
    """Turns one of ``feed``'s FetchRuns into a row of its Runs tab (ADR 0060 §3)."""
    from georiva.core.views.feed_history import _RUN_COLOURS, GREY, WARNING
    from georiva.core.views.object_page import ActivityRow
    from georiva.sources.acquisition_tracking import retry_display, run_duration_seconds, with_live_counters
    from georiva.sources.models import FetchRun

    def row(run):
        run = with_live_counters(run)
        status = FetchRun.Status(run.status)
        colour, label = _RUN_COLOURS.get(status, GREY), status.label
        if status == FetchRun.Status.COMPLETED and run.files_failed:
            colour, label = WARNING, _("Partial")
        if status == FetchRun.Status.RUNNING:
            summary = _("Under way")
        elif real_feed.fetches_files:
            summary = _("%(requested)d requested · %(fetched)d fetched · %(skipped)d skipped · %(failed)d failed") % {
                "requested": run.files_requested,
                "fetched": run.files_fetched,
                "skipped": run.files_skipped,
                "failed": run.files_failed,
            }
        else:
            summary = _("%(indexed)d indexed · %(updated)d updated · %(removed)d removed · %(rejected)d rejected") % {
                "indexed": run.harvest_indexed,
                "updated": run.harvest_updated,
                "removed": run.harvest_removed,
                "rejected": run.harvest_rejected,
            }
        details = []
        if run.stopped_early:
            details.append(_("Stopped early: %s") % run.stopped_early)
        elif run.error_message:
            details.append(run.error_message[:200])
        # Where a failed run's own retry stands: due, done, or given up.
        if status == FetchRun.Status.FAILED and (retry := retry_display(run)) and retry["own"]:
            details.append(retry["own"]["text"])
        return ActivityRow(
            when=run.started_at,
            url=reverse("data_feed_fetch_run_detail", kwargs={"feed_pk": feed.pk, "run_pk": run.pk}),
            outcome=run.status,
            outcome_label=label,
            colour=colour,
            summary=summary,
            details=details,
            number=_took(run_duration_seconds(run)),
        )

    return row


def data_feed_detail(request, pk):
    """A pull or Harvest feed's page: its Runs tab (ADR 0060). It is where "Run now"
    and "Check for new files" post to."""
    from georiva.core.views.feed_calendar import pull_month
    from georiva.core.views.feed_page import RUNS, shell_context
    from georiva.core.views.object_page import activity, activity_views
    from georiva.sources.acquisition_tracking import feed_fetch_runs
    from georiva.sources.models import FetchRun

    feed = get_org_object_or_404(request, DataFeed, pk=pk)
    real_feed = feed.get_real_instance()
    run_words = _run_words(real_feed)

    if request.method == "POST" and request.POST.get("action") == "fetch_now":
        running = FetchRun.objects.filter(data_feed=feed, status=FetchRun.Status.RUNNING)
        if real_feed.runs_one_at_a_time and running.exists():
            # Its task would not start another either (#683): say so rather than claim one started.
            messages.warning(request, run_words["already_running"] % feed.name)
        else:
            real_feed.run_now(user=request.user)
            messages.success(request, run_words["started"] % feed.name)
        return redirect("data_feed_detail", pk=feed.pk)

    # Synchronous, ephemeral dry run (PRD #217): results render on this POST
    # response and are never persisted. Re-POSTing on refresh is harmless —
    # the check is read-only. A feed that fetches no files has none to check for.
    check_results = None
    if request.method == "POST" and request.POST.get("action") == "check_new_files" and real_feed.fetches_files:
        check_results = [
            {
                **entry,
                "new_count": sum(1 for c in entry["candidates"] if not c.exists),
                "existing_count": sum(1 for c in entry["candidates"] if c.exists),
            }
            for entry in real_feed.check_new_files()
        ]

    views = activity_views(request, reverse("data_feed_detail", kwargs={"pk": feed.pk}))
    context = {
        **shell_context(request, feed, RUNS),
        "feed": feed,
        "real_feed": real_feed,
        "run_words": run_words,
        "check_results": check_results,
        "views": views,
    }
    if views.calendar:
        context["month"] = pull_month(request, feed, real_feed, views.list_url)
    else:
        context["activity"] = activity(
            request,
            feed_fetch_runs(feed),
            outcome_field="status",
            outcomes=FetchRun.Status.choices,
            row=_run_row(feed, real_feed),
            number_heading=_("Took"),
            date_field="started_at",
        )
    return render(request, "georivasources/feed_runs.html", context)


def data_feed_collections(request, pk):
    """A pull feed's Collections step (ADR 0061 §2): the same card for every collection,
    whatever fills it, each opening its own settings under the feed."""
    from georiva.core.views.feed_settings import COLLECTIONS, settings_context, settings_url
    from georiva.harvest.models import HarvestFeed

    feed = get_org_object_or_404(request, DataFeed, pk=pk)
    real_feed = feed.get_real_instance()
    if isinstance(real_feed, HarvestFeed):
        # A Harvest feed has one collection, which is a step of its own.
        return redirect(settings_url(feed))
    context = {
        **settings_context(request, feed, COLLECTIONS),
        "real_feed": real_feed,
        "collection_cards": _collection_cards(request, feed, real_feed),
    }
    return render(request, "georivasources/feed_collections.html", context)


def _collection_cards(request, feed, real_feed):
    """Each collection the feed fills, and each one its species offers that it does not yet,
    as the Collections tab's cards."""

    from georiva.core.views.feed_settings import collection_url
    from georiva.ingestion.derived_variables import primary_source_name

    links = [link.get_real_instance() for link in feed.collection_links.select_related("collection").all()]
    link_by_key = {link.definition_key: link for link in links if link.definition_key}
    # What a harvest maps each Variable from: shown under the card's Variables.
    mapped_from = {}
    for mapping in getattr(real_feed, "mapping_rows", None) or []:
        mapped_from.setdefault(mapping.variable_id, []).append(mapping.asset_key)

    def card_for(link, definition=None):
        collection = link.collection
        variables = list(collection.variables.order_by("name"))
        meta = [collection.get_time_resolution_display()] if collection.time_resolution else []
        if definition is not None and len(definition.variables) > 1:
            meta.append(_("%(n)d of %(total)d variables") % {"n": len(variables), "total": len(definition.variables)})
        elif not variables:
            # Otherwise the Variables list's own summary says how many.
            meta.append(_("No variables"))
        # Its own cadence only where it differs from the feed's, which the header says.
        if getattr(link, "interval_minutes", None):
            meta.append(_("every %s") % _humanize_minutes(link.interval_minutes))
        actions = [
            {"label": _("Items"), "url": reverse("collection_items_list", args=[collection.pk]), "go": True},
            # Everything about it, the link's source settings first (ADR 0061 §2).
            {"label": _("Settings"), "url": collection_url(feed, collection)},
        ]
        if definition is not None and len(definition.variables) > 1:
            actions.append(
                {
                    "label": _("Choose variables"),
                    "url": reverse("definition_collection_vars_edit", kwargs={"feed_pk": feed.pk, "link_pk": link.pk}),
                }
            )
        if definition is not None:
            actions.append(
                {
                    "label": _("Remove"),
                    "url": reverse("definition_collection_remove", kwargs={"feed_pk": feed.pk, "link_pk": link.pk}),
                    "danger": True,
                }
            )
        return {
            "name": collection.name,
            "meta": meta,
            "tags": [f"{key}: {value}" for key, value in (link.config or {}).items() if value],
            "actions": actions,
            "variables": [
                {
                    "name": v.name,
                    "sources": mapped_from.get(v.pk) or [name for name in [primary_source_name(v)] if name],
                }
                for v in variables
            ],
        }

    cards = []
    definitions = type(real_feed).get_collection_definitions()
    for definition in definitions:
        link = link_by_key.get(definition.key)
        if link is not None:
            cards.append(card_for(link, definition))
            continue
        cards.append(
            {
                "name": definition.name,
                "available": True,
                "meta": [
                    definition.time_resolution,
                    ngettext("%(n)d variable", "%(n)d variables", len(definition.variables))
                    % {"n": len(definition.variables)},
                ],
                "actions": [
                    {
                        "label": _("Add"),
                        "url": reverse(
                            "definition_collection_add", kwargs={"feed_pk": feed.pk, "definition_key": definition.key}
                        ),
                        "primary": True,
                    }
                ],
            }
        )
    # A collection no definition declares: a harvest's, or one whose plugin dropped its definition.
    declared = {definition.key for definition in definitions}
    cards += [card_for(link) for link in links if link.definition_key not in declared]
    return cards


def _apply_product_toggle(request, product, *, confirm_ctx, redirect_url):
    """Enable/disable handling for the feed panel: enable through the
    structural gate, disable with the cascade confirmation. ``confirm_ctx``
    carries the confirm form context (breadcrumbs, form_action, cancel_url,
    hidden_fields). Returns the confirm render or a redirect to
    ``redirect_url``."""
    from georiva.sources.product_service import (
        ProductActionError,
        disable_product,
        enable_product,
        enabled_dependents,
        product_label,
    )

    if product.is_enabled:
        dependents = enabled_dependents(product)
        if dependents and request.POST.get("confirmed") != "1":
            return render(
                request,
                "georivasources/product_disable_confirm.html",
                {
                    "product": product,
                    "product_label": product_label(product),
                    "dependent_labels": [product_label(d) for d in dependents],
                    **confirm_ctx,
                    "header_title": _("Disable %s") % product_label(product),
                },
            )
        disabled = disable_product(product)
        messages.success(request, _("Disabled: %s.") % ", ".join(product_label(d) for d in disabled))
    else:
        try:
            enable_product(product)
            messages.success(request, _("'%s' enabled.") % product_label(product))
        except ProductActionError as exc:
            messages.error(request, str(exc))
    return redirect(redirect_url)


def feed_product_toggle(request, feed_pk, product_pk):
    """Enable/disable one derived product from the feed-detail panel, through
    the shared gate/cascade service."""
    from georiva.sources.models import DerivedProduct

    product = get_org_object_or_404(request, DerivedProduct, pk=product_pk, data_feed_id=feed_pk)
    from georiva.core.views.feed_page import PRODUCTS, shell_context

    detail_url = reverse("derived_product_chain", kwargs={"feed_pk": feed_pk})
    return _apply_product_toggle(
        request,
        product,
        confirm_ctx={
            **shell_context(request, product.data_feed, PRODUCTS, trail=[{"url": None, "label": _("Disable")}]),
            "form_action": reverse(
                "feed_product_toggle",
                kwargs={"feed_pk": feed_pk, "product_pk": product_pk},
            ),
            "cancel_url": detail_url,
            "hidden_fields": {},
        },
        redirect_url=detail_url,
    )


def feed_product_run(request, feed_pk, product_pk):
    """Manually dispatch one derived product from the feed panel, gated on data
    readiness (mirrors the tracking dashboard's Run now)."""
    from georiva.sources.derivation_invocation import run_product_now
    from georiva.sources.derivation_tracking import product_readiness
    from georiva.sources.models import DerivedProduct
    from georiva.sources.product_service import product_label

    product = get_org_object_or_404(request, DerivedProduct, pk=product_pk, data_feed_id=feed_pk)
    readiness = product_readiness(product)
    if readiness.ready:
        run_product_now(product)
        messages.success(request, _("Run started for '%s'.") % product_label(product))
    else:
        messages.error(
            request,
            _("'%(product)s' blocked: %(reason)s.")
            % {
                "product": product_label(product),
                "reason": readiness.reason,
            },
        )
    return redirect("derived_product_chain", feed_pk=feed_pk)


def feed_product_edit(request, feed_pk, product_pk):
    """Edit a derived product's *semantic* properties (ADR-0008) without touching
    its structural identity. Three sections:

      1. Display — the title/description overrides (blank falls back to the
         declared label/description).
      2. Output collections — the catalog-facing name/description of each
         materialised output Collection.
      3. Options — the operator config (validated against the definition schema)
         plus the schedule interval, flagged as affecting future runs only.

    Structural fields (key, recipe, slugs, inputs/outputs, trigger mode) are
    read-only.
    """
    from django.forms import modelform_factory

    from georiva.core.models import Collection
    from georiva.core.views.feed_page import PRODUCTS, shell_context
    from georiva.sources.derivation_invocation import definition_for
    from georiva.sources.models import DerivedProduct

    product = get_org_object_or_404(request, DerivedProduct, pk=product_pk, data_feed_id=feed_pk)
    definition = definition_for(product)

    display_form_cls = modelform_factory(DerivedProduct, fields=["title", "description"])
    collection_form_cls = modelform_factory(Collection, fields=["name", "description"])
    config_form_cls = build_product_config_form(definition) if definition else None
    is_scheduled = definition is not None and definition.trigger_mode == "scheduled"

    output_slugs = [ref.collection for ref in definition.outputs] if definition else []
    collections = list(Collection.objects.filter(catalog=product.data_feed.catalog, slug__in=output_slugs))

    def _collection_form(collection, data=None):
        return collection_form_cls(data, instance=collection, prefix=f"col-{collection.pk}")

    if request.method == "POST":
        display_form = display_form_cls(request.POST, instance=product)
        collection_forms = [_collection_form(c, request.POST) for c in collections]
        config_form = config_form_cls(request.POST, prefix="config") if config_form_cls else None

        valid = display_form.is_valid() and all(f.is_valid() for f in collection_forms)
        if config_form is not None:
            valid = config_form.is_valid() and valid

        interval_value = None
        interval_error = None
        if is_scheduled:
            raw = request.POST.get("interval_minutes", "").strip()
            if raw:
                try:
                    interval_value = int(raw)
                except ValueError:
                    interval_error = _("Enter a whole number of minutes.")
                    valid = False

        if valid:
            product = display_form.save(commit=False)
            for form in collection_forms:
                form.save()
            if config_form is not None:
                product.config = {k: _to_json_safe(v) for k, v in config_form.cleaned_config.items()}
            if is_scheduled:
                product.interval_minutes = interval_value
            product.save()
            messages.success(request, _("'%s' updated.") % product.display_label)
            return redirect("derived_product_chain", feed_pk=feed_pk)
    else:
        display_form = display_form_cls(instance=product)
        collection_forms = [_collection_form(c) for c in collections]
        config_form = config_form_cls(initial=product.config, prefix="config") if config_form_cls else None
        interval_error = None

    return render(
        request,
        "georivasources/product_edit.html",
        {
            **shell_context(
                request,
                product.data_feed,
                PRODUCTS,
                trail=[{"url": None, "label": product.display_label}],
                title=_("Edit %s") % product.display_label,
            ),
            "feed": product.data_feed,
            "product": product,
            "definition": definition,
            "display_form": display_form,
            "collection_pairs": list(zip(collections, collection_forms, strict=True)),
            "config_form": config_form,
            "is_scheduled": is_scheduled,
            "interval_value": (
                request.POST.get("interval_minutes") if request.method == "POST" else product.interval_minutes
            ),
            "interval_error": interval_error,
        },
    )


def feed_product_enable_new(request, feed_pk, definition_key):
    """Inline-enable a declared-but-unprovisioned product (added by a plugin
    upgrade) from the chain panel's "New — not enabled" card. Shows its config
    form, then provisions + enables through the structural gate (materialising
    outputs) — no wizard re-run."""
    from georiva.core.views.feed_page import PRODUCTS, shell_context
    from georiva.sources.product_service import ProductActionError, enable_new_definition

    feed = get_org_object_or_404(request, DataFeed, pk=feed_pk)
    real_feed = feed.get_real_instance()
    definition = next((d for d in real_feed.get_derived_products() if d.key == definition_key), None)
    if definition is None:
        messages.error(request, _("Unknown derived product: %s") % definition_key)
        return redirect("derived_product_chain", feed_pk=feed_pk)

    form_cls = build_product_config_form(definition)

    if request.method == "POST":
        form = form_cls(request.POST, prefix="config") if form_cls else None
        if form is None or form.is_valid():
            config = form.cleaned_config if form is not None else {}
            try:
                enable_new_definition(real_feed, definition, config)
                messages.success(request, _("'%s' enabled.") % definition.label)
            except ProductActionError as exc:
                messages.error(request, str(exc))
            return redirect("derived_product_chain", feed_pk=feed_pk)
    else:
        form = form_cls(prefix="config") if form_cls else None

    return render(
        request,
        "georivasources/product_enable_new.html",
        {
            **shell_context(
                request,
                feed,
                PRODUCTS,
                trail=[{"url": None, "label": _("Enable %s") % definition.label}],
                title=_("Enable %s") % definition.label,
            ),
            "feed": feed,
            "definition": definition,
            "config_form": form,
        },
    )


def feed_product_delete_orphan(request, feed_pk, product_pk):
    """Delete an orphaned product's configuration row from the chain panel. The
    confirmation states that its already-published collections and data are kept
    — only the row is removed."""
    from georiva.core.views.feed_page import PRODUCTS, shell_context
    from georiva.sources.models import DerivedProduct
    from georiva.sources.product_service import ProductActionError, delete_orphan

    product = get_org_object_or_404(request, DerivedProduct, pk=product_pk, data_feed_id=feed_pk)

    if request.method == "POST":
        label = product.display_label
        try:
            delete_orphan(product)
            messages.success(
                request,
                _("Deleted '%s'. Its collections and data were kept.") % label,
            )
        except ProductActionError as exc:
            messages.error(request, str(exc))
        return redirect("derived_product_chain", feed_pk=feed_pk)

    return render(
        request,
        "georivasources/product_delete_orphan_confirm.html",
        {
            **shell_context(
                request,
                product.data_feed,
                PRODUCTS,
                trail=[{"url": None, "label": _("Delete")}],
                title=_("Delete %s") % product.display_label,
            ),
            "feed": product.data_feed,
            "product": product,
            "product_label": product.display_label,
        },
    )


def feed_product_rebind(request, feed_pk, product_pk):
    """Re-bind an unbound product from the chain panel (ADR-0010 §6): re-run
    enable-time resolution to restore its binding rows (and re-materialise a
    deleted output collection). Reports success, or the ProductActionError when a
    required input still can't be resolved."""
    from georiva.sources.models import DerivedProduct
    from georiva.sources.product_service import ProductActionError, rebind_product

    product = get_org_object_or_404(request, DerivedProduct, pk=product_pk, data_feed_id=feed_pk)

    if request.method == "POST":
        try:
            rebind_product(product)
            messages.success(request, _("Re-bound '%s'.") % product.display_label)
        except ProductActionError as exc:
            messages.error(request, str(exc))
    return redirect("derived_product_chain", feed_pk=feed_pk)


def data_feed_edit(request, pk):
    """A pull feed's Feed step, or a Harvest feed's Schedule step (ADR 0061 §2): what the
    wizard asked of the feed itself. Its catalog was chosen once, and is shown, not offered."""
    from georiva.core.views.feed_settings import FEED, SCHEDULE, settings_context
    from georiva.harvest.models import HarvestFeed

    feed = get_org_object_or_404(request, DataFeed, pk=pk)
    real_feed = feed.get_real_instance()
    real_cls = type(real_feed)

    if isinstance(real_feed, HarvestFeed):
        from georiva.harvest.settings_forms import HarvestScheduleForm

        form_cls, step = HarvestScheduleForm, SCHEDULE
    else:
        # A species whose form holds rows of a related model is edited on its viewset's form.
        if _has_inline_panels(real_cls) and real_feed.edit_url:
            return redirect(real_feed.edit_url)
        form_cls, step = _global_config_form_class(real_cls, include_base=True, exclude=("catalog",)), FEED

    form = form_cls(request.POST or None, instance=real_feed)
    if request.method == "POST" and form.is_valid():
        form.save()
        messages.success(request, _("Feed details updated."))
        return redirect(request.path)

    fixed = []
    if feed.catalog_id is not None:
        fixed.append(
            {
                "label": _("Catalog"),
                "value": feed.catalog.name,
                "why": _(
                    "Chosen when the feed was created: everything it has fetched is in it. Its name and "
                    "description are on the Catalog step."
                ),
            }
        )
    return render(
        request,
        "georivasources/data_feed_edit.html",
        {**settings_context(request, feed, step), "form": form, "fixed": fixed},
    )


def data_feed_delete(request, pk):
    """Confirmation page enumerating the cascade before deleting a DataFeed.

    Deleting a feed also deletes its claimed Catalog and, through it, every
    Collection, Item and Asset inside (issue #243) — so the page lists those
    victims plus any other feeds' derived products bound to the doomed
    collections, and only deletes on an explicit POST.
    """
    from django.db.models import Q
    from wagtail.admin.auth import permission_denied
    from wagtail.permissions import ModelPermissionPolicy

    from georiva.core.views.feed_page import shell_context
    from georiva.sources.models import DerivedProduct

    feed = get_org_object_or_404(request, DataFeed, pk=pk)

    # Same gate the per-subclass viewset DeleteView enforced: delete permission
    # on the concrete feed model (base DataFeed for rows whose plugin is gone).
    real_cls = feed.get_real_instance_class() or DataFeed
    if not ModelPermissionPolicy(real_cls).user_has_permission(request.user, "delete"):
        return permission_denied(request)

    catalog = feed.catalog

    if request.method == "POST":
        feed_name = feed.name
        feed.delete()  # cascades: Catalog → Collections → Variables → Items → Assets
        messages.success(request, _("Pull feed '%s' and all its data have been deleted.") % feed_name)
        return redirect("feed_list")

    collections = []
    external_products = []
    if catalog:
        collections = list(catalog.collections.annotate(live_item_count=Count("items")).order_by("name"))
        external_products = list(
            DerivedProduct.objects.filter(
                Q(input_bindings__collection__catalog=catalog) | Q(output_bindings__collection__catalog=catalog)
            )
            .exclude(data_feed=feed)
            .select_related("data_feed")
            .distinct()
        )

    return render(
        request,
        "georivasources/data_feed_confirm_delete.html",
        {
            **shell_context(
                request, feed, None, trail=[{"url": None, "label": _("Delete")}], title=_("Delete %s") % feed.name
            ),
            "feed": feed,
            "catalog": catalog,
            "collections": collections,
            "own_products": list(feed.derived_products.all()),
            "external_products": external_products,
        },
    )


def definition_collection_add(request, feed_pk, definition_key):
    """
    Enable a CollectionDefinition for an existing DataFeed.
    Creates the Collection, Variables, and DataFeedCollectionLink.
    """
    from georiva.core.views.feed_settings import COLLECTIONS, settings_context
    from georiva.sources.setup_service import SourceSetupService

    feed = get_org_object_or_404(request, DataFeed, pk=feed_pk)

    real_feed = feed.get_real_instance()
    real_cls = type(real_feed)

    definitions = {d.key: d for d in real_cls.get_collection_definitions()}
    definition = definitions.get(definition_key)
    if not definition:
        messages.error(request, _("Unknown collection definition: %s") % definition_key)
        return redirect("data_feed_collections", pk=feed_pk)

    if not feed.catalog:
        messages.error(request, _("This DataFeed has no linked Catalog. Cannot add collections."))
        return redirect("data_feed_collections", pk=feed_pk)

    config_form_cls = real_cls.get_collection_link_model().get_form_class()

    if request.method == "POST":
        config_form = config_form_cls(request.POST) if config_form_cls else None
        config_values = {}
        errors = []

        if config_form is not None:
            if config_form.is_valid():
                config_values.update(config_form.cleaned_data)
            else:
                errors.extend(
                    f"{config_form.fields[f].label}: {', '.join(errs)}" for f, errs in config_form.errors.items()
                )

        if len(definition.variables) > 1:
            sel_vars = request.POST.getlist("variables")
            if not sel_vars:
                errors.append(_("Select at least one variable."))
            else:
                config_values["selected_variable_keys"] = sel_vars

        if not errors:
            service = SourceSetupService()
            service.provision_collection(
                catalog=feed.catalog,
                definition=definition,
                data_feed=real_feed,
                config_values=config_values,
            )
            messages.success(request, _("Collection '%s' added.") % definition.name)
            return redirect("data_feed_collections", pk=feed_pk)

        for e in errors:
            messages.error(request, e)
    else:
        config_form = config_form_cls() if config_form_cls else None

    return render(
        request,
        "georivasources/definition_collection_form.html",
        {
            **settings_context(
                request,
                feed,
                COLLECTIONS,
                trail=[{"url": None, "label": _("Add Collection")}],
                title=_("Add Collection — %s") % definition.name,
            ),
            "definition": definition,
            "config_form": config_form,
            "multi_variable": len(definition.variables) > 1,
            "variable_groups": _build_variable_groups(definition),
        },
    )


def definition_collection_edit(request, feed_pk, link_pk):
    """Where a link's config was edited: now its Collection's Source tab, under the feed (ADR 0061 §2)."""
    from georiva.core.views.feed_settings import collection_url
    from georiva.sources.models import DataFeedCollectionLink

    feed = get_org_object_or_404(request, DataFeed, pk=feed_pk)
    link = get_org_object_or_404(request, DataFeedCollectionLink, pk=link_pk, data_feed=feed)
    return redirect(collection_url(feed, link.collection, "source"))


def collection_source_tab(request, feed, collection, frame):
    """A pull feed's Collection's Source tab (ADR 0061 §2): what the wizard's Collections step
    asked of the link — its plugin's own fields, and how often it is fetched. The cadence is
    here even for a link whose plugin declares no field of its own."""
    from django import forms

    from georiva.sources.models import DataFeedCollectionLink

    link = DataFeedCollectionLink.objects.filter(data_feed=feed, collection=collection).first()
    if link is None:
        raise Http404
    link = link.get_real_instance()
    form_cls = type(link).get_form_class() or forms.modelform_factory(
        DataFeedCollectionLink, form=WagtailAdminModelForm, fields=["interval_minutes"]
    )
    editable = frame.may_change(request.user)
    if request.method == "POST" and not editable:
        raise PermissionDenied
    form = form_cls(request.POST if request.method == "POST" else None, instance=link)
    if not editable:
        for field in form.fields.values():
            field.disabled = True
    if request.method == "POST" and form.is_valid():
        form.save()
        messages.success(request, _("Source settings of %s saved.") % collection.name)
        return redirect(frame.return_url("source"))
    real_cls = type(feed.get_real_instance())
    definition = next((d for d in real_cls.get_collection_definitions() if d.key == link.definition_key), None)
    return frame.render(
        request,
        "georivasources/collection_source_tab.html",
        "source",
        {
            "form": form,
            "definition": definition,
            "feed_interval": feed.interval_minutes,
            "cancel_url": frame.cancel_url(),
        },
    )


def definition_collection_remove_confirm(request, feed_pk, link_pk):
    """Confirmation page before removing a collection link and deleting the collection."""
    from georiva.core.views.feed_settings import COLLECTIONS, settings_context
    from georiva.sources.models import DataFeedCollectionLink

    feed = get_org_object_or_404(request, DataFeed, pk=feed_pk)
    base_link = get_org_object_or_404(request, DataFeedCollectionLink, pk=link_pk, data_feed=feed)
    link = base_link.get_real_instance()
    collection = link.collection

    if request.method == "POST":
        collection_name = collection.name
        collection.delete()  # cascades: link → Variables → Items → Assets
        messages.success(request, _("'%s' and all its data have been deleted.") % collection_name)
        return redirect("data_feed_collections", pk=feed_pk)

    return render(
        request,
        "georivasources/definition_collection_remove_confirm.html",
        {
            **settings_context(
                request,
                feed,
                COLLECTIONS,
                trail=[{"url": None, "label": _("Remove Collection")}],
                title=_("Remove Collection — %s") % collection.name,
            ),
            "link": link,
            "collection": collection,
        },
    )


def definition_collection_vars_edit(request, feed_pk, link_pk):
    """Manage which variables from the definition are in the collection.

    Unticking a variable deletes it and its data, so a save that would is asked
    about first, naming each and how many items hold it (ADR 0061 §6)."""
    from django.utils.text import slugify

    from georiva.core.views.feed_settings import COLLECTIONS, collection_url, settings_context
    from georiva.sources.models import DataFeedCollectionLink
    from georiva.sources.setup_service import SourceSetupService

    feed = get_org_object_or_404(request, DataFeed, pk=feed_pk)
    base_link = get_org_object_or_404(request, DataFeedCollectionLink, pk=link_pk, data_feed=feed)
    link = base_link.get_real_instance()
    collection = link.collection
    back = collection_url(feed, collection, "variables")

    real_cls = type(feed.get_real_instance())
    definitions = {d.key: d for d in real_cls.get_collection_definitions()}
    definition = definitions.get(link.definition_key)

    if not definition or len(definition.variables) <= 1:
        return redirect(back)

    existing_slugs = set(collection.variables.values_list("slug", flat=True))
    trail = [
        {"url": collection_url(feed, collection), "label": collection.name},
        {"url": None, "label": _("Choose variables")},
    ]

    if request.method == "POST":
        selected_keys = set(request.POST.getlist("variables"))
        adding = [v for v in definition.variables if v.key in selected_keys and slugify(v.key) not in existing_slugs]
        removing = [v for v in definition.variables if v.key not in selected_keys and slugify(v.key) in existing_slugs]

        if removing and request.POST.get("confirmed") != "1":
            doomed = collection.variables.filter(slug__in=[slugify(v.key) for v in removing]).annotate(
                asset_count=Count("assets")
            )
            return render(
                request,
                "georivasources/definition_collection_vars_confirm.html",
                {
                    **settings_context(
                        request, feed, COLLECTIONS, trail=trail, title=_("Remove variables — %s") % collection.name
                    ),
                    "collection": collection,
                    "doomed": doomed,
                    "adding": adding,
                    "selected_keys": sorted(selected_keys),
                    "cancel_url": request.path,
                },
            )

        service = SourceSetupService()
        for var_def in adding:
            service._upsert_variable(collection, var_def)
        if removing:
            collection.variables.filter(slug__in=[slugify(v.key) for v in removing]).delete()

        messages.success(request, _("Variables updated for '%s'.") % collection.name)
        return redirect(back)

    # Pre-annotate each group's variables with active state so the template
    # doesn't need nested lookups.
    raw_groups = _build_variable_groups(definition)
    variable_groups = [
        {
            **grp,
            "variables": [{"var_def": v, "active": slugify(v.key) in existing_slugs} for v in grp["variables"]],
        }
        for grp in raw_groups
    ]

    return render(
        request,
        "georivasources/definition_collection_vars.html",
        {
            **settings_context(
                request, feed, COLLECTIONS, trail=trail, title=_("Choose variables — %s") % collection.name
            ),
            "link": link,
            "definition": definition,
            "collection": collection,
            "variable_groups": variable_groups,
            "var_total": len(definition.variables),
            "cancel_url": back,
        },
    )


def data_feed_add_select(request):
    items = []
    for cls in get_all_child_models(DataFeed):
        model_name = cls._meta.model_name
        has_wizard = bool(cls.get_collection_definitions())

        if cls.setup_url_name:
            has_wizard = True
            url = reverse(cls.setup_url_name)
        elif has_wizard:
            url = reverse("wizard_step1_catalog", kwargs={"model_name": model_name})
        else:
            viewset = data_feed_viewset_registry.get(model_name)
            url = reverse(viewset.get_url_name("add")) if viewset else "#"

        items.append(
            {
                "verbose_name": cls._meta.verbose_name,
                "has_wizard": has_wizard,
                "url": url,
            }
        )

    context = {
        "breadcrumbs_items": [
            {"url": reverse_lazy("wagtailadmin_home"), "label": _("Home")},
            {"url": reverse_lazy("feed_list"), "label": _("Feeds")},
            {"url": None, "label": _("Add pull feed")},
        ],
        "header_title": _("Add pull feed"),
        "header_icon": "file-import",
        "items": items,
    }

    return render(request, "georivasources/data_feed_add_select.html", context)


# =============================================================================
# Setup Wizard (3 steps)
# =============================================================================

_WIZARD_SESSION_KEY = "georiva_setup_wizard_{model_name}"


def _wizard_session_key(model_name):
    return _WIZARD_SESSION_KEY.format(model_name=model_name)


def _get_model_or_redirect(request, model_name):
    model_cls = get_child_model_by_name(DataFeed, model_name)
    if not model_cls:
        messages.error(request, _("Unknown source type: %s") % model_name)
        return None, redirect("setup_wizard_select")
    return model_cls, None


def _wizard_breadcrumbs(model_name, verbose_name, current_label):
    return [
        {"url": reverse_lazy("wagtailadmin_home"), "label": _("Home")},
        {"url": reverse_lazy("feed_list"), "label": _("Feeds")},
        {"url": reverse("setup_wizard_select"), "label": _("Setup Wizard")},
        {"url": reverse("wizard_step1_catalog", kwargs={"model_name": model_name}), "label": verbose_name},
        {"url": None, "label": current_label},
    ]


def _has_inline_panels(model_cls):
    """Whether the feed's form holds rows of a related model, not only its own fields."""
    from wagtail.admin.panels import InlinePanel, PanelGroup

    def holds_inline(panels):
        return any(
            isinstance(panel, InlinePanel) or (isinstance(panel, PanelGroup) and holds_inline(panel.children))
            for panel in panels
        )

    return holds_inline(model_cls.panels)


def _global_config_form_class(model_cls, include_base=False, exclude=()):
    """
    Build a ModelForm for the DataFeed subclass covering:
      - base fields (name, is_active, interval_minutes) if include_base=True
      - any extra fields declared in model_cls.panels beyond base_panels
    """
    from django.forms import modelform_factory
    from wagtail.admin.panels import FieldPanel, MultiFieldPanel

    base_field_names = {p.field_name for p in DataFeed.base_panels if isinstance(p, FieldPanel)}

    def _extract_fields(panels):
        names = []
        for panel in panels:
            if isinstance(panel, FieldPanel):
                names.append(panel.field_name)
            elif isinstance(panel, MultiFieldPanel):
                names.extend(_extract_fields(panel.children))
        return names

    all_fields = _extract_fields(model_cls.panels)

    if include_base:
        fields = all_fields
    else:
        fields = [f for f in all_fields if f not in base_field_names]
    fields = [f for f in fields if f not in exclude]

    if not fields:
        return None

    base_form_class = getattr(model_cls, "base_form_class", WagtailAdminModelForm)

    return modelform_factory(model_cls, form=base_form_class, fields=fields)


def build_product_config_form(definition):
    """
    Build a Django Form class for one DerivedProductDefinition's options, driven
    by its config_schema (ADR-0008). One field per ConfigField (a ChoiceField
    for ``choice``, typed fields otherwise), pre-filled from each field's
    default. The form's ``clean`` runs the values back through
    ``definition.validate_config`` — the single source of truth — and exposes
    the validated dict as ``form.cleaned_config``. Returns None when the product
    has no options (the wizard still shows its label/description, just no form).
    """
    from django import forms

    schema = definition.config_schema
    if not schema:
        return None

    field_makers = {
        "int": forms.IntegerField,
        "float": forms.FloatField,
        "bool": forms.BooleanField,
        "str": forms.CharField,
    }

    attrs = {}
    for field in schema:
        label = field.key.replace("_", " ").title()
        if field.type == "choice":
            attrs[field.key] = forms.ChoiceField(
                label=label,
                required=False,
                initial=field.default,
                choices=[(c, c) for c in field.choices],
            )
        else:
            attrs[field.key] = field_makers[field.type](
                label=label,
                required=False,
                initial=field.default,
            )

    keys = [f.key for f in schema]

    def clean(self):
        cleaned = forms.Form.clean(self)
        raw = {k: cleaned[k] for k in keys if cleaned.get(k) not in (None, "")}
        try:
            self.cleaned_config = definition.validate_config(raw)
        except ValueError as exc:
            raise forms.ValidationError(str(exc)) from exc
        return cleaned

    attrs["clean"] = clean
    return type("ProductConfigForm", (forms.Form,), attrs)


def selected_products_from_session(data_feed, session_data) -> list:
    """
    Map the wizard session onto the feed's declared DerivedProductDefinitions as
    ``(definition, config, enabled)`` triples ready for
    SourceSetupService.provision_derived_products.

    A triple is produced for *every* declared definition — provisioning always
    writes a full row set, with an operator's opt-out carried as ``enabled``
    rather than a missing row. ``enabled`` comes from the step-4 tick selection
    (``selected_product_keys``); if no selection was stored (a short-circuit or
    stale path) each product falls back to its declared ``default_enabled``. An
    empty selection list is honoured as "all unticked", not "no selection".
    Config stored for a product the feed no longer declares is ignored.
    """
    products_config = session_data.get("derived_products_config", {})
    selected_keys = session_data.get("selected_product_keys")
    triples = []
    for defn in data_feed.get_derived_products():
        if selected_keys is None:
            enabled = defn.default_enabled
        else:
            enabled = defn.key in selected_keys
        triples.append((defn, products_config.get(defn.key, {}), enabled))
    return triples


def _transient_feed_for_products(model_cls, session_data):
    """An unsaved feed instance (carrying the wizard's chosen catalog) used only
    to ask the plugin which derived products it declares, before the feed is
    provisioned.

    The feed has no collection_links yet, so the resolutions chosen in step 3 are
    stashed on the instance as ``_wizard_selected_keys``. An instance
    get_derived_products() reads links when the feed is saved, else this stash —
    so the declared product set is identical at step 4 and at provisioning."""
    from georiva.core.models import Catalog

    catalog = None
    if session_data.get("catalog_mode") == "create":
        catalog = Catalog(
            slug=session_data.get("new_catalog_slug", ""),
            name=session_data.get("new_catalog_name", ""),
        )
    elif session_data.get("catalog_id"):
        catalog = Catalog.objects.filter(pk=session_data["catalog_id"]).first()
    feed = model_cls(catalog=catalog) if catalog else model_cls()
    feed._wizard_selected_keys = session_data.get("selected_collection_keys", [])
    return feed


def setup_wizard_select(request):
    """Step 0: pick source type."""
    capable = [cls for cls in get_all_child_models(DataFeed) if cls.get_collection_definitions()]
    source_types = [{"model_name": cls.__name__, "verbose_name": cls._meta.verbose_name} for cls in capable]
    breadcrumbs = [
        {"url": reverse_lazy("wagtailadmin_home"), "label": _("Home")},
        {"url": reverse_lazy("feed_list"), "label": _("Feeds")},
        {"url": None, "label": _("Setup Wizard")},
    ]
    return render(
        request,
        "georivasources/wizard_select.html",
        {
            "breadcrumbs_items": breadcrumbs,
            "header_title": _("Source Setup Wizard"),
            "header_icon": "magic",
            "source_types": source_types,
        },
    )


def wizard_step1_catalog(request, model_name):
    """Step 1: create a new Catalog or select an existing unclaimed one."""
    from django.utils.text import slugify

    from georiva.core.models import Catalog
    from georiva.core.provisioning import catalog_slug_taken
    from georiva.organisations.access import require_active_org

    model_cls, err = _get_model_or_redirect(request, model_name)
    if err:
        return err

    verbose_name = model_cls._meta.verbose_name
    org = require_active_org(request)
    # Only show catalogs that don't already have a feed, pull or push (ADR 0034), and only this
    # organisation's: the feed derives its storage prefix from the catalog's org,
    # so offering another tenant's catalog would send every fetched file into
    # *their* `{org}/` prefix.
    unclaimed_catalogs = Catalog.objects.filter(
        organisation=org, data_feed__isnull=True, push_feed__isnull=True
    ).order_by("name")
    catalog_defaults = model_cls.get_catalog_defaults()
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
        # A forged id must not reach step 2: everything downstream trusts this
        # catalog to name the organisation the feed writes under. Same message
        # for another org's catalog as for a claimed one — the operator has no
        # business learning which other institutions exist.
        if catalog_mode == "select" and catalog_id and not unclaimed_catalogs.filter(pk=catalog_id).exists():
            push_feed = getattr(Catalog.objects.filter(pk=catalog_id, organisation=org).first(), "push_feed", None)
            if push_feed:
                errors.append(
                    _("This catalog already has a push feed, \u201c%(name)s\u201d. A catalog has at most one feed.")
                    % {"name": push_feed.name}
                )
            else:
                errors.append(_("Please choose a catalog."))
        if catalog_mode == "create":
            if not new_catalog_name:
                errors.append(_("Please enter a name for the new Catalog."))
            if not new_catalog_format:
                errors.append(_("Please choose a file format."))
            if new_catalog_slug and catalog_slug_taken(org, new_catalog_slug):
                errors.append(_("A Catalog with slug '%s' already exists.") % new_catalog_slug)

        if errors:
            for e in errors:
                messages.error(request, e)
        else:
            session = request.session.get(_wizard_session_key(model_name), {})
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
            request.session[_wizard_session_key(model_name)] = session
            return redirect("wizard_step2_feed", model_name=model_name)

    session_data = request.session.get(_wizard_session_key(model_name), {})

    breadcrumbs = [
        {"url": reverse_lazy("wagtailadmin_home"), "label": _("Home")},
        {"url": reverse_lazy("feed_list"), "label": _("Feeds")},
        {"url": reverse("setup_wizard_select"), "label": _("Setup Wizard")},
        {"url": None, "label": verbose_name},
        {"url": None, "label": _("Step 1 — Catalog")},
    ]
    return render(
        request,
        "georivasources/wizard_step1_catalog.html",
        {
            "breadcrumbs_items": breadcrumbs,
            "header_title": f"{verbose_name} — {_('Step 1 — Catalog')}",
            "header_icon": "folder-open-inverse",
            "model_name": model_name,
            "source_verbose_name": verbose_name,
            "unclaimed_catalogs": unclaimed_catalogs,
            "catalog_defaults": catalog_defaults,
            "file_format_choices": file_format_choices,
            "session": session_data,
            "step": 1,
        },
    )


def wizard_step2_feed(request, model_name):
    """Step 2: feed name, run interval, and plugin-specific global config fields."""
    model_cls, err = _get_model_or_redirect(request, model_name)
    if err:
        return err

    session_data = request.session.get(_wizard_session_key(model_name), {})
    if not session_data.get("catalog_mode"):
        return redirect("wizard_step1_catalog", model_name=model_name)

    verbose_name = model_cls._meta.verbose_name
    extra_form_cls = _global_config_form_class(model_cls, include_base=False)

    if request.method == "POST":
        new_feed_name = request.POST.get("new_feed_name", "").strip()
        new_feed_interval = int(request.POST.get("new_feed_interval") or 360)
        extra_form = extra_form_cls(request.POST) if extra_form_cls else None

        errors = []
        if not new_feed_name:
            errors.append(_("Please enter a name for the pull feed."))

        global_config = {}
        if extra_form is not None:
            if not extra_form.is_valid():
                errors.extend(
                    f"{extra_form.fields[f].label}: {', '.join(errs)}" for f, errs in extra_form.errors.items()
                )
            else:
                global_config = {k: _to_json_safe(v) for k, v in extra_form.cleaned_data.items()}

        if not errors:
            session_data.update(
                {
                    "new_feed_name": new_feed_name,
                    "new_feed_interval": new_feed_interval,
                    "global_config": global_config,
                }
            )
            request.session[_wizard_session_key(model_name)] = session_data
            return redirect("wizard_step3_collections", model_name=model_name)

        for e in errors:
            messages.error(request, e)
    else:
        extra_form = extra_form_cls(initial=session_data.get("global_config", {})) if extra_form_cls else None

    return render(
        request,
        "georivasources/wizard_step2_feed.html",
        {
            "breadcrumbs_items": _wizard_breadcrumbs(model_name, verbose_name, _("Step 2 — Feed Details")),
            "header_title": f"{verbose_name} — {_('Step 2 — Feed Details')}",
            "header_icon": "file-import",
            "model_name": model_name,
            "source_verbose_name": verbose_name,
            "default_feed_name": verbose_name,
            "prefill_feed_name": session_data.get("new_feed_name", ""),
            "prefill_interval": session_data.get("new_feed_interval", 360),
            "extra_form": extra_form,
            "step": 2,
        },
    )


def _build_variable_groups(definition):
    """
    Return a list of group dicts for template rendering.

    Each dict has: type ('group' | 'ungrouped'), name, key, variables.
    Variables not covered by any group are collected into an 'Other' section.
    When there are no declared groups the single 'ungrouped' entry covers all variables.
    """
    if not definition.groups:
        return [{"type": "ungrouped", "key": "all", "name": "", "variables": list(definition.variables)}]

    var_by_key = {v.key: v for v in definition.variables}
    covered = set()
    entries = []
    for grp in definition.groups:
        grp_vars = [var_by_key[k] for k in grp.variable_keys if k in var_by_key]
        if grp_vars:
            entries.append({"type": "group", "key": grp.key, "name": grp.name, "variables": grp_vars})
            covered.update(grp.variable_keys)

    remaining = [v for v in definition.variables if v.key not in covered]
    if remaining:
        entries.append({"type": "ungrouped", "key": "other", "name": "Other", "variables": remaining})
    return entries


def wizard_step3_collections(request, model_name):
    """Step 3: choose which CollectionDefinitions to enable and fill per-collection config."""
    model_cls, err = _get_model_or_redirect(request, model_name)
    if err:
        return err

    session_data = request.session.get(_wizard_session_key(model_name), {})
    if not session_data.get("new_feed_name") and not session_data.get("new_feed_interval"):
        return redirect("wizard_step2_feed", model_name=model_name)

    verbose_name = model_cls._meta.verbose_name
    definitions = model_cls.get_collection_definitions()

    # All definitions share the same link model — build the form class once.
    link_form_cls = model_cls.get_collection_link_model().get_form_class()

    def_entries = []
    for defn in definitions:
        saved_config = (session_data.get("collections_config") or {}).get(defn.key, {})
        if request.method == "POST":
            form = link_form_cls(request.POST, prefix=defn.key) if link_form_cls else None
        else:
            form = link_form_cls(initial=saved_config, prefix=defn.key) if link_form_cls else None
        def_entries.append(
            {
                "definition": defn,
                "config_form": form,
                "variable_groups": _build_variable_groups(defn),
                "multi_variable": len(defn.variables) > 1,
            }
        )

    if request.method == "POST":
        selected_keys = request.POST.getlist("collections")

        errors = []
        if not selected_keys:
            errors.append(_("Please select at least one collection."))

        # Validate config forms and collect variable selections
        collections_config = {}
        for entry in def_entries:
            defn = entry["definition"]
            if defn.key not in selected_keys:
                continue
            cfg = {}

            form = entry["config_form"]
            if form is not None:
                if form.is_valid():
                    cfg.update(form.cleaned_data)
                else:
                    errors.extend(
                        f"{defn.name} — {form.fields[f].label}: {', '.join(errs)}" for f, errs in form.errors.items()
                    )

            # Collect variable selection (only when multiple variables)
            if len(defn.variables) > 1:
                sel_vars = request.POST.getlist(f"vars_{defn.key}")
                if not sel_vars:
                    errors.append(_("%(name)s: select at least one variable.") % {"name": defn.name})
                else:
                    cfg["selected_variable_keys"] = sel_vars

            collections_config[defn.key] = cfg

        if not errors:
            session_data.update(
                {
                    "selected_collection_keys": selected_keys,
                    "collections_config": {
                        k: {field: _to_json_safe(v) for field, v in cfg.items() if field != "selected_variable_keys"}
                        | (
                            {"selected_variable_keys": cfg["selected_variable_keys"]}
                            if "selected_variable_keys" in cfg
                            else {}
                        )
                        for k, cfg in collections_config.items()
                    },
                }
            )
            request.session[_wizard_session_key(model_name)] = session_data
            return redirect("wizard_step4_products", model_name=model_name)

        for e in errors:
            messages.error(request, e)

    prefill_keys = set(session_data.get("selected_collection_keys", [k["definition"].key for k in def_entries]))

    return render(
        request,
        "georivasources/wizard_step3_collections.html",
        {
            "breadcrumbs_items": _wizard_breadcrumbs(model_name, verbose_name, _("Step 3 — Collections")),
            "header_title": f"{verbose_name} — {_('Step 3 — Collections')}",
            "header_icon": "file-import",
            "model_name": model_name,
            "source_verbose_name": verbose_name,
            "def_entries": def_entries,
            "prefill_keys": prefill_keys,
            "step": 3,
            "link_form_cls": link_form_cls,
        },
    )


def _product_chain_context(definitions, label_by_key):
    """The product-chain read-model the wizard step renders from: topological
    stage lanes, each product's direct dependencies (for "needs" chips), and the
    transitive closures both directions (the server-side gate and the client-side
    cascade adjacency).

    A malformed declaration (duplicate keys, unknown ``depends_on``, a cycle)
    can't be laid out into stages; rather than 500, fall back to a single lane
    and return the error string so the step still renders and names the problem.
    """
    from georiva.core.derived_products.chain import (
        ChainError,
        dependencies_closure,
        dependents_closure,
        product_dependencies,
        topological_stages,
    )

    keys = list(label_by_key)
    try:
        stages = topological_stages(definitions)
        direct = {k: sorted(v) for k, v in product_dependencies(definitions).items()}
        dep_closures = {k: dependencies_closure(definitions, k) for k in keys}
        dependent_closures = {k: dependents_closure(definitions, k) for k in keys}
        error = None
    except ChainError as exc:
        stages = [list(definitions)]
        direct = {k: [] for k in keys}
        dep_closures = {k: set() for k in keys}
        dependent_closures = {k: set() for k in keys}
        error = str(exc)

    return {
        "stages": stages,
        "direct_deps": direct,
        "dep_closures": dep_closures,
        "dep_closures_json": {k: sorted(v) for k, v in dep_closures.items()},
        "dependent_closures_json": {k: sorted(v) for k, v in dependent_closures.items()},
        "error": error,
    }


def wizard_step4_products(request, model_name):
    """Step 4: configure the derived products the feed declares (ADR-0008).

    A feed that declares no products skips this step straight to provisioning.
    """
    model_cls, err = _get_model_or_redirect(request, model_name)
    if err:
        return err

    session_data = request.session.get(_wizard_session_key(model_name), {})
    if not session_data.get("selected_collection_keys"):
        return redirect("wizard_step3_collections", model_name=model_name)

    feed = _transient_feed_for_products(model_cls, session_data)
    definitions = feed.get_derived_products()
    if not definitions:
        # Nothing to configure — don't show an empty step.
        return redirect("wizard_provision", model_name=model_name)

    verbose_name = model_cls._meta.verbose_name
    saved = session_data.get("derived_products_config", {})
    # Prior tick selection, if the operator has visited this step before (a
    # back-navigation); None means "not chosen yet" -> fall back to default_enabled.
    session_selected = session_data.get("selected_product_keys")
    posted_selected = set(request.POST.getlist("products")) if request.method == "POST" else None

    label_by_key = {d.key: d.label for d in definitions}
    chain = _product_chain_context(definitions, label_by_key)
    if chain["error"]:
        messages.error(request, chain["error"])

    entries = {}
    for defn in definitions:
        form_cls = build_product_config_form(defn)
        if form_cls is None:
            form = None
        elif request.method == "POST":
            form = form_cls(request.POST, prefix=defn.key)
        else:
            form = form_cls(initial=saved.get(defn.key, {}), prefix=defn.key)

        if posted_selected is not None:
            checked = defn.key in posted_selected
        elif session_selected is not None:
            checked = defn.key in session_selected
        else:
            checked = defn.default_enabled

        entries[defn.key] = {
            "definition": defn,
            "config_form": form,
            "checked": checked,
            # Direct-dependency labels, for the card's "needs: X" chips.
            "needs": [label_by_key[dep] for dep in chain["direct_deps"].get(defn.key, [])],
        }

    # Entries grouped into topological stage lanes (single lane on a broken chain).
    stage_lanes = [[entries[d.key] for d in stage] for stage in chain["stages"]]

    if request.method == "POST":
        errors = []
        products_config = {}
        for defn in definitions:
            entry = entries[defn.key]
            form = entry["config_form"]
            # Config is validated only for ticked products; an unticked product
            # (or a ticked one with no options) provisions with schema defaults
            # (empty config), so a bad value on a product the operator opted out
            # of never blocks the wizard.
            if not entry["checked"] or form is None:
                products_config[defn.key] = {}
            elif form.is_valid():
                products_config[defn.key] = {k: _to_json_safe(v) for k, v in form.cleaned_config.items()}
            else:
                errors.append(f"{defn.label}: {'; '.join(form.errors.get('__all__', []))}".strip(": "))

        # Enforce the chain server-side: every ticked product must have its whole
        # dependency closure ticked too. JS cascade is advisory — this is the
        # authoritative gate, so a hand-crafted POST can't smuggle in an orphan.
        selected_keys = {k for k, e in entries.items() if e["checked"]}
        for key in selected_keys:
            missing = chain["dep_closures"].get(key, set()) - selected_keys
            if missing:
                errors.append(
                    _("%(product)s needs %(deps)s to be enabled too.")
                    % {
                        "product": label_by_key[key],
                        "deps": ", ".join(sorted(label_by_key.get(m, m) for m in missing)),
                    }
                )

        if not errors:
            session_data["derived_products_config"] = products_config
            session_data["selected_product_keys"] = [k for k in label_by_key if entries[k]["checked"]]
            request.session[_wizard_session_key(model_name)] = session_data
            return redirect("wizard_provision", model_name=model_name)

        for e in errors:
            messages.error(request, e)

    return render(
        request,
        "georivasources/wizard_step4_products.html",
        {
            "breadcrumbs_items": _wizard_breadcrumbs(model_name, verbose_name, _("Step 4 — Derived Products")),
            "header_title": f"{verbose_name} — {_('Step 4 — Derived Products')}",
            "header_icon": "cogs",
            "model_name": model_name,
            "source_verbose_name": verbose_name,
            "stage_lanes": stage_lanes,
            "dependencies_closure_json": chain["dep_closures_json"],
            "dependents_closure_json": chain["dependent_closures_json"],
            "step": 4,
        },
    )


def wizard_provision(request, model_name):
    """Execute provisioning and redirect to the new DataFeed detail page."""
    from georiva.core.models import Catalog
    from georiva.organisations.access import require_active_org
    from georiva.sources.setup_service import SourceSetupService

    model_cls, err = _get_model_or_redirect(request, model_name)
    if err:
        return err

    session_data = request.session.get(_wizard_session_key(model_name))
    if not session_data or not session_data.get("selected_collection_keys"):
        messages.warning(request, _("Please complete all steps first."))
        return redirect("setup_wizard_select")

    # Resolve or create Catalog
    catalog_mode = session_data.get("catalog_mode", "select")
    if catalog_mode == "create":
        catalog, _created = Catalog.objects.get_or_create(
            organisation=require_active_org(request),
            slug=session_data["new_catalog_slug"],
            defaults={
                "name": session_data["new_catalog_name"],
                "file_format": session_data["new_catalog_format"],
                "description": session_data.get("new_catalog_description", ""),
            },
        )
    else:
        # Scoped again at the point of use, not just in step 1: a wizard session
        # outlives a switch to another organisation's host, so the stored id may
        # no longer belong to the org this request is served for.
        catalog = get_org_object_or_404(request, Catalog, pk=session_data["catalog_id"])

    definitions_map = {d.key: d for d in model_cls.get_collection_definitions()}
    selected_keys = session_data["selected_collection_keys"]
    raw_configs = session_data.get("collections_config", {})

    # Deserialise session config through the link model's form (handles type coercion).
    link_form_cls = model_cls.get_collection_link_model().get_form_class()
    selected_definitions = []
    for key in selected_keys:
        defn = definitions_map.get(key)
        if not defn:
            continue
        raw_cfg = raw_configs.get(key, {})
        cfg = {}
        if link_form_cls:
            form_data = {k: v for k, v in raw_cfg.items() if k != "selected_variable_keys"}
            form = link_form_cls(form_data)
            if form.is_valid():
                # interval_minutes=None means "use definition/feed default" — exclude it
                cfg.update({k: v for k, v in form.cleaned_data.items() if not (k == "interval_minutes" and v is None)})
        if "selected_variable_keys" in raw_cfg:
            cfg["selected_variable_keys"] = raw_cfg["selected_variable_keys"]
        selected_definitions.append((defn, cfg))

    global_config = session_data.get("global_config", {})

    service = SourceSetupService()
    try:
        data_feed, collections = service.provision(
            model_cls,
            catalog=catalog,
            feed_name=session_data["new_feed_name"],
            feed_interval=session_data.get("new_feed_interval", 360),
            global_config=global_config,
            selected_definitions=selected_definitions,
        )
        # Derived products are configured against the now-saved feed's declared
        # definitions (ADR-0008); a feed declaring none provisions nothing here.
        service.provision_derived_products(data_feed, selected_products_from_session(data_feed, session_data))
        request.session.pop(_wizard_session_key(model_name), None)
        messages.success(
            request,
            _("%(name)s set up with %(n)d collection(s).")
            % {
                "name": data_feed.name,
                "n": len(collections),
            },
        )
        return redirect("data_feed_detail", pk=data_feed.pk)

    except Exception as exc:
        messages.error(request, _("Provisioning failed: %s") % exc)
        return redirect("wizard_step3_collections", model_name=model_name)


def derived_product_runs(request, product_pk):
    """
    Run-list drill-down (ADR-0008, issue #211): one DerivedProduct's individual
    DerivationRuns, joined by origin, most-recent first, with a status filter and
    pagination. The read-side query lives in product_runs(); this view only
    paginates and shapes rows (unit label, duration, error snippet) for display —
    the engine is not involved.
    """
    from django.core.paginator import Paginator

    from georiva.events.history import build_history
    from georiva.processing.models import DerivationRun
    from georiva.sources.derivation_tracking import product_runs, run_duration_seconds
    from georiva.sources.models import DerivedProduct

    product = get_org_object_or_404(request, DerivedProduct, pk=product_pk)
    status = request.GET.get("status") or None

    paginator = Paginator(product_runs(product, status=status), 25)
    page = paginator.get_page(request.GET.get("page"))

    rows = [{"run": run, "duration": run_duration_seconds(run)} for run in page]

    from georiva.core.views.feed_page import PRODUCTS, shell_context

    context = {
        **shell_context(
            request,
            product.data_feed,
            PRODUCTS,
            trail=[{"url": None, "label": product.display_label}],
            title=_("Runs — %s") % product.display_label,
        ),
        "product": product,
        "rows": rows,
        "page": page,
        "statuses": DerivationRun.Status.choices,
        "current_status": status or "",
        "history": build_history(
            request,
            _product_history_sources(product),
            all_url=reverse("derived_product_history", kwargs={"product_pk": product.pk}),
        ),
    }
    return render(request, "georivasources/derived_product_runs.html", context)


def _product_breadcrumbs(product, *, leaf_url=None):
    return [
        {"url": reverse_lazy("wagtailadmin_home"), "label": _("Home")},
        {"url": reverse_lazy("feed_list"), "label": _("Feeds")},
        {
            "url": reverse("derived_product_chain", kwargs={"feed_pk": product.data_feed_id}),
            "label": product.data_feed.name,
        },
        {"url": leaf_url, "label": product.display_label},
    ]


def _product_history_sources(product):
    from georiva.processing.models import DerivationAttemptFinished
    from georiva.sources.derivation_invocation import product_origin

    return [(DerivationAttemptFinished, {"origin": product_origin(product)})]


def derived_product_history(request, product_pk):
    """A derived product's full history, paged (ADR 0030)."""
    from georiva.events.history import history_page
    from georiva.sources.models import DerivedProduct

    product = get_org_object_or_404(request, DerivedProduct, pk=product_pk)
    return history_page(
        request,
        _product_history_sources(product),
        breadcrumbs=_product_breadcrumbs(
            product, leaf_url=reverse("derived_product_runs", kwargs={"product_pk": product.pk})
        ),
        title=product.display_label,
        icon="cogs",
    )


def data_feed_fetch_runs(request, feed_pk):
    """``fetch-runs/``, once its own page: the feed's Runs tab is its page's address now
    (ADR 0060 §4). A filter in the address is carried over; a form posting here is answered
    there."""
    if request.method == "POST":
        return data_feed_detail(request, feed_pk)
    get_org_object_or_404(request, DataFeed, pk=feed_pk)
    params = request.GET.copy()
    if "status" in params:
        params["outcome"] = params.pop("status")[-1]
    if "page" in params:
        params["p"] = params.pop("page")[-1]
    target = reverse("data_feed_detail", kwargs={"pk": feed_pk})
    return redirect(f"{target}?{params.urlencode()}" if params else target)


def data_feed_ingestions(request, feed_pk):
    """
    Ingestion Activity list (PRD #217, issue #219): one DataFeed's
    FileIngestions, scoped by the catalog path prefix (ADR-0003) so failed
    Ingestions never linked to any Collection still appear. Status and
    collection filters (incl. the "none" orphan view), paginated. The
    read-side query lives in ingestion_tracking; this view shapes display.
    """
    from django.core.paginator import Paginator

    from georiva.core.models import Collection
    from georiva.core.views.feed_page import INGESTIONS, shell_context
    from georiva.ingestion.ingestion_tracking import NO_COLLECTION, feed_file_ingestions
    from georiva.ingestion.models import FileIngestion

    feed = get_org_object_or_404(request, DataFeed, pk=feed_pk)

    # Synchronous, ephemeral dry run (PRD #217): scan MinIO under the feed's
    # catalog prefix; results render on this POST response, nothing persists.
    check_results = None
    if request.method == "POST" and request.POST.get("action") == "check_unprocessed":
        from georiva.ingestion import unprocessed

        check_results = unprocessed.find_unprocessed(prefix=f"{feed.catalog.storage_prefix}/")

    if request.method == "POST" and request.POST.get("action") == "ingest_now":
        from georiva.ingestion import unprocessed

        found = unprocessed.find_unprocessed(prefix=f"{feed.catalog.storage_prefix}/")
        if found:
            queued = unprocessed.ingest_unprocessed(found)
            messages.success(request, _("%d file(s) queued for ingestion.") % queued)
        else:
            messages.info(request, _("No unprocessed files under this feed's catalog."))
        return redirect("data_feed_ingestions", feed_pk=feed.pk)

    is_bulk_reingest = request.POST.get("action") == "reingest_selected"
    if request.method == "POST" and (request.POST.get("reingest_id") or is_bulk_reingest):
        from georiva.ingestion import unprocessed
        from georiva.ingestion.models import FileIngestion as FI

        if is_bulk_reingest:
            raw_pks = request.POST.getlist("record_ids")
        else:
            raw_pks = [request.POST["reingest_id"]]
        pks = [pk for pk in raw_pks if str(pk).isdigit()]

        if not pks:
            messages.info(request, _("No files selected."))
        else:
            # Only failed records of THIS feed's catalog may be reingested —
            # crafted POSTs for anything else select nothing.
            targets = FI.objects.filter(
                pk__in=pks,
                status=FI.Status.FAILED,
                file_path__startswith=f"{feed.catalog.storage_prefix}/",
            )
            queued = unprocessed.reingest_records(targets)
            if queued:
                messages.success(request, _("Reingestion queued for %d file(s).") % queued)
            else:
                messages.warning(request, _("Selected record(s) cannot be reingested."))
        return redirect("data_feed_ingestions", feed_pk=feed.pk)

    status = request.GET.get("status") or None

    collections = Collection.objects.filter(catalog=feed.catalog).order_by("name")
    raw_collection = request.GET.get("collection") or None
    collection = None
    if raw_collection == NO_COLLECTION:
        collection = NO_COLLECTION
    elif raw_collection and raw_collection.isdigit():
        collection = collections.filter(pk=raw_collection).first()

    records = feed_file_ingestions(feed, status=status, collection=collection)
    paginator = Paginator(records.prefetch_related("collections"), 25)
    page = paginator.get_page(request.GET.get("page"))

    context = {
        **shell_context(request, feed, INGESTIONS),
        "feed": feed,
        "page": page,
        "records": list(page),
        "statuses": FileIngestion.Status.choices,
        "current_status": status or "",
        "collections": collections,
        "current_collection": raw_collection or "",
        "no_collection_value": NO_COLLECTION,
        "check_results": check_results,
    }
    return render(request, "georivasources/data_feed_ingestions.html", context)


def data_feed_fetch_run_detail(request, feed_pk, run_pk):
    """
    FetchRun detail leaf (PRD #217, issues #221/#225): one run's summary and
    its FetchedFile drill-down — per file: status, path, skip reason, error,
    bytes, timing — with per-file and bulk retry for failed files that carry
    a stored request. The run is scoped to the feed in the URL.
    """
    from georiva.events.history import build_history
    from georiva.sources.acquisition_tracking import (
        retry_display,
        run_duration_seconds,
        run_liveness_display,
        run_progress_display,
        with_live_counters,
    )
    from georiva.sources.models import FetchedFile, FetchRun

    feed = get_org_object_or_404(request, DataFeed, pk=feed_pk)
    real_feed = feed.get_real_instance()
    run_words = _run_words(real_feed)
    run = with_live_counters(get_org_object_or_404(request, FetchRun, pk=run_pk, data_feed=feed))
    liveness = run_liveness_display(run)

    def retryable_files(pks):
        """Only failed files of THIS run that carry a stored request may be
        retried — crafted POSTs for anything else select nothing."""
        return run.fetched_files.filter(
            pk__in=pks,
            status=FetchedFile.Status.FAILED,
            request_payload__isnull=False,
        )

    is_bulk = request.POST.get("action") == "retry_selected"
    if request.method == "POST" and (request.POST.get("retry_file_id") or is_bulk):
        from georiva.sources.tasks import retry_fetched_file

        if is_bulk:
            raw_pks = request.POST.getlist("file_ids")
        else:
            raw_pks = [request.POST["retry_file_id"]]
        pks = [pk for pk in raw_pks if str(pk).isdigit()]

        if not pks:
            messages.info(request, _("No files selected."))
        else:
            targets = retryable_files(pks)
            for f in targets:
                retry_fetched_file.delay(f.pk)
            if targets:
                messages.success(request, _("Retry queued for %d file(s).") % len(targets))
            else:
                messages.warning(request, _("Selected file(s) cannot be retried."))
        return redirect("data_feed_fetch_run_detail", feed_pk=feed.pk, run_pk=run.pk)

    files = [
        {
            "file": f,
            "retryable": (f.status == FetchedFile.Status.FAILED and bool(f.request_payload)),
        }
        for f in run.fetched_files.all()
    ]

    from georiva.core.views.feed_page import RUNS, shell_context

    runs_url = reverse("data_feed_detail", kwargs={"pk": feed.pk})
    context = {
        **shell_context(request, feed, RUNS, trail=[{"url": None, "label": _("Run")}], title=run_words["run"]),
        "feed": feed,
        "real_feed": real_feed,
        "run_words": run_words,
        "run": run,
        "duration": run_duration_seconds(run),
        "files": files,
        "runs_url": runs_url,
        "liveness": liveness,
        "progress": run_progress_display(run),
        "progress_url": reverse("data_feed_fetch_run_progress", kwargs={"feed_pk": feed.pk, "run_pk": run.pk}),
        "retry": retry_display(run),
        "history": build_history(
            request,
            _fetch_run_history_sources(run),
            all_url=reverse("data_feed_fetch_run_history", kwargs={"feed_pk": feed.pk, "run_pk": run.pk}),
        ),
    }
    return render(request, "georivasources/data_feed_fetch_run_detail.html", context)


def data_feed_fetch_run_progress(request, feed_pk, run_pk):
    """A run's progress panel alone: what its page fetches every few seconds
    while the run runs (ADR 0031 §10)."""
    from georiva.sources.acquisition_tracking import run_progress_display
    from georiva.sources.models import FetchRun

    feed = get_org_object_or_404(request, DataFeed, pk=feed_pk)
    run = get_org_object_or_404(request, FetchRun, pk=run_pk, data_feed=feed)
    return render(
        request,
        "georivasources/includes/run_progress.html",
        {
            "progress": run_progress_display(run),
            "progress_url": reverse("data_feed_fetch_run_progress", kwargs={"feed_pk": feed.pk, "run_pk": run.pk}),
        },
    )


def _fetch_run_breadcrumbs(feed, run_words, *, leaf_url=None):
    return [
        {"url": reverse_lazy("wagtailadmin_home"), "label": _("Home")},
        {"url": reverse_lazy("feed_list"), "label": _("Feeds")},
        {"url": reverse("data_feed_detail", kwargs={"pk": feed.pk}), "label": feed.name},
        {"url": reverse("data_feed_detail", kwargs={"pk": feed.pk}), "label": _("Runs")},
        {"url": leaf_url, "label": _("Run")},
    ]


def _fetch_run_history_sources(run):
    from georiva.sources.models import FetchRunFinished, FetchRunStarted

    return [(FetchRunStarted, {"fetch_run": run}), (FetchRunFinished, {"fetch_run": run})]


def data_feed_fetch_run_history(request, feed_pk, run_pk):
    """A fetch run's full history, paged (ADR 0030)."""
    from georiva.events.history import history_page
    from georiva.sources.models import FetchRun

    feed = get_org_object_or_404(request, DataFeed, pk=feed_pk)
    run_words = _run_words(feed.get_real_instance())
    run = get_org_object_or_404(request, FetchRun, pk=run_pk, data_feed=feed)
    return history_page(
        request,
        _fetch_run_history_sources(run),
        breadcrumbs=_fetch_run_breadcrumbs(
            feed,
            run_words,
            leaf_url=reverse("data_feed_fetch_run_detail", kwargs={"feed_pk": feed.pk, "run_pk": run.pk}),
        ),
        title=f"{run_words['run']} — {feed.name}",
        icon="download",
    )


def data_feed_fetch_run_recover(request, feed_pk, run_pk):
    """
    Operator recovery confirmation page for a FetchRun stuck in RUNNING.

    GET renders the run's facts plus the duplicate-run warning; POST performs
    the targeted sweep (interrupt + retry) via recover_run() and
    redirects to the run detail with a message saying whether a new fetch
    actually started. Only reachable for runs still in RUNNING — anything
    else is already terminal and redirects straight back.
    """
    from georiva.core.views.feed_page import RUNS, shell_context
    from georiva.sources.acquisition_recovery import (
        RETRY_ALREADY_UNDER_WAY,
        RETRY_CAP_REACHED,
        RETRY_QUEUED,
        recover_run,
    )
    from georiva.sources.acquisition_tracking import (
        run_liveness_display,
        with_live_counters,
    )
    from georiva.sources.models import FetchRun

    feed = get_org_object_or_404(request, DataFeed, pk=feed_pk)
    real_feed = feed.get_real_instance()
    run_words = _run_words(real_feed)
    run = get_org_object_or_404(request, FetchRun, pk=run_pk, data_feed=feed)
    detail_url = reverse(
        "data_feed_fetch_run_detail",
        kwargs={"feed_pk": feed.pk, "run_pk": run.pk},
    )

    if run.status != FetchRun.Status.RUNNING:
        messages.info(
            request,
            _("This run is already %s — nothing to recover.") % run.get_status_display().lower(),
        )
        return redirect(detail_url)

    if request.method == "POST":
        outcome = recover_run(run)
        if outcome == RETRY_QUEUED:
            messages.success(
                request,
                _("Run marked as interrupted — retry queued."),
            )
        elif outcome == RETRY_ALREADY_UNDER_WAY:
            messages.warning(
                request,
                _("Run marked as interrupted — retry not queued: recovery is already under way."),
            )
        elif outcome == RETRY_CAP_REACHED:
            messages.warning(
                request,
                _(
                    "Run marked as interrupted — retry not queued: "
                    "the retry cap was reached. Use “%s” on the "
                    "feed to retry manually."
                )
                % run_words["run_now"],
            )
        else:
            messages.error(
                request,
                _("Run marked as interrupted, but queuing the retry failed — check the logs."),
            )
        return redirect(detail_url)

    run = with_live_counters(run)
    context = {
        **shell_context(
            request,
            feed,
            RUNS,
            trail=[{"url": detail_url, "label": _("Run")}, {"url": None, "label": _("Recover")}],
            title=run_words["recover"],
        ),
        "feed": feed,
        "real_feed": real_feed,
        "run_words": run_words,
        "run": run,
        "cancel_url": detail_url,
        "liveness": run_liveness_display(run),
    }
    return render(
        request,
        "georivasources/data_feed_fetch_run_recover.html",
        context,
    )


def derived_product_run_detail(request, product_pk, run_pk):
    """
    Run-detail leaf (ADR-0008, issue #212): exactly what happened for one
    DerivationRun — full error, status, timings, unit identity, the retry story
    (attempts + last_retry_reason), and links to the produced Item and its
    lineage. Static (reflects current DB state on load); the engine is not
    touched. The run is scoped to the product by its origin key.
    """
    from georiva.events.history import build_history
    from georiva.sources.derivation_tracking import run_duration_seconds

    product, run = _product_and_run(request, product_pk, run_pk)

    duration = run_duration_seconds(run)
    runs_url = reverse("derived_product_runs", kwargs={"product_pk": product.pk})
    from georiva.core.views.feed_page import PRODUCTS, shell_context

    context = {
        **shell_context(
            request,
            product.data_feed,
            PRODUCTS,
            trail=[{"url": runs_url, "label": product.display_label}, {"url": None, "label": _("Run")}],
            title=_("Run — %s") % product.display_label,
        ),
        "product": product,
        "run": run,
        "duration": duration,
        "runs_url": runs_url,
        "history": build_history(
            request,
            _derivation_run_history_sources(run),
            all_url=reverse("derived_product_run_history", kwargs={"product_pk": product.pk, "run_pk": run.pk}),
        ),
    }
    return render(request, "georivasources/derived_product_run_detail.html", context)


def _product_and_run(request, product_pk, run_pk):
    from georiva.processing.models import DerivationRun
    from georiva.sources.derivation_invocation import product_origin
    from georiva.sources.models import DerivedProduct

    product = get_org_object_or_404(request, DerivedProduct, pk=product_pk)
    # The product above is org-scoped and its origin string is derived from it,
    # so this run is confined to the same organisation by that filter.
    run = get_via_scoped_parent_or_404(
        DerivationRun.objects.all(),
        pk=run_pk,
        origin=product_origin(product),
    )
    return product, run


def _derivation_run_breadcrumbs(product, *, leaf_url=None):
    return [
        *_product_breadcrumbs(product, leaf_url=reverse("derived_product_runs", kwargs={"product_pk": product.pk})),
        {"url": leaf_url, "label": _("Run")},
    ]


def _derivation_run_history_sources(run):
    from georiva.events.models import SweepIntervened
    from georiva.processing.models import DerivationAttemptFinished

    return [
        (DerivationAttemptFinished, {"derivation_run": run}),
        (SweepIntervened, {"target_kind": "derivation_run", "target_id": run.pk}),
    ]


def derived_product_run_history(request, product_pk, run_pk):
    """A derivation run's full history, paged (ADR 0030)."""
    from georiva.events.history import history_page

    product, run = _product_and_run(request, product_pk, run_pk)
    return history_page(
        request,
        _derivation_run_history_sources(run),
        breadcrumbs=_derivation_run_breadcrumbs(
            product,
            leaf_url=reverse("derived_product_run_detail", kwargs={"product_pk": product.pk, "run_pk": run.pk}),
        ),
        title=product.display_label,
        icon="cogs",
    )


def derived_product_chain(request, feed_pk):
    """
    A pull or Harvest feed's Products tab (ADR 0060 §3): its derived products in
    stages, where each is managed (ADR-0008), then the chain they make, drawn on
    the server — collections are nodes, products are edges labeled with recipe /
    status / readiness / trigger, including configured-but-unrun (blocked) edges
    with their reason. No interactive graph library.
    """
    from georiva.core.derived_products.chain import ChainError
    from georiva.core.views.feed_page import PRODUCTS, shell_context
    from georiva.sources.derivation_chain import build_chain_graph
    from georiva.sources.product_service import build_chain

    feed = get_org_object_or_404(request, DataFeed, pk=feed_pk)
    graph = build_chain_graph(feed)

    # A malformed plugin declaration can't be laid out into stages; degrade to an
    # empty panel rather than breaking the whole tab.
    try:
        chain = build_chain(feed)
        product_stage_lanes, product_orphans = chain["stages"], chain["orphans"]
    except ChainError as exc:
        product_stage_lanes, product_orphans = [], []
        messages.error(request, _("Derived-product chain is invalid: %s") % exc)

    context = {
        **shell_context(request, feed, PRODUCTS),
        "feed": feed,
        "graph": graph,
        "product_stage_lanes": product_stage_lanes,
        "product_orphans": product_orphans,
    }
    return render(request, "georivasources/derived_product_chain.html", context)


def item_lineage(request, item_pk):
    """
    Item-level provenance drill-down (ADR-0008): the input items a produced
    item was derived from, read from DerivationLink. The read-side lineage view
    for one produced Item.
    """
    from georiva.core.models import Item
    from georiva.sources.derivation_chain import item_lineage as lineage_sources

    item = get_org_object_or_404(request, Item, pk=item_pk)
    sources = lineage_sources(item)

    context = {
        "breadcrumbs_items": [
            {"url": reverse_lazy("wagtailadmin_home"), "label": _("Home")},
            {"url": reverse_lazy("feed_list"), "label": _("Feeds")},
            {"url": None, "label": _("Lineage")},
        ],
        "header_title": _("Item lineage — %s") % item,
        "header_icon": "site",
        "item": item,
        "sources": sources,
    }
    return render(request, "georivasources/item_lineage.html", context)
