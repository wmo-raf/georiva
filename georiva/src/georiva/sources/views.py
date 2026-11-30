import json

from django.contrib import messages
from django.db.models import Count
from django.shortcuts import redirect, render
from django.urls import reverse, reverse_lazy
from django.utils.functional import cached_property
from django.utils.timesince import timesince
from django.utils.translation import gettext as _
from django.utils.translation import gettext_lazy, ngettext
from wagtail.admin.forms import WagtailAdminModelForm
from wagtail.admin.ui.tables import BooleanColumn, ButtonsColumnMixin, TitleColumn
from wagtail.admin.views.generic import IndexView
from wagtail.admin.widgets import Button, ButtonWithDropdown, HeaderButton

from georiva.organisations.access import get_org_object_or_404, get_via_scoped_parent_or_404
from georiva.organisations.scoping import OrgScopedViewMixin
from georiva.sources.health import Health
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


class DataFeedButtonsColumn(ButtonsColumnMixin, TitleColumn):
    def get_buttons(self, instance, parent_context):
        buttons = []
        more_buttons = []

        if edit_url := instance.edit_url:
            more_buttons.append(
                Button(
                    _("Edit"),
                    url=edit_url,
                    icon_name="edit",
                    attrs={"aria-label": _("Edit '%(title)s'") % {"title": str(instance)}},
                    priority=10,
                )
            )

        if delete_url := instance.delete_url:
            more_buttons.append(
                Button(
                    _("Delete"),
                    url=delete_url,
                    icon_name="bin",
                    attrs={"aria-label": _("Delete '%(title)s'") % {"title": str(instance)}},
                    priority=30,
                )
            )

        if more_buttons:
            buttons.append(
                ButtonWithDropdown(
                    buttons=more_buttons,
                    icon_name="dots-horizontal",
                    attrs={
                        "aria-label": _("More options for '%(title)s'") % {"title": str(instance)},
                    },
                )
            )

        return buttons


class DataFeedIndexView(OrgScopedViewMixin, IndexView):
    """Data Feed listing, built on Wagtail's generic IndexView so server-side
    pagination and the admin header search (with its AJAX results swap) work
    out of the box.

    Registered directly at the "data_feed_list" URL name rather than through a
    ModelViewSet: that name is reversed by DataFeedSuccessUrlMixin,
    DataFeed.delete_url, the admin menu and breadcrumbs in several templates,
    and a viewset would rename it.

    Ordering is health-first, which is the whole point of annotating health in
    SQL — a failing feed sorts onto page 1 instead of hiding on page 3.
    """

    model = DataFeed
    paginate_by = 20
    page_title = gettext_lazy("Pull feeds")
    header_icon = "file-import"
    search_fields = ["name"]
    index_url_name = "data_feed_list"
    index_results_url_name = "data_feed_list_results"
    template_name = "georivasources/data_feed_list.html"
    results_template_name = "georivasources/data_feed_list_results.html"

    def get_base_queryset(self):
        # select_related: the identity line renders the catalog name.
        # distinct=True: counting across two joins otherwise multiplies the rows.
        return (
            DataFeed.objects.with_health()
            .select_related("catalog")
            .annotate(
                collection_count=Count("collection_links", distinct=True),
                product_count=Count("derived_products", distinct=True),
            )
        )

    def _build_row(self, feed):
        """Everything one status row renders, resolved once per feed.

        Built here rather than in the template so the template stays free of
        logic, and so the per-row work is visible in one place when tuning
        queries.
        """
        health = Health.from_rank(feed.health_rank)
        feed_class = feed.get_real_instance_class() or DataFeed
        source_label = str(feed_class._meta.verbose_name)
        return {
            "feed": feed,
            "health": health,
            "detail_url": reverse("data_feed_detail", kwargs={"pk": feed.pk}),
            "runs_url": reverse("data_feed_fetch_runs", kwargs={"feed_pk": feed.pk}),
            # A feed that fetches no files has none to ingest, and no page of them.
            "ingestions_url": (
                reverse("data_feed_ingestions", kwargs={"feed_pk": feed.pk}) if feed_class.fetches_files else None
            ),
            "chain_url": reverse("derived_product_chain", kwargs={"feed_pk": feed.pk}),
            "edit_url": feed.edit_url,
            "delete_url": feed.delete_url,
            # Only surfaced where it is current: last_run_message survives a
            # later success, so showing it unconditionally would report a fixed
            # failure as an ongoing one.
            "failure_reason": (
                feed.last_run_message if health in (Health.FAILED, Health.PARTIAL) and feed.last_run_message else ""
            ),
            # Suppressed when it merely repeats the name: operators often name a
            # feed after its plugin, and "CHIRPS Data Feed · CHIRPS Data Feed"
            # is noise on a line meant to disambiguate similar feeds.
            "source_label": ("" if source_label.casefold() == feed.name.casefold() else source_label),
            "interval_label": _humanize_minutes(feed.interval_minutes),
            # timesince returns "1 week, 5 days"; on a scan surface the leading
            # unit is the whole signal and the rest is noise.
            "last_run_label": (timesince(feed.last_run_at).split(",")[0] if feed.last_run_at else ""),
        }

    def _health_chips(self):
        """Per-state counts for the filter chips.

        Deliberately computed over the *unfiltered* queryset: once a filter is
        applied the chips must still show the whole picture, otherwise the one
        you clicked reads as the only state that exists. One GROUP BY.

        "Unfiltered" means the health filter and the search box. It never meant
        the organisation: these are the listing's own totals, so they count the
        rows the listing lists — this organisation's.
        """
        # Deliberately NOT get_base_queryset(): its collection/product Count
        # annotations join, and a feed with 3 products would then be counted
        # three times by this GROUP BY. with_health() carries no joins. Scoping
        # is therefore applied here directly rather than inherited from it.
        counts = dict(
            self.scope(DataFeed.objects.with_health())
            .values_list("health_rank")
            .annotate(n=Count("pk"))
            .values_list("health_rank", "n")
        )
        return [
            {
                "state": state,
                "count": counts.get(state.rank, 0),
                "url": self._listing_url(health=state.rank),
            }
            for state in sorted(Health, key=lambda s: s.rank)
            # Zero-count states are hidden to keep the bar short -- except the
            # one currently selected, which must stay visible so you can see
            # what you filtered to and click away from it.
            if counts.get(state.rank, 0) or state.rank == self.active_health
        ]

    def _listing_url(self, health=None):
        """A listing URL preserving search and sort, with pagination reset.

        Built here rather than in the template so the params that must survive
        (q, sort) and the one that must not (p) are stated once.
        """
        params = self.request.GET.copy()
        params.pop(self.page_kwarg, None)
        if health is None:
            params.pop("health", None)
        else:
            params["health"] = health
        encoded = params.urlencode()
        return f"?{encoded}" if encoded else "?"

    def get_context_data(self, **kwargs):
        context = super().get_context_data(**kwargs)
        context["feed_rows"] = [self._build_row(f) for f in context["object_list"]]
        chips = self._health_chips()
        context["health_chips"] = chips
        # The All chip must show the whole picture; paginator.count is the
        # filtered total and would collapse to the current selection.
        context["total_count"] = sum(chip["count"] for chip in chips)
        context["all_chip_url"] = self._listing_url(health=None)
        context["active_health"] = self.active_health
        context["active_sort"] = self.active_sort
        context["sort_options"] = [
            {"value": value, "label": label} for value, (label, _ordering) in self.SORT_OPTIONS.items()
        ]
        return context

    #: Sort options offered by the selector, keyed by the ?sort= value.
    #: Every ordering ends in "pk": names are not unique and last_run_at can tie,
    #: and an unstable sort lets rows repeat or vanish across page boundaries
    #: (Wagtail only appends -pk for querysets that are otherwise unordered).
    SORT_OPTIONS = {
        "health": (gettext_lazy("Health"), ("health_rank", "name", "pk")),
        "name": (gettext_lazy("Name A–Z"), ("name", "pk")),
        "last_run": (gettext_lazy("Last run"), ("-last_run_at", "pk")),
    }
    DEFAULT_SORT = "health"

    @cached_property
    def active_sort(self):
        requested = self.request.GET.get("sort")
        return requested if requested in self.SORT_OPTIONS else self.DEFAULT_SORT

    @cached_property
    def active_health(self):
        """The requested health rank, or None. Unknown values are ignored
        rather than 404ing -- a stale bookmark should show the board, not
        an error."""
        raw = self.request.GET.get("health")
        try:
            rank = int(raw)
        except (TypeError, ValueError):
            return None
        return rank if rank in {state.rank for state in Health} else None

    def filter_queryset(self, queryset):
        queryset = super().filter_queryset(queryset)
        if self.active_health is not None:
            queryset = queryset.filter(health_rank=self.active_health)
        return queryset

    def order_queryset(self, queryset):
        if self.ordering:
            return super().order_queryset(queryset)
        return queryset.order_by(*self.SORT_OPTIONS[self.active_sort][1])

    @cached_property
    def columns(self):
        def get_url(instance):
            return reverse("data_feed_detail", kwargs={"pk": instance.pk})

        return [
            DataFeedButtonsColumn("name", label=_("Pull feed"), get_url=get_url),
            BooleanColumn("is_active", label=_("Active")),
        ]

    @cached_property
    def header_buttons(self):
        return [
            HeaderButton(
                label=_("Add pull feed"),
                url=reverse("data_feed_add_select"),
                icon_name="plus",
            ),
        ]

    def get_breadcrumbs_items(self):
        return [
            {"url": reverse("wagtailadmin_home"), "label": _("Home")},
            {"url": None, "label": _("Pull feeds")},
        ]


data_feed_list = DataFeedIndexView.as_view()
data_feed_list_results = DataFeedIndexView.as_view(results_only=True)


def data_feed_detail(request, pk):
    """Dashboard view for a single DataFeed."""
    feed = get_org_object_or_404(request, DataFeed, pk=pk)

    # Activity stat cards (PRD #217 follow-up): pure summaries — actions
    # (Fetch now, checks, retries) live on the linked activity pages.
    from georiva.sources.acquisition_tracking import feed_fetch_runs, retry_display

    runs = feed_fetch_runs(feed)
    last_run = runs.first()
    acquisition_summary = {
        "total_runs": runs.count(),
        "last_run": last_run,
        # Why the last run stopped is on the card; so is where its retry stands.
        "retry": retry_display(last_run) if last_run else None,
    }

    from georiva.ingestion.ingestion_tracking import feed_ingestion_status_counts
    from georiva.ingestion.models import FileIngestion

    ingestion_counts = feed_ingestion_status_counts(feed)
    ingestion_count_rows = [(value, label, ingestion_counts[value]) for value, label in FileIngestion.Status.choices]

    raw_links = feed.collection_links.select_related("collection__catalog").all()
    collection_links = [link.get_real_instance() for link in raw_links]

    real_feed = feed.get_real_instance()
    all_definitions = type(real_feed).get_collection_definitions()
    enabled_keys = {link.definition_key for link in collection_links if link.definition_key}

    # Pair each definition with its link (or None if not enabled)
    # For enabled collections, count how many of the definition's variables are present
    from django.utils.text import slugify as _slugify

    definition_link_pairs = []
    link_by_key = {link.definition_key: link for link in collection_links if link.definition_key}
    for defn in all_definitions:
        link = link_by_key.get(defn.key)
        var_count = 0
        if link and defn.variables:
            def_slugs = {_slugify(v.key) for v in defn.variables}
            existing_slugs = set(link.collection.variables.values_list("slug", flat=True))
            var_count = len(def_slugs & existing_slugs)
        definition_link_pairs.append(
            {
                "definition": defn,
                "link": link,
                "enabled": defn.key in enabled_keys,
                "var_count": var_count,
                "var_total": len(defn.variables),
                "multi_variable": len(defn.variables) > 1,
            }
        )

    # Derived-products chain panel — the primary management surface (ADR-0008).
    # A malformed plugin declaration can't be laid out into stages; degrade to an
    # empty panel rather than breaking the whole feed page.
    from georiva.core.derived_products.chain import ChainError
    from georiva.sources.product_service import build_chain

    try:
        chain = build_chain(feed)
        product_stage_lanes = chain["stages"]
        product_orphans = chain["orphans"]
    except ChainError as exc:
        product_stage_lanes = []
        product_orphans = []
        messages.error(request, _("Derived-product chain is invalid: %s") % exc)

    context = {
        "breadcrumbs_items": [
            {"url": reverse_lazy("wagtailadmin_home"), "label": _("Home")},
            {"url": reverse_lazy("data_feed_list"), "label": _("Pull feeds")},
            {"url": None, "label": feed.name},
        ],
        "feed": feed,
        "real_feed": real_feed,
        "collection_links": collection_links,
        "definition_link_pairs": definition_link_pairs,
        "product_stage_lanes": product_stage_lanes,
        "product_orphans": product_orphans,
        "acquisition_summary": acquisition_summary,
        "ingestion_counts": ingestion_counts,
        "ingestion_count_rows": ingestion_count_rows,
        "feed_type_name": type(real_feed)._meta.verbose_name,
        "run_words": _run_words(real_feed),
        "header_title": feed.name,
        "header_icon": "file-import",
    }

    return render(request, "georivasources/data_feed_detail.html", context)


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
                    "header_title": _("Disable %s") % product_label(product),
                    "header_icon": "warning",
                    **confirm_ctx,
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
    detail_url = reverse("data_feed_detail", kwargs={"pk": feed_pk})
    return _apply_product_toggle(
        request,
        product,
        confirm_ctx={
            "breadcrumbs_items": [
                {"url": reverse_lazy("wagtailadmin_home"), "label": _("Home")},
                {"url": reverse_lazy("data_feed_list"), "label": _("Pull feeds")},
                {"url": detail_url, "label": product.data_feed.name},
                {"url": None, "label": _("Disable")},
            ],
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
    return redirect("data_feed_detail", pk=feed_pk)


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
            return redirect("data_feed_detail", pk=feed_pk)
    else:
        display_form = display_form_cls(instance=product)
        collection_forms = [_collection_form(c) for c in collections]
        config_form = config_form_cls(initial=product.config, prefix="config") if config_form_cls else None
        interval_error = None

    return render(
        request,
        "georivasources/product_edit.html",
        {
            "breadcrumbs_items": [
                {"url": reverse_lazy("wagtailadmin_home"), "label": _("Home")},
                {"url": reverse_lazy("data_feed_list"), "label": _("Pull feeds")},
                {"url": reverse("data_feed_detail", kwargs={"pk": feed_pk}), "label": product.data_feed.name},
                {"url": None, "label": product.display_label},
            ],
            "header_title": _("Edit %s") % product.display_label,
            "header_icon": "cog",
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
    from georiva.sources.product_service import ProductActionError, enable_new_definition

    feed = get_org_object_or_404(request, DataFeed, pk=feed_pk)
    real_feed = feed.get_real_instance()
    definition = next((d for d in real_feed.get_derived_products() if d.key == definition_key), None)
    if definition is None:
        messages.error(request, _("Unknown derived product: %s") % definition_key)
        return redirect("data_feed_detail", pk=feed_pk)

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
            return redirect("data_feed_detail", pk=feed_pk)
    else:
        form = form_cls(prefix="config") if form_cls else None

    return render(
        request,
        "georivasources/product_enable_new.html",
        {
            "breadcrumbs_items": [
                {"url": reverse_lazy("wagtailadmin_home"), "label": _("Home")},
                {"url": reverse_lazy("data_feed_list"), "label": _("Pull feeds")},
                {"url": reverse("data_feed_detail", kwargs={"pk": feed_pk}), "label": feed.name},
                {"url": None, "label": _("Enable %s") % definition.label},
            ],
            "header_title": _("Enable %s") % definition.label,
            "header_icon": "plus",
            "feed": feed,
            "definition": definition,
            "config_form": form,
        },
    )


def feed_product_delete_orphan(request, feed_pk, product_pk):
    """Delete an orphaned product's configuration row from the chain panel. The
    confirmation states that its already-published collections and data are kept
    — only the row is removed."""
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
        return redirect("data_feed_detail", pk=feed_pk)

    return render(
        request,
        "georivasources/product_delete_orphan_confirm.html",
        {
            "breadcrumbs_items": [
                {"url": reverse_lazy("wagtailadmin_home"), "label": _("Home")},
                {"url": reverse_lazy("data_feed_list"), "label": _("Pull feeds")},
                {"url": reverse("data_feed_detail", kwargs={"pk": feed_pk}), "label": product.data_feed.name},
                {"url": None, "label": _("Delete")},
            ],
            "header_title": _("Delete %s") % product.display_label,
            "header_icon": "warning",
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
    return redirect("data_feed_detail", pk=feed_pk)


def data_feed_edit(request, pk):
    """Edit feed name, interval, and global config fields inline."""
    feed = get_org_object_or_404(request, DataFeed, pk=pk)
    real_feed = feed.get_real_instance()
    real_cls = type(real_feed)

    # This page lays out plain fields. A feed whose form has an inline table
    # (a harvest feed's Variable mapping) is edited on its viewset's form.
    if _has_inline_panels(real_cls) and real_feed.edit_url:
        return redirect(real_feed.edit_url)

    form_cls = _global_config_form_class(real_cls, include_base=True)

    if request.method == "POST":
        form = form_cls(request.POST, instance=real_feed)
        if form.is_valid():
            form.save()
            messages.success(request, _("Feed details updated."))
            return redirect("data_feed_detail", pk=pk)
    else:
        form = form_cls(instance=real_feed)

    return render(
        request,
        "georivasources/data_feed_edit.html",
        {
            "breadcrumbs_items": [
                {"url": reverse_lazy("wagtailadmin_home"), "label": _("Home")},
                {"url": reverse_lazy("data_feed_list"), "label": _("Pull feeds")},
                {"url": reverse("data_feed_detail", kwargs={"pk": pk}), "label": feed.name},
                {"url": None, "label": _("Edit")},
            ],
            "header_title": _("Edit %s") % feed.name,
            "header_icon": "file-import",
            "feed": feed,
            "form": form,
        },
    )


def data_feed_delete(request, pk):
    """Confirmation page enumerating the cascade before deleting a DataFeed.

    Deleting a feed also deletes its claimed Catalog and, through it, every
    Collection, Item and Asset inside (issue #243) — so the page lists those
    victims plus any other feeds' derived products bound to the doomed
    collections, and only deletes on an explicit POST.
    """
    from django.db.models import Count, Q
    from wagtail.admin.auth import permission_denied
    from wagtail.permissions import ModelPermissionPolicy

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
        return redirect("data_feed_list")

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
            "breadcrumbs_items": [
                {"url": reverse_lazy("wagtailadmin_home"), "label": _("Home")},
                {"url": reverse_lazy("data_feed_list"), "label": _("Pull feeds")},
                {"url": reverse("data_feed_detail", kwargs={"pk": pk}), "label": feed.name},
                {"url": None, "label": _("Delete")},
            ],
            "header_title": _("Delete %s") % feed.name,
            "header_icon": "warning",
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
    from georiva.sources.setup_service import SourceSetupService

    feed = get_org_object_or_404(request, DataFeed, pk=feed_pk)

    real_feed = feed.get_real_instance()
    real_cls = type(real_feed)

    definitions = {d.key: d for d in real_cls.get_collection_definitions()}
    definition = definitions.get(definition_key)
    if not definition:
        messages.error(request, _("Unknown collection definition: %s") % definition_key)
        return redirect("data_feed_detail", pk=feed_pk)

    if not feed.catalog:
        messages.error(request, _("This DataFeed has no linked Catalog. Cannot add collections."))
        return redirect("data_feed_detail", pk=feed_pk)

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
            return redirect("data_feed_detail", pk=feed_pk)

        for e in errors:
            messages.error(request, e)
    else:
        config_form = config_form_cls() if config_form_cls else None

    return render(
        request,
        "georivasources/definition_collection_form.html",
        {
            "breadcrumbs_items": [
                {"url": reverse_lazy("wagtailadmin_home"), "label": _("Home")},
                {"url": reverse_lazy("data_feed_list"), "label": _("Pull feeds")},
                {"url": reverse("data_feed_detail", kwargs={"pk": feed_pk}), "label": feed.name},
                {"url": None, "label": _("Add Collection")},
            ],
            "header_title": _("Add Collection — %s") % definition.name,
            "header_icon": "file-import",
            "feed": feed,
            "definition": definition,
            "config_form": config_form,
            "multi_variable": len(definition.variables) > 1,
            "variable_groups": _build_variable_groups(definition),
        },
    )


def definition_collection_edit(request, feed_pk, link_pk):
    """Edit per-collection config for an existing link."""
    from georiva.sources.models import DataFeedCollectionLink

    feed = get_org_object_or_404(request, DataFeed, pk=feed_pk)

    base_link = get_org_object_or_404(request, DataFeedCollectionLink, pk=link_pk, data_feed=feed)
    link = base_link.get_real_instance()

    real_cls = type(feed.get_real_instance())
    definitions = {d.key: d for d in real_cls.get_collection_definitions()}
    definition = definitions.get(link.definition_key)

    form_cls = type(link).get_form_class()

    if not form_cls:
        messages.info(request, _("This collection link has no configurable fields."))
        return redirect("data_feed_detail", pk=feed_pk)

    if request.method == "POST":
        form = form_cls(request.POST, instance=link)
        if form.is_valid():
            form.save()
            messages.success(request, _("Collection config updated."))
            return redirect("data_feed_detail", pk=feed_pk)
    else:
        form = form_cls(instance=link)

    return render(
        request,
        "georivasources/definition_collection_form.html",
        {
            "breadcrumbs_items": [
                {"url": reverse_lazy("wagtailadmin_home"), "label": _("Home")},
                {"url": reverse_lazy("data_feed_list"), "label": _("Pull feeds")},
                {"url": reverse("data_feed_detail", kwargs={"pk": feed_pk}), "label": feed.name},
                {"url": None, "label": _("Edit Collection Config")},
            ],
            "header_title": _("Edit Collection Config"),
            "header_icon": "file-import",
            "feed": feed,
            "link": link,
            "definition": definition,
            "config_form": form,
            "is_edit": True,
            "multi_variable": False,  # variable selection not available on edit
        },
    )


def definition_collection_remove_confirm(request, feed_pk, link_pk):
    """Confirmation page before removing a collection link and deleting the collection."""
    from georiva.sources.models import DataFeedCollectionLink

    feed = get_org_object_or_404(request, DataFeed, pk=feed_pk)
    base_link = get_org_object_or_404(request, DataFeedCollectionLink, pk=link_pk, data_feed=feed)
    link = base_link.get_real_instance()
    collection = link.collection

    if request.method == "POST":
        collection_name = collection.name
        collection.delete()  # cascades: link → Variables → Items → Assets
        messages.success(request, _("'%s' and all its data have been deleted.") % collection_name)
        return redirect("data_feed_detail", pk=feed_pk)

    return render(
        request,
        "georivasources/definition_collection_remove_confirm.html",
        {
            "breadcrumbs_items": [
                {"url": reverse_lazy("wagtailadmin_home"), "label": _("Home")},
                {"url": reverse_lazy("data_feed_list"), "label": _("Pull feeds")},
                {"url": reverse("data_feed_detail", kwargs={"pk": feed_pk}), "label": feed.name},
                {"url": None, "label": _("Remove Collection")},
            ],
            "header_title": _("Remove Collection — %s") % collection.name,
            "header_icon": "warning",
            "feed": feed,
            "link": link,
            "collection": collection,
        },
    )


def definition_collection_vars_edit(request, feed_pk, link_pk):
    """Manage which variables from the definition are active in the collection."""
    from django.utils.text import slugify

    from georiva.sources.models import DataFeedCollectionLink
    from georiva.sources.setup_service import SourceSetupService

    feed = get_org_object_or_404(request, DataFeed, pk=feed_pk)
    base_link = get_org_object_or_404(request, DataFeedCollectionLink, pk=link_pk, data_feed=feed)
    link = base_link.get_real_instance()
    collection = link.collection

    real_cls = type(feed.get_real_instance())
    definitions = {d.key: d for d in real_cls.get_collection_definitions()}
    definition = definitions.get(link.definition_key)

    if not definition or len(definition.variables) <= 1:
        return redirect("data_feed_detail", pk=feed_pk)

    existing_slugs = set(collection.variables.values_list("slug", flat=True))

    if request.method == "POST":
        selected_keys = set(request.POST.getlist("variables"))
        service = SourceSetupService()

        for var_def in definition.variables:
            var_slug = slugify(var_def.key)
            in_collection = var_slug in existing_slugs
            selected = var_def.key in selected_keys

            if selected and not in_collection:
                service._upsert_variable(collection, var_def)
            elif not selected and in_collection:
                collection.variables.filter(slug=var_slug).delete()

        messages.success(request, _("Variables updated for '%s'.") % collection.name)
        return redirect("data_feed_detail", pk=feed_pk)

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
            "breadcrumbs_items": [
                {"url": reverse_lazy("wagtailadmin_home"), "label": _("Home")},
                {"url": reverse_lazy("data_feed_list"), "label": _("Pull feeds")},
                {"url": reverse("data_feed_detail", kwargs={"pk": feed_pk}), "label": feed.name},
                {"url": None, "label": _("Manage Variables")},
            ],
            "header_title": _("Manage Variables — %s") % collection.name,
            "header_icon": "list-ul",
            "feed": feed,
            "link": link,
            "definition": definition,
            "collection": collection,
            "variable_groups": variable_groups,
            "var_total": len(definition.variables),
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
            {"url": reverse_lazy("data_feed_list"), "label": _("Pull feeds")},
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
        {"url": reverse_lazy("data_feed_list"), "label": _("Pull feeds")},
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


def _global_config_form_class(model_cls, include_base=False):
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
        {"url": reverse_lazy("data_feed_list"), "label": _("Pull feeds")},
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
        {"url": reverse_lazy("data_feed_list"), "label": _("Pull feeds")},
        {"url": reverse("setup_wizard_select"), "label": _("Setup Wizard")},
        {"url": None, "label": verbose_name},
        {"url": None, "label": _("Step 1 of 3 — Catalog")},
    ]
    return render(
        request,
        "georivasources/wizard_step1_catalog.html",
        {
            "breadcrumbs_items": breadcrumbs,
            "header_title": f"{verbose_name} — {_('Step 1 of 3 — Catalog')}",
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
            "breadcrumbs_items": _wizard_breadcrumbs(model_name, verbose_name, _("Step 2 of 3 — Feed Details")),
            "header_title": f"{verbose_name} — {_('Step 2 of 3 — Feed Details')}",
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
            "breadcrumbs_items": _wizard_breadcrumbs(model_name, verbose_name, _("Step 3 of 3 — Collections")),
            "header_title": f"{verbose_name} — {_('Step 3 of 3 — Collections')}",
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

    context = {
        # Rendered by the slim header via wagtailadmin/generic/base.html.
        "breadcrumbs_items": _product_breadcrumbs(product),
        "header_title": _("Runs — %s") % product.display_label,
        "header_icon": "cogs",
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
        {"url": reverse_lazy("data_feed_list"), "label": _("Pull feeds")},
        {"url": reverse("data_feed_detail", kwargs={"pk": product.data_feed_id}), "label": product.data_feed.name},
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
    """
    Acquisition Activity run list (PRD #217, issue #218): one DataFeed's
    FetchRuns, newest first, with a status filter and pagination. The read-side
    query lives in feed_fetch_runs(); this view only paginates and shapes rows
    (duration, error snippet) for display. Collection-agnostic (ADR-0003).
    """
    from django.core.paginator import Paginator

    from georiva.sources.acquisition_tracking import (
        feed_fetch_runs,
        run_duration_seconds,
        with_live_counters,
    )
    from georiva.sources.models import FetchRun

    feed = get_org_object_or_404(request, DataFeed, pk=feed_pk)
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
        return redirect("data_feed_fetch_runs", feed_pk=feed.pk)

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

    status = request.GET.get("status") or None

    paginator = Paginator(feed_fetch_runs(feed, status=status), 25)
    page = paginator.get_page(request.GET.get("page"))

    rows = [{"run": with_live_counters(run), "duration": run_duration_seconds(run)} for run in page]

    context = {
        "breadcrumbs_items": [
            {"url": reverse_lazy("wagtailadmin_home"), "label": _("Home")},
            {"url": reverse_lazy("data_feed_list"), "label": _("Pull feeds")},
            {"url": reverse("data_feed_detail", kwargs={"pk": feed.pk}), "label": feed.name},
            {"url": None, "label": run_words["activity"]},
        ],
        "header_title": f"{run_words['activity']} — {feed.name}",
        "header_icon": "download",
        "feed": feed,
        "real_feed": real_feed,
        "run_words": run_words,
        "rows": rows,
        "page": page,
        "statuses": FetchRun.Status.choices,
        "current_status": status or "",
        "check_results": check_results,
    }
    return render(request, "georivasources/data_feed_fetch_runs.html", context)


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
        "breadcrumbs_items": [
            {"url": reverse_lazy("wagtailadmin_home"), "label": _("Home")},
            {"url": reverse_lazy("data_feed_list"), "label": _("Pull feeds")},
            {"url": reverse("data_feed_detail", kwargs={"pk": feed.pk}), "label": feed.name},
            {"url": None, "label": _("Ingestion Activity")},
        ],
        "header_title": _("Ingestion Activity — %s") % feed.name,
        "header_icon": "cogs",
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

    runs_url = reverse("data_feed_fetch_runs", kwargs={"feed_pk": feed.pk})
    context = {
        "breadcrumbs_items": _fetch_run_breadcrumbs(feed, run_words),
        "header_title": f"{run_words['run']} — {feed.name}",
        "header_icon": "download",
        "feed": feed,
        "real_feed": real_feed,
        "run_words": run_words,
        "run": run,
        "duration": run_duration_seconds(run),
        "files": files,
        "runs_url": runs_url,
        "liveness": liveness,
        "retry": retry_display(run),
        "history": build_history(
            request,
            _fetch_run_history_sources(run),
            all_url=reverse("data_feed_fetch_run_history", kwargs={"feed_pk": feed.pk, "run_pk": run.pk}),
        ),
    }
    return render(request, "georivasources/data_feed_fetch_run_detail.html", context)


def _fetch_run_breadcrumbs(feed, run_words, *, leaf_url=None):
    return [
        {"url": reverse_lazy("wagtailadmin_home"), "label": _("Home")},
        {"url": reverse_lazy("data_feed_list"), "label": _("Pull feeds")},
        {"url": reverse("data_feed_detail", kwargs={"pk": feed.pk}), "label": feed.name},
        {"url": reverse("data_feed_fetch_runs", kwargs={"feed_pk": feed.pk}), "label": run_words["activity"]},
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
        "breadcrumbs_items": [
            {"url": reverse_lazy("wagtailadmin_home"), "label": _("Home")},
            {"url": reverse_lazy("data_feed_list"), "label": _("Pull feeds")},
            {"url": reverse("data_feed_detail", kwargs={"pk": feed.pk}), "label": feed.name},
            {"url": detail_url, "label": _("Run")},
            {"url": None, "label": _("Recover")},
        ],
        "header_title": f"{run_words['recover']} — {feed.name}",
        "header_icon": "download",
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
    context = {
        # Rendered by the slim header via wagtailadmin/generic/base.html.
        "breadcrumbs_items": _derivation_run_breadcrumbs(product),
        "header_title": _("Run — %s") % product.display_label,
        "header_icon": "cogs",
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
    Server-rendered chain diagram (ADR-0008): the planned DAG of a feed's
    pipeline — collections are nodes, products are edges labeled with
    recipe / status / readiness / trigger, including configured-but-unrun
    (blocked) edges with their reason. No interactive graph library.
    """
    from georiva.sources.derivation_chain import build_chain_graph

    feed = get_org_object_or_404(request, DataFeed, pk=feed_pk)
    graph = build_chain_graph(feed)

    context = {
        "breadcrumbs_items": [
            {"url": reverse_lazy("wagtailadmin_home"), "label": _("Home")},
            {"url": reverse_lazy("data_feed_list"), "label": _("Pull feeds")},
            {"url": reverse("data_feed_detail", kwargs={"pk": feed.pk}), "label": feed.name},
            {"url": None, "label": _("Chain")},
        ],
        "header_title": _("Derivation chain — %s") % feed.name,
        "header_icon": "site",
        "feed": feed,
        "graph": graph,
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
            {"url": reverse_lazy("data_feed_list"), "label": _("Pull feeds")},
            {"url": None, "label": _("Lineage")},
        ],
        "header_title": _("Item lineage — %s") % item,
        "header_icon": "site",
        "item": item,
        "sources": sources,
    }
    return render(request, "georivasources/item_lineage.html", context)
