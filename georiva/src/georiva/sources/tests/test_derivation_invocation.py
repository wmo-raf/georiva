"""
Product-driven invocation (ADR-0008, issue #147).

An arriving input finds the enabled DerivedProducts whose declared inputs match
its collection, builds a selector from each product's config, and calls the
engine's run(recipe, selector) — stamping the run with the product origin. This
application-layer dispatcher is the only place that knows about DerivedProduct;
the engine stays generic.
"""

from unittest.mock import MagicMock, patch

from django.test import TestCase

from georiva.core.derived_products import (
    DerivedProductDefinition,
    InputRef,
    OutputRef,
)
from georiva.core.models import Catalog, Collection
from georiva.organisations.testing import make_organisation
from georiva.processing.models import DerivationRun
from georiva.sources.derivation_invocation import (
    dispatch_due_scheduled_products,
    dispatch_for_input,
    product_origin,
    run_product_now,
)
from georiva.sources.models import DataFeed, DerivedProduct


def _mock_writer():
    w = MagicMock()
    w.bucket.save.side_effect = lambda path, data: path
    w.write_cog.side_effect = lambda arr, path, *a, **k: (path, None)
    return w


def _definition(**overrides):
    kwargs = dict(
        key="rain-normals",
        recipe_type="climatology",
        label="Rainfall normals",
        description="",
        config_schema=(),
        inputs=(InputRef(role="source", collection="rainfall"),),
        outputs=(OutputRef(role="served", collection="rainfall-normals"),),
        trigger_mode="event",
    )
    kwargs.update(overrides)
    return DerivedProductDefinition(**kwargs)


def _published_trigger(collection_slug="rainfall", published_item_id=5, collection_id=None):
    return {
        "published_item_id": published_item_id,
        "collection_id": collection_id,
        "collection_slug": collection_slug,
    }


def _pin(product, definition, catalog):
    """Pin binding rows for a product the way the enable path would (ADR-0010
    §2): a core Collection per referenced key, plus DerivedProductInput /
    DerivedProductOutput rows carrying the resolved collection FK. Dispatch now
    matches these rows by collection_id, so a test product must be bound to be
    dispatched."""
    from georiva.sources.models import DerivedProductInput, DerivedProductOutput

    def _col(slug):
        col, _ = Collection.objects.get_or_create(catalog=catalog, slug=slug, defaults={"name": slug})
        return col

    for ref in definition.inputs:
        DerivedProductInput.objects.update_or_create(
            product=product,
            role=ref.role,
            defaults={
                "required": ref.required,
                "source_key": ref.collection,
                "collection": _col(ref.collection),
            },
        )
    for ref in definition.outputs:
        DerivedProductOutput.objects.update_or_create(
            product=product,
            role=ref.role,
            defaults={"output_key": ref.collection, "collection": _col(ref.collection)},
        )


class DispatchForInputTests(TestCase):
    def setUp(self):
        self.catalog = Catalog.objects.create(
            organisation=make_organisation(), name="CHIRPS", slug="chirps", file_format="geotiff"
        )
        self.feed = DataFeed.objects.create(name="Feed", catalog=self.catalog)

    def _product(self, definition, **overrides):
        product = DerivedProduct.objects.create(
            data_feed=self.feed,
            definition_key=definition.key,
            recipe_type=definition.recipe_type,
            config=overrides.get("config", {}),
            is_enabled=overrides.get("is_enabled", True),
        )
        _pin(product, definition, self.catalog)
        return product

    def _trigger(self, collection_slug="rainfall", published_item_id=5):
        col, _ = Collection.objects.get_or_create(
            catalog=self.catalog, slug=collection_slug, defaults={"name": collection_slug}
        )
        return _published_trigger(
            collection_slug=collection_slug,
            published_item_id=published_item_id,
            collection_id=col.pk,
        )

    def test_matching_enabled_product_runs_with_selector_and_origin(self):
        definition = _definition()
        product = self._product(definition, config={"baseline": "1991-2020"})

        with patch("georiva.processing.engine.run") as run:
            dispatch_for_input(self._trigger(), dispatch=False)

        run.assert_called_once()
        selector = run.call_args.args[1]
        # Selector carries the product's config merged with the event coordinates.
        self.assertEqual(selector["baseline"], "1991-2020")
        self.assertEqual(selector["published_item_id"], 5)
        self.assertEqual(run.call_args.kwargs["origin"], f"derived_product:{product.pk}")

    def test_selector_carries_declared_inputs_and_outputs(self):
        # The recipe reads the product's collections from the selector — now from
        # the pinned binding rows, so each entry also carries a resolved
        # collection_id (ADR-0010 §4) alongside the declared key.
        definition = _definition()
        self._product(definition)

        with patch("georiva.processing.engine.run") as run:
            dispatch_for_input(self._trigger(), dispatch=False)

        rain = Collection.objects.get(catalog=self.catalog, slug="rainfall")
        normals = Collection.objects.get(catalog=self.catalog, slug="rainfall-normals")
        selector = run.call_args.args[1]
        self.assertEqual(
            selector["inputs"],
            [{"role": "source", "collection": "rainfall", "collection_id": rain.pk}],
        )
        self.assertEqual(
            selector["outputs"],
            [{"role": "served", "collection": "rainfall-normals", "collection_id": normals.pk}],
        )

    def test_selector_binding_omits_output_display_metadata(self):
        # OutputRef's title/description/visibility drive catalog materialisation,
        # NOT recipe behaviour — they must never enter the selector, or a display
        # edit would change a recipe's unit identity.
        definition = _definition(
            outputs=(
                OutputRef(
                    role="served",
                    collection="rainfall-normals",
                    title="Rainfall normals",
                    description="The normal.",
                    visibility="internal",
                ),
            )
        )
        self._product(definition)

        with patch("georiva.processing.engine.run") as run:
            dispatch_for_input(self._trigger(), dispatch=False)

        normals = Collection.objects.get(catalog=self.catalog, slug="rainfall-normals")
        self.assertEqual(
            run.call_args.args[1]["outputs"],
            [{"role": "served", "collection": "rainfall-normals", "collection_id": normals.pk}],
        )

    def test_product_on_a_different_collection_is_not_dispatched(self):
        # The product consumes 'temperature'; a 'rainfall' arrival (a distinct,
        # existing collection) must not match its binding.
        definition = _definition(inputs=(InputRef(role="source", collection="temperature"),))
        self._product(definition)

        with patch("georiva.processing.engine.run") as run:
            dispatch_for_input(self._trigger(collection_slug="rainfall"), dispatch=False)

        run.assert_not_called()

    def test_disabled_product_is_not_dispatched(self):
        definition = _definition()
        self._product(definition, is_enabled=False)

        with patch("georiva.processing.engine.run") as run:
            dispatch_for_input(self._trigger(), dispatch=False)

        run.assert_not_called()


class RunProductNowTests(TestCase):
    """The manual / backfill overlay: run a product on demand with a wide
    selector (its config), so the recipe enumerates all its units."""

    def setUp(self):
        self.catalog = Catalog.objects.create(
            organisation=make_organisation(), name="CHIRPS", slug="chirps", file_format="geotiff"
        )
        self.feed = DataFeed.objects.create(name="Feed", catalog=self.catalog)
        self.definition = _definition()
        self.product = DerivedProduct.objects.create(
            data_feed=self.feed,
            definition_key="rain-normals",
            recipe_type="climatology",
            config={"baseline": "1991-2020"},
            is_enabled=True,
        )
        _pin(self.product, self.definition, self.catalog)

    def test_runs_recipe_with_config_selector_and_product_origin(self):
        with (
            patch.object(DataFeed, "get_derived_products", return_value=[self.definition]),
            patch("georiva.processing.engine.run") as run,
        ):
            run_product_now(self.product, dispatch=False)

        run.assert_called_once()
        selector = run.call_args.args[1]
        rain = Collection.objects.get(catalog=self.catalog, slug="rainfall")
        normals = Collection.objects.get(catalog=self.catalog, slug="rainfall-normals")
        # Wide selector = the product's config + pinned binding (no event
        # trigger) -> backfill that can still read its collections, now by FK.
        self.assertEqual(selector["baseline"], "1991-2020")
        self.assertEqual(
            selector["inputs"],
            [{"role": "source", "collection": "rainfall", "collection_id": rain.pk}],
        )
        self.assertEqual(
            selector["outputs"],
            [{"role": "served", "collection": "rainfall-normals", "collection_id": normals.pk}],
        )
        self.assertEqual(run.call_args.kwargs["origin"], product_origin(self.product))

    def test_manual_run_stamps_the_manual_rerun_reason(self):
        with (
            patch.object(DataFeed, "get_derived_products", return_value=[self.definition]),
            patch("georiva.processing.engine.run") as run,
        ):
            run_product_now(self.product, dispatch=False)

        self.assertEqual(
            run.call_args.kwargs["reason"],
            DerivationRun.RetryReason.MANUAL_RERUN,
        )

    def test_disabled_product_dispatches_nothing(self):
        # A disabled product is inert on every path: event and scheduled already
        # filter on is_enabled, and the manual/backfill overlay must refuse it
        # too, so an unticked product fires no run when data arrives or on demand.
        self.product.is_enabled = False
        self.product.save(update_fields=["is_enabled"])

        with (
            patch.object(DataFeed, "get_derived_products", return_value=[self.definition]),
            patch("georiva.processing.engine.run") as run,
        ):
            result = run_product_now(self.product, dispatch=False)

        run.assert_not_called()
        self.assertEqual(result, [])


class OrphanExclusionTests(TestCase):
    """A row whose definition key the plugin no longer declares (removed/renamed
    by an upgrade) is inert on every path — definition_for returns None and each
    dispatcher skips it. This locks that in (issue #171)."""

    def setUp(self):
        self.catalog = Catalog.objects.create(
            organisation=make_organisation(), name="CHIRPS", slug="chirps", file_format="geotiff"
        )
        self.feed = DataFeed.objects.create(name="Feed", catalog=self.catalog)
        # An enabled row for a definition the (patched-empty) declaration omits.
        self.orphan = DerivedProduct.objects.create(
            data_feed=self.feed,
            definition_key="rain-normals",
            recipe_type="climatology",
            is_enabled=True,
        )

    def _orphaned(self):
        return patch.object(DataFeed, "get_derived_products", return_value=[])

    def test_orphan_is_excluded_from_event_dispatch(self):
        # A real, existing collection — the orphan is skipped because it has no
        # binding row on it (unbound), not because the trigger is empty.
        col = Collection.objects.create(catalog=self.catalog, slug="rainfall", name="Rainfall")
        trigger = _published_trigger(collection_id=col.pk)
        with self._orphaned(), patch("georiva.processing.engine.run") as run:
            result = dispatch_for_input(trigger, dispatch=False)
        run.assert_not_called()
        self.assertEqual(result, [])

    def test_orphan_is_excluded_from_scheduled_dispatch(self):
        with self._orphaned(), patch("georiva.processing.engine.run") as run:
            dispatched = dispatch_due_scheduled_products(dispatch=False)
        run.assert_not_called()
        self.assertEqual(dispatched, 0)

    def test_orphan_is_excluded_from_manual_run(self):
        with self._orphaned(), patch("georiva.processing.engine.run") as run:
            result = run_product_now(self.orphan, dispatch=False)
        run.assert_not_called()
        self.assertEqual(result, [])


class CrossCatalogIsolationTests(TestCase):
    """Two feeds of the same shape in different catalogs share a collection slug;
    an arriving item in one catalog must trigger only its own feed's product,
    because dispatch matches the collection FK, not the slug (ADR-0010 §4 AC2)."""

    def _feed_with_product(self, catalog_slug):
        catalog = Catalog.objects.create(
            organisation=make_organisation(), name=catalog_slug, slug=catalog_slug, file_format="geotiff"
        )
        feed = DataFeed.objects.create(name=f"Feed {catalog_slug}", catalog=catalog)
        definition = _definition()
        product = DerivedProduct.objects.create(
            data_feed=feed,
            definition_key=definition.key,
            recipe_type=definition.recipe_type,
            is_enabled=True,
        )
        _pin(product, definition, catalog)
        rainfall = Collection.objects.get(catalog=catalog, slug="rainfall")
        return product, rainfall

    def test_arrival_in_one_catalog_triggers_only_its_own_product(self):
        product_a, rainfall_a = self._feed_with_product("cat-a")
        product_b, rainfall_b = self._feed_with_product("cat-b")

        # An arrival for catalog A's rainfall collection (same slug as B's).
        trigger = _published_trigger(collection_id=rainfall_a.pk)
        with patch("georiva.processing.engine.run") as run:
            dispatch_for_input(trigger, dispatch=False)

        run.assert_called_once()
        self.assertEqual(run.call_args.kwargs["origin"], product_origin(product_a))


class UnboundProductSkippedTests(TestCase):
    """An enabled, still-declared product with no binding rows (e.g. its input
    collection was deleted) is inert on the event path — it simply never matches
    (ADR-0010 §4 AC4)."""

    def setUp(self):
        self.catalog = Catalog.objects.create(
            organisation=make_organisation(), name="CHIRPS", slug="chirps", file_format="geotiff"
        )
        self.feed = DataFeed.objects.create(name="Feed", catalog=self.catalog)
        self.rainfall = Collection.objects.create(catalog=self.catalog, slug="rainfall", name="Rainfall")

    def test_enabled_product_without_bindings_is_not_dispatched(self):
        definition = _definition()
        # Enabled + declared, but never pinned -> no DerivedProductInput rows.
        DerivedProduct.objects.create(
            data_feed=self.feed,
            definition_key=definition.key,
            recipe_type=definition.recipe_type,
            is_enabled=True,
        )

        trigger = _published_trigger(collection_id=self.rainfall.pk)
        with (
            patch.object(DataFeed, "get_derived_products", return_value=[definition]),
            patch("georiva.processing.engine.run") as run,
        ):
            result = dispatch_for_input(trigger, dispatch=False)

        run.assert_not_called()
        self.assertEqual(result, [])


class NotReadyWakeupTests(TestCase):
    """Completion wake-up (ADR-0020): a derived Published item revives the
    parked not_ready runs of enabled products with a pinned input on its
    collection — through the engine's resurrection primitive,
    never through candidate_units (the double-fire guard stays untouched)."""

    def setUp(self):
        self.catalog = Catalog.objects.create(
            organisation=make_organisation(), name="CHIRPS", slug="chirps", file_format="geotiff"
        )
        self.feed = DataFeed.objects.create(name="Feed", catalog=self.catalog)

    def _anomaly_product(self, *, is_enabled=True):
        definition = _definition(
            key="anomaly",
            recipe_type="chirps-anomaly",
            inputs=(
                InputRef(role="value", collection="rainfall"),
                InputRef(role="baseline", collection="climatology"),
            ),
            outputs=(OutputRef(role="anomaly", collection="anomaly"),),
        )
        product = DerivedProduct.objects.create(
            data_feed=self.feed,
            definition_key=definition.key,
            recipe_type=definition.recipe_type,
            is_enabled=is_enabled,
        )
        _pin(product, definition, self.catalog)
        return product

    def _completed_item(self, slug):
        """A stand-in for the just-derived Published item — the wake-up only
        reads ``collection_id``/``pk``."""
        from types import SimpleNamespace

        col, _ = Collection.objects.get_or_create(catalog=self.catalog, slug=slug, defaults={"name": slug})
        return SimpleNamespace(pk=99, collection_id=col.pk)

    def test_published_input_match_revives_the_products_parked_runs(self):
        from georiva.sources.derivation_invocation import resurrect_dependents

        product = self._anomaly_product()
        item = self._completed_item("climatology")

        with patch(
            "georiva.processing.invocation.resurrect_not_ready_units",
            return_value=3,
        ) as revive:
            revived = resurrect_dependents(item)

        self.assertEqual(revived, 3)
        revive.assert_called_once()
        kwargs = revive.call_args.kwargs
        self.assertEqual(kwargs["origins"], [product_origin(product)])
        self.assertEqual(kwargs["reason"], DerivationRun.RetryReason.INPUT_ARRIVED)

    def test_a_disabled_product_is_not_woken(self):
        from georiva.sources.derivation_invocation import resurrect_dependents

        self._anomaly_product(is_enabled=False)
        item = self._completed_item("climatology")

        with patch("georiva.processing.invocation.resurrect_not_ready_units") as revive:
            self.assertEqual(resurrect_dependents(item), 0)
        revive.assert_not_called()

    def test_the_engine_signal_reaches_the_receiver(self):
        # SourcesConfig.ready connected on_unit_completed; sending the engine's
        # signal must land in resurrect_dependents without any direct import.
        from georiva.processing.signals import unit_completed

        item = self._completed_item("climatology")
        with patch("georiva.sources.derivation_invocation.resurrect_dependents") as wake:
            unit_completed.send(sender=None, item=item, recipe_type="chirps-climatology")
        wake.assert_called_once_with(item)

    def test_a_wakeup_failure_never_propagates_to_the_producing_task(self):
        from georiva.processing.signals import unit_completed

        item = self._completed_item("climatology")
        with patch(
            "georiva.sources.derivation_invocation.resurrect_dependents",
            side_effect=RuntimeError("boom"),
        ):
            # Must not raise — the sweep is the safety net behind the wake-up.
            unit_completed.send(sender=None, item=item, recipe_type="x")
