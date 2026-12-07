"""A Variable not read from files needs no sources.

Only a Variable read out of ingested files names its bands (`sources`), a
transform over them, and the unit they arrive in. A harvested collection's
Variables are reached through the feed's Variable mapping (ADR 0042 §7), and a
recipe's output Variables are written by the recipe (ADR 0010 §2) — so neither
must be refused for having no source, and no Settings tab offers those fields
(ADR 0059). Each says so by its Provenance: ``harvested_by``, or
``derived_by_recipe`` (#711).
"""

import importlib

from django.apps import apps
from django.core.exceptions import ValidationError
from django.test import TestCase
from django.urls import reverse

from georiva.core.derived_products import DerivedProductDefinition, OutputRef
from georiva.core.models import Catalog, Collection, Unit, Variable
from georiva.organisations.models import OrganisationMembership
from georiva.organisations.testing import dial_org, make_organisation
from georiva.organisations.tests.factories import PASSWORD, grant_everything, make_user
from georiva.processing.recipes.climatology import ClimatologyRecipe
from georiva.sources.models import DataFeed, DerivedProduct, DerivedProductOutput
from georiva.sources.product_service import materialise_output_collections

backfill = importlib.import_module("georiva.core.migrations.0022_collection_derived_by_recipe")


class NotFileReadFixture:
    """Three collections in one catalog: one read from files, one harvested,
    one a derived product's output — each with one Variable that has no sources."""

    @classmethod
    def setUpTestData(cls):
        cls.org = make_organisation()
        cls.catalog = Catalog.objects.create(
            organisation=cls.org, name="Models", slug="models", file_format=Catalog.FileFormat.GEOTIFF
        )
        cls.feed = DataFeed.objects.create(name="Feed", catalog=cls.catalog)
        cls.unit, _ = Unit.objects.get_or_create(name="Celsius", symbol="C")

        cls.file_read = Collection.objects.create(catalog=cls.catalog, name="Files", slug="files")
        cls.harvested = Collection.objects.create(
            catalog=cls.catalog, name="Harvested", slug="harvested", harvested_by=cls.feed
        )
        cls.derived = Collection.objects.create(
            catalog=cls.catalog, name="Derived", slug="derived", derived_by_recipe="climatology"
        )

    def sourceless(self, collection, slug="tas"):
        return Variable(collection=collection, name=slug, slug=slug, source_unit=self.unit, unit=self.unit)


class ReadsVariablesFromFilesTests(NotFileReadFixture, TestCase):
    def test_a_plain_collection_reads_from_files(self):
        self.assertTrue(self.file_read.reads_variables_from_files)

    def test_a_harvested_collection_does_not(self):
        self.assertFalse(self.harvested.reads_variables_from_files)

    def test_a_recipes_output_does_not(self):
        self.assertFalse(self.derived.reads_variables_from_files)

    def test_a_binding_alone_is_not_provenance(self):
        """A product bound to a collection it did not create — an operator's,
        say — leaves that collection's Variables file-read (#711)."""
        product = DerivedProduct.objects.create(
            data_feed=self.feed, definition_key="clim", recipe_type="climatology", title="Climatology"
        )
        DerivedProductOutput.objects.create(
            product=product, role="value", output_key="files", collection=self.file_read
        )

        self.assertTrue(self.file_read.reads_variables_from_files)

    def test_an_unsaved_collection_reads_from_files(self):
        self.assertTrue(Collection(catalog=self.catalog, name="New", slug="new").reads_variables_from_files)


class VariableCleanTests(NotFileReadFixture, TestCase):
    def test_a_file_read_variable_still_needs_a_source(self):
        with self.assertRaises(ValidationError) as ctx:
            self.sourceless(self.file_read).clean()
        self.assertIn("sources", ctx.exception.message_dict)

    def test_a_harvested_variable_needs_none(self):
        self.sourceless(self.harvested).clean()

    def test_a_derived_output_variable_needs_none(self):
        self.sourceless(self.derived).clean()

    def test_the_range_rule_still_holds_for_a_harvested_variable(self):
        variable = self.sourceless(self.harvested)
        variable.value_min, variable.value_max = 10.0, 10.0
        with self.assertRaises(ValidationError) as ctx:
            variable.clean()
        self.assertIn("value_max", ctx.exception.message_dict)


class VariableSettingsTests(NotFileReadFixture, TestCase):
    """A Variable's Settings tabs, driven through the admin as an operator would.

    No tab holds the file-reading fields (ADR 0059), so a Variable that needs
    none — harvested, or a derived product's output — saves there as it stands.
    """

    def setUp(self):
        user = grant_everything(make_user("amina"))
        OrganisationMembership.objects.create(user=user, organisation=self.org, role=OrganisationMembership.Role.ADMIN)
        dial_org(self.client)
        self.client.login(username="amina", password=PASSWORD)

    def test_a_sourceless_variable_of_a_harvested_or_derived_collection_saves(self):
        for collection in (self.harvested, self.derived):
            variable = Variable.objects.create(
                collection=collection, name="tas", slug="tas", source_unit=self.unit, unit=self.unit
            )
            with self.subTest(collection=collection.slug):
                response = self.client.post(
                    reverse("variable_settings", args=[collection.pk, variable.pk, "describe"]),
                    {"name": "Air temperature", "description": "", "is_active": "on", "in_timeseries_store": "on"},
                )

                self.assertEqual(response.status_code, 302)
                variable.refresh_from_db()
                self.assertEqual(variable.name, "Air temperature")
                self.assertFalse(variable.sources)

    def test_no_tab_offers_the_file_reading_fields(self):
        for collection in (self.file_read, self.harvested, self.derived):
            variable = Variable.objects.create(
                collection=collection, name="tas", slug="tas", source_unit=self.unit, unit=self.unit
            )
            for tab in ("describe", "units", "time-statistic"):
                with self.subTest(collection=collection.slug, tab=tab):
                    form = self.client.get(
                        reverse("variable_settings", args=[collection.pk, variable.pk, tab])
                    ).context["form"]

                    self.assertNotIn("sources", form.fields)
                    self.assertNotIn("transform_type", form.fields)


class DerivationProvenanceTests(NotFileReadFixture, TestCase):
    """Who stamps ``derived_by_recipe``, and only on a row they create."""

    def definition(self, slug, recipe_type="climatology"):
        return DerivedProductDefinition(
            key="clim",
            recipe_type=recipe_type,
            label="Clim",
            description="",
            config_schema=(),
            inputs=(),
            outputs=(OutputRef(role="climatology", collection=slug),),
            trigger_mode="scheduled",
        )

    def test_materialising_a_product_stamps_the_output_it_creates(self):
        (collection,) = materialise_output_collections(self.feed, self.definition("normals"))

        self.assertEqual(collection.derived_by_recipe, "climatology")
        self.assertFalse(collection.reads_variables_from_files)

    def test_a_promotion_output_is_not_stamped(self):
        """Promotion copies into the feed's published collection, whose
        Variables are file-read and keep their sources — the #710 regression."""
        (collection,) = materialise_output_collections(self.feed, self.definition("published", "promotion"))

        self.assertEqual(collection.derived_by_recipe, "")
        self.assertTrue(collection.reads_variables_from_files)

    def test_an_unregistered_recipes_output_is_not_stamped(self):
        (collection,) = materialise_output_collections(self.feed, self.definition("orphan", "no-such-recipe"))

        self.assertEqual(collection.derived_by_recipe, "")

    def test_materialising_onto_an_existing_collection_leaves_it_as_it_is(self):
        (collection,) = materialise_output_collections(self.feed, self.definition("files"))

        self.assertEqual(collection.pk, self.file_read.pk)
        self.assertEqual(collection.derived_by_recipe, "")

    def test_the_core_climatology_recipe_stamps_the_collection_it_creates(self):
        unit = {"source_collection": "tas", "season": "DJF", "quantity": "value", "baseline": None}

        collection = ClimatologyRecipe()._published_collection(unit, self.catalog)

        self.assertEqual(collection.derived_by_recipe, "climatology")
        self.assertFalse(collection.reads_variables_from_files)

    def test_the_backfill_stamps_a_bound_output_with_its_products_recipe(self):
        bound = Collection.objects.create(catalog=self.catalog, name="Bound", slug="bound")
        product = DerivedProduct.objects.create(
            data_feed=self.feed, definition_key="anom", recipe_type="chirps-anomaly", title="Anomaly"
        )
        DerivedProductOutput.objects.create(product=product, role="anomaly", output_key="bound", collection=bound)

        backfill.stamp_bound_outputs(apps, None)

        bound.refresh_from_db()
        self.assertEqual(bound.derived_by_recipe, "chirps-anomaly")
        self.file_read.refresh_from_db()
        self.assertEqual(self.file_read.derived_by_recipe, "")
        self.derived.refresh_from_db()
        self.assertEqual(self.derived.derived_by_recipe, "climatology")

    def test_the_backfill_leaves_a_promotion_output_unstamped(self):
        published = Collection.objects.create(catalog=self.catalog, name="Published", slug="published")
        product = DerivedProduct.objects.create(
            data_feed=self.feed, definition_key="promote", recipe_type="promotion", title="Promotion"
        )
        DerivedProductOutput.objects.create(
            product=product, role="served", output_key="published", collection=published
        )

        backfill.stamp_bound_outputs(apps, None)

        published.refresh_from_db()
        self.assertEqual(published.derived_by_recipe, "")
        self.assertTrue(published.reads_variables_from_files)
