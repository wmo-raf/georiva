"""A Variable not read from files needs no sources.

Only a Variable read out of ingested files names its bands (`sources`), a
transform over them, and the unit they arrive in. A harvested collection's
Variables are reached through the feed's Variable mapping (ADR 0042 §7), and a
derived product's output Variables are written by the product (ADR 0066 §14) — so neither
must be refused for having no source, and no Settings tab offers those fields
(ADR 0059). Each says so by its Provenance: ``harvested_by``, or
``derived_by_recipe`` (#711).
"""

from django.core.exceptions import ValidationError
from django.test import TestCase
from django.urls import reverse

from georiva.core.models import Catalog, Collection, Unit, Variable
from georiva.organisations.models import OrganisationMembership
from georiva.organisations.testing import dial_org, make_organisation
from georiva.organisations.tests.factories import PASSWORD, grant_everything, make_user
from georiva.sources.models import DataFeed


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
            catalog=cls.catalog, name="Derived", slug="derived", derived_by_recipe="product:1"
        )

    def sourceless(self, collection, slug="tas"):
        return Variable(collection=collection, name=slug, slug=slug, source_unit=self.unit, unit=self.unit)


class ReadsVariablesFromFilesTests(NotFileReadFixture, TestCase):
    def test_a_plain_collection_reads_from_files(self):
        self.assertTrue(self.file_read.reads_variables_from_files)

    def test_a_harvested_collection_does_not(self):
        self.assertFalse(self.harvested.reads_variables_from_files)

    def test_a_derived_products_output_does_not(self):
        self.assertFalse(self.derived.reads_variables_from_files)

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
