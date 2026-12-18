"""Existing Variables get the standard name their plugin declares, once (ADR 0066 §19; #1015)."""

from unittest import mock

from django.contrib.contenttypes.models import ContentType
from django.test import TestCase

from georiva.core.models import Catalog, Collection, Unit, Variable
from georiva.organisations.testing import make_organisation
from georiva.sources.collection_definitions import CollectionDefinition, CollectionVariable
from georiva.sources.models import DataFeed, DataFeedCollectionLink
from georiva.sources.parameters import SourceKey
from georiva.sources.standard_names import fill_standard_names


def _declared(standard_name="precipitation_amount"):
    return CollectionDefinition(
        key="rain",
        name="Rain",
        time_resolution="dekadal",
        variables=(
            CollectionVariable(
                key="precip",
                name="Precipitation",
                source_units="mm",
                source_variable=SourceKey(name="precip"),
                standard_name=standard_name,
            ),
            CollectionVariable(key="other", name="Other", source_units="mm", source_variable=SourceKey(name="other")),
        ),
    )


class FillStandardNamesTests(TestCase):
    def setUp(self):
        catalog = Catalog.objects.create(organisation=make_organisation(), name="C", slug="c", file_format="geotiff")
        self.collection = Collection.objects.create(catalog=catalog, name="Rain", slug="rain")
        feed = DataFeed.objects.create(name="Feed", catalog=catalog)
        DataFeedCollectionLink.objects.create(data_feed=feed, collection=self.collection, definition_key="rain")
        mm = Unit.objects.get_or_create(symbol="mm", defaults={"name": "millimetre"})[0]
        self.precip = Variable.objects.create(
            collection=self.collection, name="Precipitation", slug="precip", source_unit=mm, unit=mm
        )
        self.other = Variable.objects.create(
            collection=self.collection, name="Other", slug="other", source_unit=mm, unit=mm
        )

    def fill(self, definition=None):
        with mock.patch.object(DataFeed, "get_collection_definitions", return_value=[definition or _declared()]):
            return fill_standard_names(DataFeedCollectionLink, Variable, ContentType)

    def test_a_blank_one_is_filled_from_the_plugins_spec(self):
        self.assertEqual(self.fill(), 1)
        self.precip.refresh_from_db()
        self.other.refresh_from_db()
        self.assertEqual((self.precip.standard_name, self.other.standard_name), ("precipitation_amount", ""))

    def test_an_operators_value_is_kept_and_a_second_run_changes_nothing(self):
        Variable.objects.filter(pk=self.precip.pk).update(standard_name="lwe_thickness_of_precipitation_amount")
        self.assertEqual(self.fill(), 0)
        self.precip.refresh_from_db()
        self.assertEqual(self.precip.standard_name, "lwe_thickness_of_precipitation_amount")
