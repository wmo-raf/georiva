"""Suggested products (ADR 0066 §19, §22; #1023): templates matched to collections by what their data is.

A template's input says what it may read — a CF standard name, a time statistic, a
cadence, or a plugin's own collections — and ``suggestions`` lists, for collections,
each template one of their Variables fits, unless that product is already made.
"""

from django.test import TestCase

from georiva.core.models import Catalog, Collection, Unit, Variable
from georiva.organisations.testing import make_organisation
from georiva.processing import products, suggestions
from georiva.processing.workflows.templates import Match, ProductTemplate, TemplateInput, template_catalogue

from .workflow_data import RANGE, reduce_over_t


def _unit(symbol):
    return Unit.objects.get_or_create(symbol=symbol, defaults={"name": symbol})[0]


def template(match, id="test:t"):
    return ProductTemplate(
        id=id,
        name="T",
        summary="",
        workflow=reduce_over_t(),
        inputs=[TemplateInput("load", "Data", match=match)],
    )


class MatchingTestCase(TestCase):
    def setUp(self):
        self.organisation = make_organisation("kenya")
        self.catalog = Catalog.objects.create(
            organisation=self.organisation, name="Models", slug="models", file_format="geotiff"
        )

    def collection(self, slug="daily", **fields):
        return Collection.objects.create(catalog=self.catalog, name=slug.title(), slug=slug, **fields)

    def variable(self, collection, slug="v", **fields):
        return Variable.objects.create(
            collection=collection, name=slug, slug=slug, source_unit=_unit("mm"), unit=_unit("mm"), **fields
        )

    def suggested(self, collections, *templates):
        return [
            (s.template.id, s.variable.slug)
            for s in suggestions.suggestions(collections, self.organisation, templates=list(templates))
        ]


class MatchTests(MatchingTestCase):
    def test_a_standard_name_matches_any_collection_holding_it(self):
        rain = self.collection("rain")
        self.variable(rain, "precip", standard_name="precipitation_amount")
        self.variable(rain, "wind", standard_name="wind_from_direction")
        found = self.suggested([rain], template(Match(standard_names=("precipitation_amount",))))
        self.assertEqual(found, [("test:t", "precip")])

    def test_a_variable_without_a_standard_name_matches_no_standard_name(self):
        rain = self.collection("rain")
        self.variable(rain, "precip")
        self.assertEqual(self.suggested([rain], template(Match(standard_names=("precipitation_amount",)))), [])

    def test_its_time_statistic_and_window_must_be_among_those_matched(self):
        rain = self.collection("rain")
        self.variable(
            rain, "total", standard_name="precipitation_amount", time_statistic="sum", statistic_window="run_start"
        )
        self.variable(
            rain,
            "dekad",
            standard_name="precipitation_amount",
            time_statistic="sum",
            statistic_window="preceding_interval",
        )
        match = Match(
            standard_names=("precipitation_amount",),
            time_statistics=("sum",),
            statistic_windows=("preceding_interval",),
        )
        self.assertEqual(self.suggested([rain], template(match)), [("test:t", "dekad")])

    def test_a_cadence_and_whether_it_is_a_forecast_are_the_collections(self):
        dekadal = self.collection("dekadal", time_resolution="dekadal")
        forecast = self.collection("forecast", time_resolution="dekadal", is_forecast=True)
        daily = self.collection("daily", time_resolution="daily")
        for collection in (dekadal, forecast, daily):
            self.variable(collection, collection.slug, standard_name="precipitation_amount")
        match = Match(standard_names=("precipitation_amount",), cadences=("dekadal",), forecast=False)
        self.assertEqual(self.suggested([dekadal, forecast, daily], template(match)), [("test:t", "dekadal")])

    def test_an_inactive_variable_is_not_offered(self):
        rain = self.collection("rain")
        self.variable(rain, "precip", standard_name="precipitation_amount", is_active=False)
        self.assertEqual(self.suggested([rain], template(Match(standard_names=("precipitation_amount",)))), [])

    def test_a_template_matching_nothing_is_never_suggested(self):
        rain = self.collection("rain")
        self.variable(rain, "precip", standard_name="precipitation_amount")
        self.assertEqual(self.suggested([rain], template(None), template(Match(), id="test:empty")), [])

    def test_a_product_already_made_from_it_for_that_variable_is_not_suggested_again(self):
        rain = self.collection("rain")
        precip = self.variable(rain, "precip", standard_name="precipitation_amount")
        self.variable(rain, "snow", standard_name="precipitation_amount")
        made = template(Match(standard_names=("precipitation_amount",)))
        product = products.new_product(
            organisation=self.organisation,
            name="Made",
            slug="made",
            graph=products.read_variable(made.graph(), "load", self.organisation, precip),
            arguments={"range": RANGE},
            output_variable="precip",
        )
        product.template = made.id
        product.save()
        self.assertEqual(self.suggested([rain], made), [("test:t", "snow")])

    def test_it_says_where_to_create_the_product_with_the_variable_chosen(self):
        rain = self.collection("rain")
        precip = self.variable(rain, "precip", standard_name="precipitation_amount")
        [found] = suggestions.suggestions(
            [rain], self.organisation, templates=[template(Match(standard_names=("precipitation_amount",)))]
        )
        self.assertEqual(found.collection, rain)
        self.assertIn("template=test%3At", found.create_url)
        self.assertIn(f"variable={precip.pk}", found.create_url)
        self.assertIn("input=load", found.create_url)


class PluginCollectionTests(MatchingTestCase):
    """A plugin's template matches the collections its own feed declared, by their definition key."""

    def test_a_plugin_template_matches_its_own_feeds_collection_and_no_other(self):
        from georiva.sources.models import DataFeed, DataFeedCollectionLink

        linked = self.collection("chirps")
        other = self.collection("other")
        self.variable(linked, "precip")
        self.variable(other, "precip")
        feed = DataFeed.objects.create(name="Feed", catalog=self.catalog)
        DataFeedCollectionLink.objects.create(data_feed=feed, collection=linked, definition_key="chirps-dekadal")
        match = Match(collections=("georivasources/chirps-dekadal",))
        self.assertEqual(self.suggested([linked, other], template(match)), [("test:t", "precip")])


class CoreTemplateTests(MatchingTestCase):
    """Core's templates match on what the data is, so a pushed or harvested collection is offered them too."""

    def test_mean_over_a_range_is_offered_for_temperature_and_dekadal_rain(self):
        daily = self.collection("daily", time_resolution="daily")
        self.variable(daily, "t2m", standard_name="air_temperature")
        self.variable(
            daily,
            "rain",
            standard_name="precipitation_amount",
            time_statistic="sum",
            statistic_window="preceding_interval",
        )
        self.variable(daily, "dir", standard_name="wind_from_direction")
        self.variable(daily, "unnamed")
        mean = template_catalogue.get("core:mean-over-range")
        self.assertEqual(
            self.suggested([daily], mean), [("core:mean-over-range", "rain"), ("core:mean-over-range", "t2m")]
        )

    def test_mean_over_a_range_is_not_offered_for_a_running_total_or_a_forecast(self):
        forecast = self.collection("forecast", is_forecast=True)
        self.variable(forecast, "t2m", standard_name="air_temperature")
        analysis = self.collection("analysis")
        self.variable(
            analysis, "tp", standard_name="precipitation_amount", time_statistic="sum", statistic_window="run_start"
        )
        self.variable(
            analysis,
            "resetting",
            standard_name="precipitation_amount",
            time_statistic="sum",
            statistic_window="since_reset",
            statistic_reset_hours=6,
        )
        mean = template_catalogue.get("core:mean-over-range")
        self.assertEqual(self.suggested([forecast, analysis], mean), [])
