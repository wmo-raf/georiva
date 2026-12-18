"""Areas above or below thresholds for every new period of data that is not a forecast (ROUND 4, T1–T4).

The forecast template draws each day of each forecast run; this one draws each period of
observations or of another product's output as it arrives — a dekad's rain above a level, or an
SPI below -1.5 as drought outlines. A collection is offered the one that fits it, by whether it
is a forecast. Both size their outlines' clean-up by the input's cells.
"""

import json
from unittest import mock

import numpy as np
from django.test import SimpleTestCase

from georiva.core.models import Asset, Collection, Item, Variable
from georiva.core.storage import storage
from georiva.events.context import ensure_context
from georiva.processing import products
from georiva.processing.models import DerivedProduct, ProductOutputPublished
from georiva.processing.suggestions import suggestions
from georiva.processing.workflows.templates import template_catalogue

from .workflow_data import (
    ARRIVING,
    CHIRPS_REFERENCE,
    PublishedDekadalRainfall,
    arrive,
    reduce_over_t,
    slot_normal_graph,
    spi_fit_graph,
    unit,
)

FORECAST = "core:areas-above-or-below-thresholds"
PER_PERIOD = "core:areas-above-or-below-thresholds-per-period"
#: No clean-up, so the areas are the contours as drawn.
AS_DRAWN = {"close_km": 0, "min_area_km2": 0, "simplify_km": 0, "holes": False}


def _run_inline(**kwargs):
    from georiva.processing.tasks import run_unit_task

    if kwargs["engine_type"].startswith(DerivedProduct.ORIGIN_PREFIX):
        with ensure_context(actor="test"):
            return run_unit_task.apply(kwargs=kwargs)
    return None


class PerPeriodTestCase(PublishedDekadalRainfall):
    def setUp(self):
        super().setUp()
        Variable.objects.filter(pk=self.precip.pk).update(standard_name="precipitation_amount")
        self.precip.refresh_from_db()

    def offered(self, *collections):
        return {(s.template.id, s.variable.slug) for s in suggestions(collections, self.organisation)}

    def made_by_a_product(self, graph, slug, *, data, units="dimensionless"):
        """A collection a product writes, ``data`` its one dekad: as an SPI's output is."""
        maker = products.new_product(
            organisation=self.organisation,
            name=slug.title(),
            slug=slug,
            graph=graph,
            arguments={},
            output_variable="out",
        )
        collection = Collection.objects.create(
            catalog=self.chirps, name=slug.title(), slug=slug, derived_by=maker.engine_type, time_resolution="dekadal"
        )
        variable = Variable.objects.create(
            collection=collection, name=slug.title(), slug="out", source_unit=unit(units), unit=unit(units)
        )
        if data is not None:
            item = Item.objects.create(
                collection=collection, time=ARRIVING, bounds=[30.0, -6.0, 37.0, 0.0], width=7, height=6
            )
            self.materializer.materialize_variable(
                item=item,
                variable=variable,
                data=data,
                bounds=[30.0, -6.0, 37.0, 0.0],
                crs="EPSG:4326",
                timestamp=ARRIVING,
                checksum=f"{slug}/1",
            )
        return collection, variable


class SuggestionTests(PerPeriodTestCase):
    def test_observations_are_offered_the_per_period_template_only(self):
        found = self.offered(self.rainfall)
        self.assertIn((PER_PERIOD, "precip"), found)
        self.assertNotIn((FORECAST, "precip"), found)

    def test_a_field_another_product_writes_is_offered_it_whatever_its_name(self):
        spi, _ = self.made_by_a_product(reduce_over_t(), "spi", data=None)
        self.assertIn((PER_PERIOD, "out"), self.offered(spi))

    def test_a_fits_parameters_and_areas_are_not(self):
        fit_graph = products.read_variable(spi_fit_graph(), "load", self.organisation, self.precip)
        fit, _ = self.made_by_a_product(fit_graph, "fit", data=None)
        areas_graph = products.read_variable(
            template_catalogue.get(PER_PERIOD).graph(), "load", self.organisation, self.precip
        )
        areas, _ = self.made_by_a_product(areas_graph, "areas", data=None)
        self.assertEqual(self.offered(fit, areas), set())

    def test_vector_components_and_fractions_are_not_offered_either_template(self):
        for name in ("eastward_wind", "northward_wind", "cloud_area_fraction", "relative_humidity"):
            Variable.objects.create(
                collection=self.rainfall,
                name=name,
                slug=name,
                source_unit=unit("1"),
                unit=unit("1"),
                standard_name=name,
            )
        areas = (FORECAST, PER_PERIOD)
        offered = {slug for template, slug in self.offered(self.rainfall) if template in areas}
        self.assertEqual(offered, {"precip"})


class ArrivingPeriodTests(PerPeriodTestCase):
    def setUp(self):
        super().setUp()
        self.addCleanup(mock.patch.stopall)
        self.dispatch = mock.patch("georiva.processing.tasks.run_unit_task.delay").start()

    def published(self, variable, levels, direction="above", slug="rain-areas"):
        product = products.from_template(
            template_catalogue.get(PER_PERIOD),
            organisation=self.organisation,
            name=slug.title(),
            slug=slug,
            inputs={"load": variable},
            arguments={"levels": levels, "direction": direction, **AS_DRAWN},
            output_catalog=self.chirps,
        )
        products.publish(product)
        self.dispatch.side_effect = _run_inline
        product.refresh_from_db()
        return product

    def document(self, item):
        asset = Asset.objects.get(item=item)
        self.assertEqual(asset.format, Asset.Format.GEOJSON)
        with storage.assets.open(asset.href) as f:
            return json.loads(f.read())

    def test_each_arriving_period_of_rain_makes_its_areas(self):
        product = self.published(self.precip, [float(np.nanmedian(CHIRPS_REFERENCE["value"]))])
        arrive(self.materializer, self.rainfall, self.precip)
        product.refresh_from_db()
        (item,) = Item.objects.filter(collection=product.output_collection)
        self.assertEqual(item.time, ARRIVING)
        [feature] = self.document(item)["features"]
        self.assertEqual(feature["geometry"]["type"], "MultiPolygon")
        summary = ProductOutputPublished.objects.get(product=product).output_summary
        self.assertEqual(summary["direction"], "above")
        self.assertGreater(summary["levels"][0]["area_km2"], 0)

    def test_an_spi_below_a_level_is_drawn_as_drought_outlines(self):
        spi = np.full((6, 7), 0.5, dtype="float32")
        spi[2:5, 1:4] = -2.0
        collection, variable = self.made_by_a_product(reduce_over_t(), "spi", data=None)
        product = self.published(variable, [-1.5], direction="below", slug="drought")
        arrive(self.materializer, collection, variable, data=spi)
        product.refresh_from_db()
        (item,) = Item.objects.filter(collection=product.output_collection)
        [feature] = self.document(item)["features"]
        self.assertEqual(feature["properties"]["level"], -1.5)
        level = ProductOutputPublished.objects.get(product=product).output_summary["levels"][0]
        self.assertEqual((level["polygons"], level["min"]), (1, -2.0))


class SmoothingFromCellSizeTests(PerPeriodTestCase):
    """CHIRPS here is 1° cells (7 x 6 over 30–37 E, 6 S–0): about 111 km a side."""

    def made(self, **arguments):
        return products.from_template(
            template_catalogue.get(PER_PERIOD),
            organisation=self.organisation,
            name="Rain areas",
            slug="rain-areas",
            inputs={"load": self.precip},
            arguments={"levels": [10], **arguments},
        )

    def test_the_clean_up_is_sized_by_the_inputs_cells(self):
        self.assertAlmostEqual(products.cell_km(self.precip), 111.24, places=1)
        arguments = self.made().arguments
        self.assertEqual((arguments["close_km"], arguments["min_area_km2"], arguments["simplify_km"]), (220, 50000, 56))

    def test_a_value_given_is_kept(self):
        self.assertEqual(self.made(close_km=5, min_area_km2=1, simplify_km=0).arguments["close_km"], 5)

    def test_without_a_grid_to_tell_the_templates_values_are_kept(self):
        Item.objects.filter(collection=self.rainfall).delete()
        self.assertIsNone(products.cell_km(self.precip))
        self.assertEqual(self.made().arguments["close_km"], template_catalogue.get(PER_PERIOD).arguments["close_km"])


class NormalIsAFieldTooTests(PerPeriodTestCase):
    def test_a_calendar_normal_is_one_field(self):
        normal, _ = self.made_by_a_product(slot_normal_graph(), "normal", data=None)
        self.assertIn((PER_PERIOD, "out"), self.offered(normal))


class LookbackNotAskedTests(SimpleTestCase):
    """The per-period template reads each period on its own: When it runs does not ask how many periods
    each output reads ("Periods each output reads: 1" was asked)."""

    def test_a_workflow_reading_its_own_period_only_is_not_asked(self):
        from georiva.processing.views.forms import asks_lookback, schedule_form

        graph = template_catalogue.get(PER_PERIOD).graph()
        self.assertFalse(asks_lookback("per_arrival", graph))
        self.assertNotIn("lookback", schedule_form("per_arrival", graph)().fields)

    def test_one_totalling_over_a_window_is(self):
        from georiva.processing.views.forms import asks_lookback

        from .test_lookback_products import total_graph

        self.assertTrue(asks_lookback("per_arrival", total_graph()))
        fixed = total_graph()
        fixed["process_graph"]["total"]["arguments"]["size"] = 3
        self.assertTrue(asks_lookback("per_arrival", fixed))
