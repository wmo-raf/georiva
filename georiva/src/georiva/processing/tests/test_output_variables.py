"""What a product's output Variable says of itself when first made (#1039): its name, its time statistic and
how it is drawn — from its workflow, over what its template declares.

A calendar normal of dekadal totals is a dekadal total; an anomaly of monthly totals is a departure of monthly
totals, drawn on a ramp diverging from zero; the areas of a forecast day's total are named for what they are.
"""

from unittest import mock

import numpy as np
from bs4 import BeautifulSoup
from django.test import SimpleTestCase
from django.urls import reverse

from georiva.core.models import Item, Variable
from georiva.core.time_statistic import INSTANT, Declared
from georiva.ingestion.models import RunIngestion
from georiva.processing import products
from georiva.processing.products import display
from georiva.processing.workflows.templates import template_catalogue

from .test_products_admin import AdminTestCase
from .test_slot_products import SlotProductTestCase
from .test_threshold_products import ThresholdProductTestCase
from .workflow_data import PublishedMonthlyRainfall, spi_graph

SUM_OVER_INTERVAL = Declared("sum", "preceding_interval")
LATER = ["2004-01-01T00:00:00Z", "2007-01-01T00:00:00Z"]
BASELINE = ["2001-01-01T00:00:00Z", "2004-01-01T00:00:00Z"]


def declared(variable) -> Declared:
    return Declared(variable.time_statistic, variable.statistic_window)


class ClimatologyOutputTests(PublishedMonthlyRainfall):
    def made(self, template_id, **arguments):
        product = products.from_template(
            template_catalogue.get(template_id),
            organisation=self.organisation,
            name=template_id,
            slug=template_id.split(":")[1],
            inputs={"load": self.rain},
            arguments=arguments,
            output_catalog=self.climate,
        )
        products.publish(product)
        results = products.run_units(product, dispatch=False)
        self.assertEqual([r.status for r in results], ["completed"], results)
        product.refresh_from_db()
        return Variable.objects.get(collection=product.output_collection)

    def test_a_mean_of_monthly_totals_is_a_monthly_total(self):
        self.assertEqual(declared(self.made("core:mean-over-range", range=LATER)), SUM_OVER_INTERVAL)

    def test_an_anomaly_of_monthly_totals_is_their_departure_drawn_diverging_from_zero(self):
        variable = self.made("core:anomaly", range=LATER, baseline=BASELINE)

        self.assertEqual(declared(variable), SUM_OVER_INTERVAL)
        self.assertEqual(variable.scale_type, Variable.ScaleType.DIVERGING)
        stops = variable.default_style.stops
        low, high = stops[0]["value"], stops[-1]["value"]
        self.assertLess(low, 0)
        self.assertAlmostEqual(low, -high)

    def test_a_relative_anomaly_is_a_ratio_not_a_total(self):
        variable = self.made("core:relative-anomaly", range=LATER, baseline=BASELINE)

        self.assertEqual(declared(variable), INSTANT)

    def test_a_rain_anomaly_is_drawn_drier_to_wetter(self):
        from georiva.processing.workflows.climate import DRY_TO_WET

        variable = self.made("core:anomaly", range=LATER, baseline=BASELINE)

        self.assertEqual(variable.default_style.stops[0]["color"].lower(), DRY_TO_WET[0])

    def test_a_trend_is_a_slope_not_a_total(self):
        variable = self.made("core:linear-trend", range=["2001-01-01T00:00:00Z", "2007-01-01T00:00:00Z"])

        self.assertEqual(declared(variable), INSTANT)
        self.assertEqual(variable.scale_type, Variable.ScaleType.DIVERGING)


class CalendarNormalOutputTests(SlotProductTestCase):
    def test_a_normal_of_dekadal_totals_is_a_dekadal_total(self):
        products.publish(self.product)
        products.run_units(self.product, dispatch=False)
        self.product.refresh_from_db()

        self.assertEqual(declared(Variable.objects.get(collection=self.product.output_collection)), SUM_OVER_INTERVAL)

    def test_a_published_normal_is_recorded_over_its_baseline(self):
        from georiva.processing.models import ProductOutputPublished

        products.publish(self.product)
        products.run_units(self.product, dispatch=False)

        event = ProductOutputPublished.objects.filter(product=self.product).first()
        slot, baseline = Item.objects.get(pk=event.produced_item_id).calendar_slot
        self.assertEqual(event.item_baseline, baseline)
        self.assertTrue(event.item_time_label.endswith(f", {baseline[0]}–{baseline[1]}"))


class ThresholdAreasOutputTests(ThresholdProductTestCase):
    def test_the_areas_are_named_for_what_they_are_and_are_of_a_days_total(self):
        self.run.close(RunIngestion.Closer.MANUAL)
        self.start()

        variable = Variable.objects.get(collection=self.product.output_collection)
        self.assertEqual(variable.slug, "areas")
        self.assertEqual(variable.name, "Areas above or below thresholds")
        self.assertEqual(declared(variable), SUM_OVER_INTERVAL)

    def test_a_running_total_undone_is_over_each_interval(self):
        self.product.arguments["statistic"] = "max"
        self.assertEqual(products.output_statistic(self.product), Declared("max", "preceding_interval"))


class ThresholdAreasPageTests(AdminTestCase, ThresholdProductTestCase):
    start = ThresholdProductTestCase.start

    def test_the_collection_page_says_the_product_makes_it_and_no_range(self):
        self.run.close(RunIngestion.Closer.MANUAL)
        self.start()

        response = self.client.get(reverse("collection_items_list", args=[self.product.output_collection.pk]))
        self.assertEqual(response.status_code, 200)
        row = BeautifulSoup(response.content, "html.parser").select_one(".ci-variables-table tbody tr")
        cells = [cell.get_text(" ", strip=True) for cell in row.select("td")]
        self.assertNotIn("Passthrough", cells[1])
        self.assertIn("Heavy rain areas", cells[1])
        self.assertEqual(cells[3], "—")


class StatisticRuleTests(SimpleTestCase):
    def product(self, graph, template=""):
        return mock.Mock(graph=graph, arguments={}, template=template, organisation=None)

    def test_an_index_is_a_value_at_its_time(self):
        self.assertEqual(products.output_statistic(self.product(spi_graph())), INSTANT)

    def test_a_template_declares_its_outputs_statistic_and_name(self):
        template = mock.Mock(display={"statistic": ["mean", "preceding_interval"], "name": "Typical rain"})
        with mock.patch.object(template_catalogue, "get", return_value=template):
            product = self.product(spi_graph(), template="plugin:typical")
            self.assertEqual(products.output_statistic(product), Declared("mean", "preceding_interval"))
            self.assertEqual(products.output_name(product), "Typical rain")

    def test_without_a_name_declared_the_output_is_named_by_its_collection(self):
        self.assertIsNone(products.output_name(self.product(spi_graph())))


def areas_graph():
    """A forecast day's statistic, as areas: no dataset needs reading to follow its statistic."""
    return {
        "process_graph": {
            "load": {"process_id": "load_collection", "arguments": {"id": "x/y"}},
            "window": {
                "process_id": "window_statistic",
                "arguments": {"data": {"from_node": "load"}, "statistic": {"from_parameter": "statistic"}},
            },
            "areas": {"process_id": "contour_areas", "arguments": {"data": {"from_node": "window"}}, "result": True},
        }
    }


def reduced(reducer, graph_reducer=True):
    """A load reduced over time by ``reducer``: a ``reduce_dimension`` callback, or ``aggregate_period``'s name."""
    if graph_reducer:
        step = {
            "process_id": "reduce_dimension",
            "arguments": {
                "data": {"from_node": "load"},
                "dimension": "t",
                "reducer": {
                    "process_graph": {
                        reducer: {
                            "process_id": reducer,
                            "arguments": {"data": {"from_parameter": "data"}},
                            "result": True,
                        }
                    }
                },
            },
            "result": True,
        }
    else:
        step = {
            "process_id": "aggregate_period",
            "arguments": {"data": {"from_node": "load"}, "period": "year", "reducer": reducer},
            "result": True,
        }
    return {"process_graph": {"load": {"process_id": "load_collection", "arguments": {"id": "x/y"}}, "step": step}}


class RatioAndReducerStatisticTests(SimpleTestCase):
    def product(self, graph, **arguments):
        return mock.Mock(graph=graph, arguments=arguments, template="", organisation=None)

    def test_a_result_without_a_unit_is_a_value_at_its_time(self):
        product = self.product(areas_graph(), statistic="sum")
        self.assertEqual(products.output_statistic(product), SUM_OVER_INTERVAL)
        self.assertEqual(products.output_statistic(product, units="dimensionless"), INSTANT)

    def test_a_reduction_of_values_at_their_time_is_its_reducers_statistic(self):
        with mock.patch("georiva.processing.products.create._load_statistic", return_value=INSTANT):
            self.assertEqual(
                products.output_statistic(self.product(reduced("max"))), Declared("max", "preceding_interval")
            )
            self.assertEqual(
                products.output_statistic(self.product(reduced("mean", graph_reducer=False))),
                Declared("mean", "preceding_interval"),
            )

    def test_a_reduction_of_a_statistic_keeps_it(self):
        with mock.patch("georiva.processing.products.create._load_statistic", return_value=SUM_OVER_INTERVAL):
            self.assertEqual(products.output_statistic(self.product(reduced("max"))), SUM_OVER_INTERVAL)
            self.assertEqual(
                products.output_statistic(self.product(reduced("sum", graph_reducer=False))), SUM_OVER_INTERVAL
            )


class AmountsRampTests(SimpleTestCase):
    def hint(self, statistic):
        product = mock.Mock(template="core:anomaly", graph={"process_graph": {}})
        with mock.patch("georiva.processing.products.create.output_statistic", return_value=statistic):
            return display.hint(product)

    def test_an_anomaly_of_an_amount_is_drawn_drier_to_wetter_anything_else_less_to_more(self):
        from georiva.processing.workflows.climate import DIVERGING, DRY_TO_WET

        self.assertEqual(self.hint(SUM_OVER_INTERVAL), {"diverging": DRY_TO_WET})
        self.assertEqual(self.hint(Declared("mean", "preceding_interval")), {"diverging": DIVERGING})


class DivergingHintTests(SimpleTestCase):
    def test_colours_diverging_are_laid_evenly_about_zero_over_the_widest_side(self):
        drawn = display.stops({"diverging": ["#0000ff", "#ffffff", "#ff0000"]}, np.linspace(-2.0, 10.0, 100))
        self.assertEqual([value for value, _ in drawn], [-10.0, 0.0, 10.0])

    def test_a_calendar_anomaly_is_drawn_diverging(self):
        product = mock.Mock(template="", graph={"process_graph": {"a": {"process_id": "slot_anomaly", "result": True}}})
        self.assertIn("diverging", display.hint(product))


class CalendarSlotTimeTests(SimpleTestCase):
    def test_a_normal_is_shown_as_its_slot_over_its_baseline_not_its_storage_date(self):
        from datetime import UTC, datetime

        item = Item(
            time=datetime(1991, 12, 1, tzinfo=UTC),
            properties={"georiva:slot": {"resolution": "month", "index": 12}, "georiva:baseline": [1991, 2020]},
        )
        self.assertEqual(item.time_label, "December, 1991–2020")
        self.assertEqual(item.display_time("monthly"), "December, 1991–2020")
        self.assertEqual(item.display_time_utc(), "December, 1991–2020")

    def test_any_other_item_is_shown_at_its_time(self):
        from datetime import UTC, datetime

        item = Item(time=datetime(2026, 3, 1, 6, tzinfo=UTC), properties={})
        self.assertEqual(item.time_label, "2026-03-01 06:00 UTC")

    def test_a_published_normal_says_its_slot_over_its_baseline_not_its_storage_date(self):
        from datetime import UTC, datetime

        from georiva.processing.models import ProductOutputPublished

        normal = ProductOutputPublished(
            unit_key={"slot": {"resolution": "month", "index": 12}},
            item_baseline=[1991, 2020],
            item_time=datetime(1991, 12, 1, tzinfo=UTC),
        )
        self.assertEqual(normal.item_time_label, "December, 1991–2020")
        other = ProductOutputPublished(unit_key={}, item_time=datetime(2026, 3, 1, tzinfo=UTC))
        self.assertEqual(other.item_time_label, "2026-03-01")
