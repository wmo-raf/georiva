"""Core's climatologies as templates (#1031): the seasonal mean, anomaly, relative anomaly and trend the core
climatology recipe made, now products built from processes, with the same results on the same data."""

import numpy as np

from georiva.core import values
from georiva.core.models import Asset, Item
from georiva.processing import products
from georiva.processing.suggestions import suggestions
from georiva.processing.workflows import run
from georiva.processing.workflows.templates import template_catalogue

from .workflow_data import CLIMATOLOGY_REFERENCE, PublishedMonthlyRainfall

WHOLE = ["2001-01-01T00:00:00Z", "2007-01-01T00:00:00Z"]
LATER = ["2004-01-01T00:00:00Z", "2007-01-01T00:00:00Z"]
BASELINE = ["2001-01-01T00:00:00Z", "2004-01-01T00:00:00Z"]
#: The baseline an anomaly template suggests: 1991–2020.
NORMAL_PERIOD = ["1991-01-01T00:00:00Z", "2021-01-01T00:00:00Z"]


class ClimatologyTemplateTests(PublishedMonthlyRainfall):
    def made(self, template_id, slug, **arguments):
        product = products.from_template(
            template_catalogue.get(template_id),
            organisation=self.organisation,
            name=slug,
            slug=slug,
            inputs={"load": self.rain},
            arguments=arguments,
            output_catalog=self.climate,
        )
        products.publish(product)
        results = products.run_units(product, dispatch=False)
        self.assertEqual([r.status for r in results], ["completed"], results)
        product.refresh_from_db()
        return product

    def output(self, product):
        item = Item.objects.get(collection=product.output_collection)
        asset = Asset.objects.get(item=item)
        return item, asset

    def assertMatches(self, product, reference):
        _, asset = self.output(product)
        np.testing.assert_allclose(
            values.field(asset).data, CLIMATOLOGY_REFERENCE[reference], rtol=1e-5, atol=1e-5, equal_nan=True
        )

    def test_the_mean_of_the_whole_year_matches_the_recipes(self):
        self.assertMatches(self.made("core:mean-over-range", "annual-mean", range=WHOLE), "value_annual")

    def test_the_mean_of_a_season_matches_the_recipes(self):
        self.assertMatches(self.made("core:mean-over-range", "jja-mean", range=WHOLE, season="JJA"), "value_jja")
        self.assertMatches(self.made("core:mean-over-range", "djf-mean", range=WHOLE, season="DJF"), "value_djf")

    def test_the_anomaly_against_a_baseline_matches_the_recipes(self):
        product = self.made("core:anomaly", "mam-anomaly", range=LATER, baseline=BASELINE, season="MAM")
        self.assertMatches(product, "anomaly_mam")
        _, asset = self.output(product)
        self.assertEqual(asset.variable.source_unit.symbol, "mm")

    def test_the_relative_anomaly_matches_the_recipes(self):
        product = self.made("core:relative-anomaly", "mam-ratio", range=LATER, baseline=BASELINE, season="MAM")
        self.assertMatches(product, "relative_anomaly_mam")
        _, asset = self.output(product)
        self.assertEqual(asset.variable.source_unit.symbol, "dimensionless")

    def test_the_trend_matches_the_recipes(self):
        self.assertMatches(self.made("core:linear-trend", "annual-trend", range=WHOLE), "trend_annual")
        self.assertMatches(self.made("core:linear-trend", "son-trend", range=WHOLE, season="SON"), "trend_son")

    def test_the_output_is_dated_at_the_ranges_start_as_the_recipes_was(self):
        item, _ = self.output(self.made("core:anomaly", "anomaly", range=LATER, baseline=BASELINE))
        self.assertEqual(item.time.isoformat(), "2004-01-01T00:00:00+00:00")

    def test_an_anomaly_reads_its_one_dataset_over_the_range_and_the_baseline(self):
        product = products.from_template(
            template_catalogue.get("core:anomaly"),
            organisation=self.organisation,
            name="Anomaly",
            slug="anomaly",
            inputs={"load": self.rain},
            arguments={"range": LATER},
        )
        loads = run.load_nodes(product.graph, product.arguments)
        self.assertEqual(
            {node: (a["id"], a["bands"], a["units"], a["temporal_extent"]) for node, a in loads.items()},
            {
                "load": ("climate/rain-monthly", ["rain"], "mm", LATER),
                "baseline_load": ("climate/rain-monthly", ["rain"], "mm", NORMAL_PERIOD),
            },
        )

    def test_monthly_rainfall_is_offered_each_climatology_once(self):
        offered = [(s.template.id, s.input.node) for s in suggestions([self.monthly], self.organisation)]
        self.assertEqual(
            sorted(offered),
            [
                ("core:anomaly", "load"),
                ("core:areas-above-or-below-thresholds-per-period", "load"),
                ("core:linear-trend", "load"),
                ("core:mean-over-range", "load"),
                ("core:relative-anomaly", "load"),
            ],
        )
