"""SPI-3 as two products: the distribution fitted once over a calibration period, and each arriving
month's index from it (ADR 0066 §9, §17; #1028).

``kenya`` publishes monthly rainfall from 2001 to July 2011. A ``fixed`` product fits,
for June and July, the distribution of each place's 3-month totals over 2001–2010:
one Item per month of the year, holding three fields (``alpha``, ``beta``,
``prob_zero``), each a Variable of its own. A ``per_arrival`` product reads three
months of rain and those parameters, and gives each month its SPI-3.
"""

import warnings
from datetime import UTC, datetime
from unittest import mock

import numpy as np
import xarray as xr
from bs4 import BeautifulSoup
from django.core.exceptions import ValidationError

from georiva.core import values
from georiva.core.models import Asset, Item, Variable
from georiva.processing import products
from georiva.processing.models import DerivationLink, DerivationRun, DerivedProduct
from georiva.processing.products import queue_every_missed
from georiva.processing.tasks import catch_up_product
from georiva.processing.testing import (
    CALIBRATION,
    JULY,
    JUNE,
    MONTHS,
    PublishedLongMonthlyRainfall,
    run_units_inline,
    xclim_spi,
)
from georiva.processing.workflows.climate import xclim_stats

from .plugin_with_spi_templates.product_templates import FIT, SPI
from .workflow_data import spi_fit_graph, spi_graph

SPI_BANDS = ("alpha", "beta", "prob_zero")


class SpiTestCase(PublishedLongMonthlyRainfall):
    def setUp(self):
        super().setUp()
        run_units_inline(self)
        self.fit = products.new_product(
            organisation=self.organisation,
            name="SPI-3 fit",
            slug="spi-3-fit",
            graph=spi_fit_graph(),
            arguments={"range": CALIBRATION, "slot": [JUNE, JULY], "lookback": 3},
            variants={"slot": products.VARIANT_ITEMS},
            output_variable="spi-fit",
        )

    def spi_product(self):
        graph = spi_graph()
        for node in ("alpha", "beta", "prob_zero"):
            graph = products.read_product(graph, node, self.organisation, self.fit)
        return products.new_product(
            organisation=self.organisation,
            name="SPI-3",
            slug="spi-3",
            graph=graph,
            arguments={"lookback": 3},
            run_mode=DerivedProduct.RunMode.PER_ARRIVAL,
            output_variable="spi",
        )

    def fitted(self, slot, band):
        item = Item.objects.get(collection__slug="spi-3-fit", **{"properties__georiva:slot": slot})
        return values.field(Asset.objects.get(item=item, variable__slug=band)).data


class FitTests(SpiTestCase):
    def test_each_slot_is_an_item_holding_the_three_parameters_each_a_variable(self):
        products.start(self.fit)
        item = Item.objects.get(collection__slug="spi-3-fit", **{"properties__georiva:slot": JULY})
        self.assertEqual(item.properties["georiva:baseline"], [2001, 2010])
        held = {a.variable.slug: a.variable.unit.symbol for a in Asset.objects.filter(item=item)}
        self.assertEqual(held, {"alpha": "dimensionless", "beta": "mm", "prob_zero": "dimensionless"})

    def test_the_fit_is_what_xclim_fits(self):
        standardized_index_fit_params = xclim_stats().standardized_index_fit_params
        products.start(self.fit)
        calibration = self.data[:120].astype("float64")
        pr = xr.DataArray(calibration, dims=("time", "y", "x"), coords={"time": MONTHS[:120]}, attrs={"units": "mm"})
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            expected = standardized_index_fit_params(
                pr, freq=None, window=3, dist="gamma", method="ML", zero_inflated=True, fitkwargs={"floc": 0}
            ).sel(month=7)
        # xclim fits 3-month means, GeoRiva 3-month totals: the same shape, the scale three times.
        np.testing.assert_allclose(self.fitted(JULY, "alpha"), expected.sel(dparams="a"), rtol=1e-4)
        np.testing.assert_allclose(self.fitted(JULY, "beta"), expected.sel(dparams="scale") * 3, rtol=1e-4)
        np.testing.assert_allclose(
            self.fitted(JULY, "prob_zero"), expected.number_of_zeros / expected.number_of_notnull, rtol=1e-6
        )

    def test_a_reader_of_a_band_reads_it_in_its_unit_before_the_fit_first_runs(self):
        graph = spi_graph()
        for node, units in (("alpha", "dimensionless"), ("beta", "mm"), ("prob_zero", "dimensionless")):
            graph = products.read_product(graph, node, self.organisation, self.fit)
            arguments = graph["process_graph"][node]["arguments"]
            self.assertEqual(
                (arguments["id"], arguments["bands"], arguments["units"]), ("climate/spi-3-fit", [node], units)
            )


class OutputStyleTests(SpiTestCase):
    """An output Variable starts drawable: no grey 0–1 ramp (ADR 0066 §14)."""

    def test_spi_is_drawn_dry_to_wet_over_plus_and_minus_three(self):
        products.start(self.fit)
        spi = self.spi_product()
        products.start(spi)
        variable = Variable.objects.get(collection__slug="spi-3", slug="spi")
        self.assertEqual((variable.value_min, variable.value_max), (-3.0, 3.0))
        stops = variable.default_style.stops
        self.assertEqual([s["value"] for s in stops], [-3.0, -2.0, -1.0, 0.0, 1.0, 2.0, 3.0])
        self.assertEqual(stops[0]["color"], "#7f2704")
        self.assertEqual(stops[-1]["color"], "#2166ac")

    def test_the_fits_parameters_are_drawn_over_the_values_first_fitted(self):
        products.start(self.fit)
        alpha = Variable.objects.get(collection__slug="spi-3-fit", slug="alpha")
        fitted = np.concatenate([self.fitted(JUNE, "alpha").ravel(), self.fitted(JULY, "alpha").ravel()])
        self.assertLess(alpha.value_min, alpha.value_max)
        self.assertLessEqual(alpha.value_max, float(np.nanmax(fitted)) * 1.1)
        self.assertGreaterEqual(alpha.value_min, float(np.nanmin(fitted)) * 0.9)
        self.assertEqual(len(alpha.default_style.stops), 5)
        share = Variable.objects.get(collection__slug="spi-3-fit", slug="prob_zero")
        self.assertEqual((share.value_min, share.value_max), (0.0, 1.0))

    def test_a_templates_styles_come_before_the_process(self):
        from georiva.processing.products import display

        product = self.spi_product()
        self.assertEqual(display.hint(product)["stops"][0], [-3.0, "#7f2704"])
        styles = {"styles": {"": {"stops": [[-2, "#000000"], [2, "#ffffff"]]}}}
        template = mock.Mock(display=styles)
        product.template = "test:styled"
        with mock.patch("georiva.processing.workflows.templates.template_catalogue.get", return_value=template):
            self.assertEqual(display.hint(product), {"stops": [[-2, "#000000"], [2, "#ffffff"]]})

    def test_a_field_with_no_hint_takes_its_range_from_the_first_written(self):
        from georiva.processing.products import display

        self.assertEqual(display.first_range(np.array([[np.nan, 0.0], [5.0, 10.0]])), (0.2, 9.8))
        self.assertIsNone(display.first_range(np.array([np.nan])))

    def test_a_first_range_is_as_fine_as_the_values_are_spread_however_far_from_zero(self):
        from georiva.processing.products import display

        # Each field's 2nd and 98th percentiles are the two values it holds.
        for low, high, expected in (
            (1004.0, 1021.0, (1004.0, 1021.0)),
            (296.0, 303.0, (296.0, 303.0)),
            (285.23, 303.04, (285.0, 304.0)),
            (-1021.4, -1004.2, (-1022.0, -1004.0)),
            (0.00123, 0.00456, (0.0012, 0.0046)),
            (12340.0, 56780.0, (12000.0, 57000.0)),
        ):
            with self.subTest(low=low, high=high):
                self.assertEqual(display.first_range(np.array([low] * 50 + [high] * 50)), expected)

    def test_one_value_everywhere_has_a_range_about_it(self):
        from georiva.processing.products import display

        for value in (1013.0, -3.0, 0.0):
            low, high = display.first_range(np.full(10, value))
            self.assertTrue(low < value < high, (low, value, high))


class SpiPreviewTests(SpiTestCase):
    """A preview of the output is drawn as the output is once published: SPI dry to wet over ±3, not over
    whatever its values span (ADR 0066 §14, §25)."""

    def setUp(self):
        super().setUp()
        from .test_product_previews import use_previews_bucket

        use_previews_bucket(self)
        products.start(self.fit)
        self.spi = self.spi_product()
        self.unit = products.units(self.spi)[-1]

    def preview(self, step=None):
        from .test_product_previews import made

        return made(self.spi, self.unit, step)

    def test_the_index_is_previewed_dry_to_wet_over_plus_and_minus_three(self):
        found = self.preview()

        self.assertEqual(found.state, "done", found.facts)
        self.assertEqual(found.facts["drawn"], [-3.0, 3.0])
        self.assertEqual(found.facts["ramp"][0], [0.0, "#7f2704"])
        self.assertEqual(found.facts["ramp"][3], [0.5, "#f7f7f7"])
        self.assertEqual(found.facts["ramp"][-1], [1.0, "#2166ac"])

    def test_a_step_before_the_output_is_drawn_over_its_own_values(self):
        found = self.preview(step="total")

        self.assertEqual(found.state, "done", found.facts)
        self.assertEqual(found.facts["drawn"], [found.facts["min"], found.facts["max"]])
        self.assertEqual(found.facts["ramp"][0], [0.0, "#440154"])


class LookbackTests(SpiTestCase):
    def test_the_index_totals_over_the_window_its_fit_was_fitted_to(self):
        spi = self.spi_product()
        products.validate(spi)
        spi.arguments = {"lookback": 2}
        with self.assertRaisesMessage(ValidationError, "SPI-3 fit is made from totals over 3 periods"):
            products.validate(spi)


class SpiProductTests(SpiTestCase):
    def setUp(self):
        super().setUp()
        products.start(self.fit)
        self.spi = self.spi_product()
        products.validate(self.spi)
        products.start(self.spi)

    def index(self, moment):
        item = Item.objects.get(collection__slug="spi-3", time=moment)
        return values.field(Asset.objects.get(item=item)).data

    def test_each_month_matches_xclim_computed_directly(self):
        expected = xclim_spi(self.data)
        for moment in ("2011-06-01", "2011-07-01", "2005-07-01"):
            wanted = expected.sel(time=moment).values
            # Where it never rains, xclim gives the top of the scale; GeoRiva gives no index.
            wanted[0, 0] = np.nan
            when = datetime.fromisoformat(moment).replace(tzinfo=UTC)
            np.testing.assert_allclose(self.index(when), wanted, rtol=1e-4, atol=1e-4, equal_nan=True)

    def test_a_month_with_no_fit_of_its_own_is_not_made(self):
        self.assertFalse(Item.objects.filter(collection__slug="spi-3", time=datetime(2011, 5, 1, tzinfo=UTC)).exists())

    def test_the_index_is_made_from_three_months_and_its_months_fit(self):
        item = Item.objects.get(collection__slug="spi-3", time=datetime(2011, 7, 1, tzinfo=UTC))
        sources = DerivationLink.objects.filter(derived_item=item).values_list(
            "source_item__collection__slug", "source_item__time"
        )
        july = datetime(2001, 7, 1, tzinfo=UTC)
        self.assertEqual(
            set(sources),
            {
                ("rain-monthly", datetime(2011, 5, 1, tzinfo=UTC)),
                ("rain-monthly", datetime(2011, 6, 1, tzinfo=UTC)),
                ("rain-monthly", datetime(2011, 7, 1, tzinfo=UTC)),
                ("spi-3-fit", july),
            },
        )
        self.assertEqual(Asset.objects.get(item=item).variable.unit.symbol, "dimensionless")


class ChangedFitTestCase(SpiTestCase):
    """A fit given another lookback than its index has: the index waits for the same one, and what it made
    stands (#1078). Its tests are in three classes, as each fits and indexes anew, about 25 s in CI, and a class
    is what the parallel runner hands to one worker."""

    def setUp(self):
        super().setUp()
        catching_up = mock.patch.object(
            catch_up_product, "delay", side_effect=lambda pk: catch_up_product.apply(args=[pk])
        )
        catching_up.start()
        self.addCleanup(catching_up.stop)
        products.start(self.fit)
        self.spi = self.spi_product()
        products.start(self.spi)
        self.fit.refresh_from_db()
        self.spi.refresh_from_db()
        self.before = self.july()

    def july(self):
        item = Item.objects.get(collection__slug="spi-3", time=datetime(2011, 7, 1, tzinfo=UTC))
        return values.field(Asset.objects.get(item=item)).data

    def start(self, product):
        """Publish and run ``product``, and all that its outputs set in motion."""
        with self.captureOnCommitCallbacks(execute=True):
            planned = products.start(product)
        product.refresh_from_db()
        return planned

    def refit(self, lookback):
        products.edit(self.fit, arguments={**products.edited(self.fit).arguments, "lookback": lookback})

    def publish_fit(self, lookback):
        """Publish the fit with ``lookback``, running nothing of it."""
        self.refit(lookback)
        with self.captureOnCommitCallbacks(execute=True):
            products.publish(self.fit)
        self.fit.refresh_from_db()


class ChangedFitTests(ChangedFitTestCase):
    """What waits, and what is said of it."""

    def test_publishing_the_fit_says_which_products_will_wait(self):
        self.assertEqual(products.plan(self.fit).held, [])
        self.refit(6)

        (said,) = products.plan(self.fit).held

        self.assertIn("SPI-3 reads 3 periods of its data", said)
        self.assertIn("SPI-3 fit is made from totals over 6 periods", said)

    def test_a_reader_of_another_lookback_is_not_made_again_and_keeps_its_outputs(self):
        self.refit(6)
        self.start(self.fit)

        np.testing.assert_array_equal(self.july(), self.before)
        self.assertIn("SPI-3 fit is made from totals over 6 periods", products.held_back(self.spi))
        with self.assertRaisesMessage(ValueError, "give both one lookback"):
            products.run_units(self.spi)
        self.assertIsNone(products.product_units(self.spi.engine_type))

    def test_its_page_and_the_fits_publish_page_say_so(self):
        from django.contrib.auth import get_user_model
        from django.urls import reverse

        from georiva.organisations.testing import dial_org

        dial_org(self.client, "kenya")
        self.client.force_login(get_user_model().objects.create_superuser("admin", "admin@test.com", "pw"))
        self.refit(6)

        self.assertContains(
            self.client.get(reverse("products_publish", args=[self.fit.pk])), "SPI-3 reads 3 periods of its data"
        )
        self.start(self.fit)
        self.assertContains(
            self.client.get(reverse("products_page", args=[self.spi.pk])), "is made from totals over 6 periods"
        )


class ChangedFitRunAgainTests(ChangedFitTestCase):
    """The index runs again once both have one lookback."""

    def test_the_reader_runs_again_once_given_the_same_lookback(self):
        self.refit(6)
        self.start(self.fit)
        products.edit(self.spi, arguments={"lookback": 6})
        self.start(self.spi)

        self.assertEqual(products.held_back(self.spi), "")
        self.assertFalse(np.array_equal(self.july(), self.before, equal_nan=True))

    def test_the_reader_runs_again_once_the_fit_has_its_lookback_back(self):
        self.refit(6)
        self.start(self.fit)
        self.refit(3)
        with mock.patch("georiva.processing.products.unit_list.run_units", wraps=products.run_units) as run:
            self.start(self.fit)

        self.assertIn(self.spi, [call.args[0] for call in run.call_args_list])
        np.testing.assert_allclose(self.july(), self.before, rtol=1e-6, equal_nan=True)


class ChangedFitCatchUpTests(ChangedFitTestCase):
    """Publishing the fit alone: what the index missed while it waited is made, and nothing else."""

    def test_an_output_deleted_while_it_waited_is_made_again_once_the_fit_has_its_lookback_back(self):
        self.publish_fit(6)
        found = Item.objects.filter(collection__slug="spi-3").latest("time")
        moment = found.time
        found.delete()

        self.publish_fit(3)

        self.assertTrue(Item.objects.filter(collection__slug="spi-3", time=moment).exists())

    def test_only_a_product_that_waits_no_longer_is_caught_up(self):
        with mock.patch.object(catch_up_product, "delay") as delay:
            self.publish_fit(6)
            self.publish_fit(4)
            delay.assert_not_called()
            self.publish_fit(3)
        delay.assert_called_once_with(self.spi.pk)

    def test_a_sweep_says_nothing_of_a_unit_that_was_never_queued_while_it_waits(self):
        self.publish_fit(6)
        DerivationRun.objects.filter(engine_type=self.spi.engine_type).first().delete()

        with self.assertNoLogs("georiva.processing.products", "WARNING"):
            self.assertEqual(queue_every_missed(), 0)


class TemplateTests(SpiTestCase):
    """The fit and the index as templates, the index needing the fit (#1028)."""

    def setUp(self):
        super().setUp()
        from django.test import override_settings

        from georiva.processing.workflows.templates import TemplateCatalogue

        with override_settings(GEORIVA_PLUGIN_NAMES=["georiva.processing.tests.plugin_with_spi_templates"]):
            self.catalogue = TemplateCatalogue()
            self.catalogue.all()
        for where in ("georiva.processing.views.wizard", "georiva.processing.workflows.templates"):
            patched = mock.patch(f"{where}.template_catalogue", self.catalogue)
            patched.start()
            self.addCleanup(patched.stop)
        self.template_fit = products.from_template(
            self.catalogue.get(FIT),
            organisation=self.organisation,
            name="SPI-3 fit (template)",
            slug="spi-3-fit-t",
            inputs={"load": self.rain},
        )

    def wired(self, product):
        nodes = product.graph["process_graph"]
        return {node: (nodes[node]["arguments"]["id"], nodes[node]["arguments"]["bands"]) for node in SPI_BANDS}

    def test_accepting_the_index_reads_each_band_of_the_fit_it_is_given(self):
        index = products.from_template(
            self.catalogue.get(SPI),
            organisation=self.organisation,
            name="SPI-3 (template)",
            slug="spi-3-t",
            inputs={"value": self.rain, "alpha": self.template_fit},
        )
        self.assertEqual(self.wired(index), {band: ("climate/spi-3-fit-t", [band]) for band in SPI_BANDS})
        products.validate(index)

    def test_the_wizard_asks_for_the_fit_once_and_wires_all_three(self):
        from bs4 import BeautifulSoup
        from django.contrib.auth import get_user_model
        from django.urls import reverse

        from georiva.organisations.testing import dial_org

        dial_org(self.client, "kenya")
        self.client.force_login(get_user_model().objects.create_superuser("admin", "admin@test.com", "pw"))

        def url(step):
            return reverse("products_wizard", args=[step])

        self.client.post(reverse("products_new"), {"template": SPI})
        chosen = {"value": self.rain.pk, "alpha": f"product:{self.template_fit.pk}"}
        self.assertRedirects(self.client.post(url("inputs"), chosen), url("steps"))
        self.assertEqual(self.client.get(url("steps")).status_code, 200)
        self.client.post(url("steps"))
        schedule = self.client.get(url("schedule"))
        self.assertContains(schedule, 'name="lookback" value="3"')
        self.client.post(url("schedule"), {"lookback": "3"})
        self.client.post(url("outputs"), {"name": "SPI-3 (wizard)", "slug": "spi-3-w", "catalog": self.climate.pk})
        facts = BeautifulSoup(self.client.get(url("publish")).content, "html.parser").select_one(".gr-product-facts")
        self.assertEqual(facts.get_text(" ").count(self.template_fit.name), 1, facts.get_text(" "))
        self.client.post(url("publish"), {"action": "draft"})
        made = DerivedProduct.objects.get(slug="spi-3-w")
        self.assertEqual(made.arguments["lookback"], 3)
        self.assertEqual(len(products.inputs(made)), 4)
        self.assertEqual(len(products.distinct_inputs(products.inputs(made))), 2)
        self.assertEqual(self.wired(made), {band: ("climate/spi-3-fit-t", [band]) for band in SPI_BANDS})

    def fit_steps_page(self):
        from bs4 import BeautifulSoup
        from django.contrib.auth import get_user_model
        from django.urls import reverse

        from georiva.organisations.testing import dial_org

        dial_org(self.client, "kenya")
        self.client.force_login(get_user_model().objects.create_superuser("admin", "admin@test.com", "pw"))
        response = self.client.get(reverse("products_settings_step", args=[self.template_fit.pk, "steps"]))
        self.assertEqual(response.status_code, 200)
        return BeautifulSoup(response.content, "html.parser")

    def test_the_fit_offers_only_the_slots_of_its_inputs_cadence(self):
        headings = {g.get("label") for g in self.fit_steps_page().select("optgroup")}
        self.assertIn("Months", headings)
        self.assertNotIn("Dekads", headings)
        self.assertNotIn("Pentads", headings)

    def test_the_index_step_cards_name_the_fits_fields_in_words(self):
        from django.urls import reverse

        index = products.from_template(
            self.catalogue.get(SPI),
            organisation=self.organisation,
            name="SPI-3 (template)",
            slug="spi-3-t",
            inputs={"value": self.rain, "alpha": self.template_fit},
        )
        self.fit_steps_page()  # signs in
        soup = BeautifulSoup(self.client.get(reverse("products_workflow", args=[index.pk])).content, "html.parser")
        shown = " ".join(card.get_text(" ", strip=True) for card in soup.select(".gr-product-step"))
        self.assertIn("Shape of the distribution", shown)
        self.assertIn("Share of dry totals", shown)
        self.assertNotIn("Variable alpha", shown)
        self.assertNotIn("prob_zero", shown)

    def test_the_fit_method_is_offered_in_words(self):
        offered = [o.get_text(strip=True) for o in self.fit_steps_page().select('select[name$="method"] option')]
        self.assertEqual(offered, ["Maximum likelihood", "Thom's approximation (quicker)"])
