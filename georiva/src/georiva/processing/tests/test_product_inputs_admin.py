"""A product's inputs and its steps' values, saved in the wizard and on Settings (#1078, bugs 28 to 33): a page
saved as it is shown changes nothing, and another dataset or product chosen is what the product then reads."""

from unittest import mock

from django.test import SimpleTestCase
from django.urls import reverse

from georiva.core.models import Catalog, Collection, Variable
from georiva.organisations.testing import dial_org, make_organisation
from georiva.processing import products
from georiva.processing.models import DerivationRun, DerivedProduct
from georiva.processing.workflows import run as workflow
from georiva.processing.workflows.processes import Group, ProcessRegistry, process
from georiva.processing.workflows.templates import template_catalogue

from .plugin_with_climate_templates.product_templates import ANOMALY
from .test_products_admin import MEAN, AdminTestCase
from .test_template_dependencies import WizardTestCase
from .test_threshold_admin import TEMPLATE, ThresholdAdminTestCase
from .workflow_data import BASELINE_RANGE, RANGE, arrive, publish_daily, publish_forecast_run, reduce_over_t

AREAS_PER_PERIOD = "core:areas-above-or-below-thresholds-per-period"


def step_url(step):
    return reverse("products_wizard", args=[step])


def settings_url(product, step):
    return reverse("products_settings_step", args=[product.pk, step])


def as_shown(soup, **changes) -> dict:
    """What a browser posts from the page's form as it is shown, with ``changes``."""
    form = soup.select_one("form.gr-product-builder") or soup.select_one(".gr-settings-tab form")
    posted = {}
    for field in form.select("input[name]"):
        if field.get("type") == "checkbox" and not field.has_attr("checked"):
            continue
        posted[field["name"]] = field.get("value", "")
    for select in form.select("select[name]"):
        chosen = [o["value"] for o in select.select("option[selected]")]
        posted[select["name"]] = chosen if select.has_attr("multiple") else (chosen or [""])[0]
    return {**posted, **changes}


class ReadingOneOfSeveralCollectionsTests(WizardTestCase):
    """Bug 28: the anomaly makes a collection of its own for each of two values; areas are drawn from one."""

    def setUp(self):
        super().setUp()
        self.normal = self.make_normal()
        products.publish(self.normal)
        products.run_units(self.normal, dispatch=False)
        self.anomaly = self.make_anomaly()
        products.publish(self.anomaly)
        products.on_published(self.rainfall, [arrive(self.materializer, self.rainfall, self.precip)], dispatch=False)
        self.absolute, self.relative = (c.variables.get() for c in products.output_collections(self.anomaly))

    def make_anomaly(self):
        return products.from_template(
            self.catalogue.get(ANOMALY),
            organisation=self.organisation,
            name="Dekadal anomaly",
            slug="dekadal-anomaly",
            inputs={"value": self.precip, "normal": self.normal},
        )

    def make_areas(self):
        return products.from_template(
            template_catalogue.get(AREAS_PER_PERIOD),
            organisation=self.organisation,
            name="Dry areas",
            slug="dry-areas",
            inputs={"load": self.absolute},
            arguments={"levels": [1]},
        )

    def test_its_inputs_are_saved_as_they_are(self):
        areas = self.make_areas()
        before = areas.graph
        url = settings_url(areas, "inputs")
        posted = as_shown(self.soup(url))
        self.assertEqual(posted["load"], str(self.absolute.pk))
        self.assertRedirects(self.client.post(url, posted), url)
        areas.refresh_from_db()
        self.assertEqual(areas.graph, before)

    def test_its_input_is_changed_to_the_other_collection(self):
        areas = self.make_areas()
        url = settings_url(areas, "inputs")
        self.assertRedirects(self.client.post(url, {"load": self.relative.pk}), url)
        areas.refresh_from_db()
        self.assertEqual(products.inputs(areas)[0].variable, self.relative)

    def test_a_product_refused_as_it_is_saved_is_said_on_the_page(self):
        with mock.patch.object(products, "read_product", side_effect=ValueError("It has no catalog")):
            url = settings_url(self.anomaly, "inputs")
            response = self.client.post(url, as_shown(self.soup(url)))
        self.assertContains(response, "It has no catalog")

    def test_the_wizard_goes_back_to_inputs_with_a_derived_collection_still_chosen(self):
        self.client.post(reverse("products_new"), {"template": AREAS_PER_PERIOD})
        self.client.post(step_url("inputs"), {"load": self.absolute.pk})
        steps = as_shown(self.soup(step_url("steps")), levels="1", action="next")
        self.assertRedirects(self.client.post(step_url("steps"), steps), step_url("schedule"))
        chosen = self.soup(step_url("inputs")).select_one('select[name="load"] option[selected]')
        self.assertEqual(chosen["value"], str(self.absolute.pk))


class NormalMakingSeveralCollectionsTests(WizardTestCase):
    """Bug 28, in the wizard and Settings: a product making several collections is no answer to an input reading one."""

    def make_several(self, normal):
        products.edit(
            normal,
            arguments={**normal.arguments, "min_count": [1, 5]},
            variants={**normal.variants, "min_count": "collections"},
        )

    def offered(self, url):
        return [o["value"] for o in self.soup(url).select('select[name="normal"] option')]

    def test_it_is_not_offered(self):
        one, several = self.make_normal(), self.make_normal("several")
        self.make_several(several)
        self.client.post(reverse("products_new"), {"template": ANOMALY})
        self.assertEqual(self.offered(step_url("inputs")), ["", f"product:{one.pk}", "new"])
        anomaly = products.from_template(
            self.catalogue.get(ANOMALY),
            organisation=self.organisation,
            name="Dekadal anomaly",
            slug="dekadal-anomaly",
            inputs={"value": self.precip, "normal": one},
        )
        self.assertEqual(self.offered(settings_url(anomaly, "inputs")), ["", f"product:{one.pk}"])

    def test_one_changed_to_make_several_after_it_was_chosen_is_asked_again(self):
        normal = self.make_normal()
        self.choose_value(f"product:{normal.pk}")
        self.make_several(normal)
        self.assertEqual(self.client.get(step_url("steps")).status_code, 200)
        self.assertEqual(self.client.get(step_url("schedule")).status_code, 200)


class MakingItFirstTests(WizardTestCase):
    """Bug 29: "Make a new … first" comes back with the new one wired in, whatever was done to the steps."""

    def make_new_normal(self, **variants):
        self.client.post(step_url("inputs"), {"load": self.precip.pk})
        self.client.post(step_url("steps"), variants)
        self.client.post(step_url("schedule"), {"start": "1991-01-01", "end": "2021-01-01"})
        self.client.post(step_url("outputs"), {"name": "New", "slug": "new-normal", "catalog": self.chirps.pk})
        return self.client.post(step_url("publish"), {"action": "draft"})

    def start_with_an_old_normal(self):
        old = self.make_normal("old-normal")
        self.choose_value(f"product:{old.pk}")
        self.assertRedirects(
            self.client.post(step_url("steps"), as_shown(self.soup(step_url("steps")), action="next")),
            step_url("schedule"),
        )
        self.client.post(step_url("inputs"), {"value": self.precip.pk, "normal": "new"})

    def test_the_new_product_is_read_after_the_steps_were_changed(self):
        self.start_with_an_old_normal()
        self.assertRedirects(self.make_new_normal(), step_url("steps"))
        self.finish_anomaly()
        anomaly = DerivedProduct.objects.get(slug="dekadal-anomaly")
        self.assertEqual([e.maker.slug for e in products.inputs(anomaly) if e.maker], ["new-normal"])

    def test_a_new_product_that_makes_several_collections_is_said_and_another_asked(self):
        self.start_with_an_old_normal()
        response = self.make_new_normal(
            slot__variant="collections", slot__values=["dekad:16", "dekad:17"], min_count="1", action="next"
        )
        self.assertRedirects(response, step_url("inputs"), fetch_redirect_response=False)
        self.assertContains(self.client.get(step_url("inputs")), "makes several collections")


class ChangingTheDatasetTests(ThresholdAdminTestCase):
    """Bug 30: what the wizard decides by the data chosen is decided again when other data is."""

    def setUp(self):
        super().setUp()
        temperatures = Collection.objects.create(catalog=self.ecmwf, name="AIFS t2m", slug="aifs-t2m", is_forecast=True)
        self.temperature = Variable.objects.create(
            collection=temperatures,
            name="Temperature",
            slug="t2m",
            source_unit=self.variable.unit,
            unit=self.variable.unit,
            standard_name="air_temperature",
            value_min=0,
            value_max=1000,
        )
        publish_forecast_run(self.materializer, temperatures, self.temperature)
        self.client.post(reverse("products_new"), {"template": TEMPLATE})

    def choose(self, variable):
        self.assertRedirects(self.client.post(step_url("inputs"), {"load": variable.pk}), step_url("steps"))
        return as_shown(self.soup(step_url("steps")))

    def next(self, posted, **changes):
        response = self.client.post(step_url("steps"), {**posted, **changes, "action": "next"})
        self.assertRedirects(response, step_url("schedule"))

    def test_rain_chosen_after_a_temperature_is_its_days_total(self):
        shown = self.choose(self.temperature)
        self.assertEqual(shown["statistic"], "max")
        self.next(shown, levels="1", close_km="25")
        shown = self.choose(self.tp)
        self.assertEqual(shown["statistic"], "sum")
        # What the user wrote stays.
        self.assertEqual((shown["levels"], float(shown["close_km"])), ("1", 25))

    def test_a_temperature_chosen_after_rain_is_its_days_highest(self):
        self.next(self.choose(self.tp), levels="1")
        self.assertEqual(self.choose(self.temperature)["statistic"], "max")

    def test_undo_running_total_left_in_the_steps_for_a_temperature_is_flagged(self):
        """The steps are the user's once they are saved: the wizard says it does not fit, and goes no further."""
        self.next(self.choose(self.tp), levels="1")
        shown = self.choose(self.temperature)

        flagged = self.soup(step_url("steps")).select(".gr-product-step--unfit")
        self.assertEqual([step["id"] for step in flagged], ["step-load_undone"])
        self.assertIn("takes a running total; Temperature is not one", flagged[0].get_text(" ", strip=True))
        refused = self.client.post(step_url("steps"), {**shown, "action": "next"})
        self.assertRedirects(refused, step_url("steps"))
        self.client.post(step_url("steps"), {**shown, "action": "remove:load_undone"})
        self.next(shown)

    def test_the_clean_up_is_sized_by_the_new_datas_grid(self):
        with mock.patch.object(products.create, "cell_km", return_value=5):
            self.next(self.choose(self.temperature), levels="1", simplify_km="7")
        with mock.patch.object(products.create, "cell_km", return_value=20):
            shown = self.choose(self.tp)
        self.assertEqual([float(shown[n]) for n in ("close_km", "min_area_km2", "simplify_km")], [40, 1600, 7])

    def test_a_running_total_that_is_no_amount_is_still_summed_over_a_day(self):
        Variable.objects.filter(pk=self.tp.pk).update(standard_name="precipitation_flux")
        with mock.patch("georiva.processing.product_templates.is_amount", return_value=False):
            self.next(self.choose(self.temperature), levels="1")
            self.assertEqual(self.choose(self.tp)["statistic"], "sum")
            self.next(as_shown(self.soup(step_url("steps"))))
            # The same data chosen again changes nothing.
            self.assertEqual(self.choose(self.tp)["statistic"], "sum")


class ClearedNumberTests(AdminTestCase):
    """Bug 31: an optional number left empty is the process's default, as an argument never written is."""

    def normal(self, **arguments):
        graph = reduce_over_t()
        graph["process_graph"]["mean"] = {
            "process_id": "slot_normal",
            "arguments": {"data": {"from_node": "load"}, "slot": {"resolution": "month", "index": 1}, **arguments},
            "result": True,
        }
        nodes = graph["process_graph"]
        for name in list(nodes):
            if name not in ("load", "mean"):
                del nodes[name]
        return products.new_product(
            organisation=self.organisation,
            name="January",
            slug="january",
            graph=graph,
            arguments={"range": RANGE},
            output_variable="t2m",
        )

    def ran(self, product):
        products.publish(product)
        products.run_units(product, dispatch=False)
        return list(DerivationRun.objects.filter(engine_type=product.engine_type).values_list("status", "error"))

    def test_it_is_taken_out_of_the_step_and_the_product_runs(self):
        product = self.normal(min_count=2)
        url = settings_url(product, "steps")
        self.client.post(url, as_shown(self.soup(url), mean__min_count="", action="save"))
        product.refresh_from_db()
        self.assertNotIn("min_count", workflow.nodes(product.graph)["mean"]["arguments"])
        self.assertEqual(as_shown(self.soup(url))["mean__min_count"], "1")
        self.assertEqual(self.ran(product), [(DerivationRun.Status.COMPLETED, "")])

    def test_one_already_saved_with_no_value_runs_and_shows_the_default(self):
        product = self.normal(min_count=None)
        self.assertEqual(as_shown(self.soup(settings_url(product, "steps")))["mean__min_count"], "1")
        self.assertEqual(self.ran(product), [(DerivationRun.Status.COMPLETED, "")])

    def test_all_of_the_years_is_still_no_span(self):
        product = self.normal()
        url = settings_url(product, "steps")
        self.client.post(url, as_shown(self.soup(url), load__temporal_extent="all", action="save"))
        product.refresh_from_db()
        self.assertIsNone(workflow.nodes(product.graph)["load"]["arguments"]["temporal_extent"])


class NoValueTests(SimpleTestCase):
    def test_no_value_is_the_default_unless_the_process_takes_none(self):
        def limited(data, limit: int = 5, most: int | None = 5):
            return limit, most

        entry = process(label="Limited", group=Group.CLIMATE)(limited).process_entry
        self.assertEqual([entry.takes_none(name) for name in ("limit", "most")], [False, True])
        registry = ProcessRegistry()
        registry.register(limited)
        called = registry.executable(None)["limited"].implementation
        self.assertEqual(called(data=1, limit=None, most=None), (5, None))


class ClearedProductNumberTests(WizardTestCase):
    def test_one_kept_as_the_products_value_is_the_default_too(self):
        normal = self.make_normal()
        url = settings_url(normal, "steps")
        self.client.post(url, as_shown(self.soup(url), min_count="", action="save"))
        normal.refresh_from_db()
        self.assertEqual(normal.arguments["min_count"], 1)
        products.validate(normal)


class RemovedReadingTests(AdminTestCase):
    """Bug 32: a template's second reading of the data goes with the step that used it."""

    def setUp(self):
        super().setUp()
        self.client.post(reverse("products_new"), {"template": "core:anomaly"})
        self.client.post(step_url("inputs"), {"load": self.variable.pk})

    def test_inputs_are_answered_again_once_its_step_is_removed(self):
        self.client.post(step_url("steps"), {"action": "remove:anomaly"})
        other = publish_daily(self.materializer, self.catalog, slug="other")[1]
        self.assertRedirects(self.client.post(step_url("inputs"), {"load": other.pk}), step_url("steps"))
        loads = workflow.load_nodes(self.client.session["georiva_product_wizard"]["graph"], {"range": RANGE})
        self.assertEqual({node: load["id"] for node, load in loads.items()}, {"load": "models/other"})

    def test_the_second_reading_is_asked_for_itself_once_the_first_is_removed(self):
        self.client.post(step_url("steps"), {"action": "remove:load"})
        other = publish_daily(self.materializer, self.catalog, slug="other")[1]
        posted = {"baseline_load": other.pk}
        self.assertRedirects(self.client.post(step_url("inputs"), posted), step_url("steps"))
        graph = self.client.session["georiva_product_wizard"]["graph"]
        self.assertEqual(workflow.nodes(graph)["baseline_load"]["arguments"]["id"], "models/other")


class AnotherOrganisationsProductTests(AdminTestCase):
    """Bug 33: what another organisation's product makes is a dataset like any other it shares."""

    def test_its_inputs_are_saved_as_they_are(self):
        theirs = products.output_collections(self.live()).get()
        Collection.objects.filter(pk=theirs.pk).update(visibility="public")
        uganda = make_organisation("uganda")
        product = products.from_template(
            template_catalogue.get(MEAN),
            organisation=uganda,
            name="Mean of theirs",
            slug="mean-of-theirs",
            inputs={"load": theirs.variables.get()},
            arguments={"range": BASELINE_RANGE},
            output_catalog=Catalog.objects.create(
                organisation=uganda, name="Uganda", slug="uganda", file_format="geotiff"
            ),
        )
        before = product.graph
        dial_org(self.client, "uganda")
        url = settings_url(product, "inputs")
        posted = as_shown(self.soup(url))
        self.assertEqual(posted["load"], str(theirs.variables.get().pk))
        self.assertRedirects(self.client.post(url, posted), url)
        product.refresh_from_db()
        self.assertEqual(product.graph, before)
