"""Derived products in the admin (ADR 0066 §21, §26; #1020), through the Django test client.

``kenya`` publishes ``models/daily`` (three days in a range, one after it). Its data
manager lists, creates from a template, publishes, pauses and changes products, and
each product's page has its tabs; what a user may do follows their permissions, and
another organisation's products are not found.
"""

from unittest import mock

from bs4 import BeautifulSoup
from django.contrib.auth import get_user_model
from django.contrib.auth.models import Permission
from django.urls import reverse

from georiva.core.models import Catalog, Collection, Item
from georiva.organisations.testing import dial_org, join_org, make_organisation
from georiva.processing import products
from georiva.processing.models import DerivationRun, DerivedProduct
from georiva.processing.workflows import run as workflow
from georiva.processing.workflows.templates import template_catalogue

from .workflow_data import RANGE, PublishedDailyTemperature, PublishedForecastRainfall, publish_daily, reduce_over_t

User = get_user_model()

MEAN = "core:mean-over-range"


def _run_inline(**kwargs):
    """A product's unit task, run where it is queued: the admin dispatches, the test waits for nothing.
    Anything but a product's unit is not run."""
    from georiva.processing.tasks import run_unit_task

    if kwargs["engine_type"].startswith(DerivedProduct.ORIGIN_PREFIX):
        return run_unit_task.apply(kwargs=kwargs)
    return None


def as_shown(soup, **changes) -> dict:
    """What a browser posts from the page's form as it is shown, with ``changes``."""
    form = soup.select_one("form.gr-product-builder") or soup.select_one(".gr-settings-tab form")
    posted = {}
    for field in form.select("input[name]"):
        if field.get("type") == "checkbox" and not field.has_attr("checked"):
            continue
        posted[field["name"]] = field.get("value", "on" if field.get("type") == "checkbox" else "")
    for select in form.select("select[name]"):
        chosen = [o["value"] for o in select.select("option[selected]")]
        posted[select["name"]] = chosen if select.has_attr("multiple") else (chosen or [""])[0]
    return {**posted, **changes}


class AdminTestCase(PublishedDailyTemperature):
    def setUp(self):
        super().setUp()
        dial_org(self.client, "kenya")
        self.admin = User.objects.create_superuser("admin", "admin@test.com", "pw")
        self.client.force_login(self.admin)
        dispatching = mock.patch("georiva.processing.tasks.run_unit_task.delay", side_effect=_run_inline)
        dispatching.start()
        self.addCleanup(dispatching.stop)

    def product(self, slug="t2m-mean", name="Mean temperature", **kwargs):
        return products.from_template(
            template_catalogue.get(MEAN),
            organisation=self.organisation,
            name=name,
            slug=slug,
            inputs={"load": self.variable},
            arguments={"range": RANGE},
            output_catalog=self.catalog,
            **kwargs,
        )

    def live(self, **kwargs):
        product = self.product(**kwargs)
        products.publish(product)
        products.run_units(product, dispatch=False)
        product.refresh_from_db()
        return product

    def start(self):
        response = self.client.post(reverse("products_new"), {"template": MEAN})
        self.assertRedirects(response, reverse("products_wizard", args=["inputs"]))

    def walk_to_publish(self, *, slug="t2m-mean"):
        self.start()
        self.assertRedirects(
            self.client.post(reverse("products_wizard", args=["inputs"]), {"load": self.variable.pk}),
            reverse("products_wizard", args=["steps"]),
        )
        self.assertRedirects(
            self.client.post(reverse("products_wizard", args=["steps"])),
            reverse("products_wizard", args=["schedule"]),
        )
        self.assertRedirects(
            self.client.post(
                reverse("products_wizard", args=["schedule"]), {"start": "2026-01-01", "end": "2026-01-04"}
            ),
            reverse("products_wizard", args=["outputs"]),
        )
        self.assertRedirects(
            self.client.post(
                reverse("products_wizard", args=["outputs"]),
                {"name": "Mean temperature", "slug": slug, "catalog": self.catalog.pk},
            ),
            reverse("products_wizard", args=["preview"]),
        )

    def soup(self, url, **params):
        response = self.client.get(url, params)
        self.assertEqual(response.status_code, 200, url)
        return BeautifulSoup(response.content, "html.parser")

    def text(self, soup, selector):
        found = soup.select_one(selector)
        self.assertIsNotNone(found, selector)
        return found.get_text(" ", strip=True)

    def assertRefused(self, response):
        """Wagtail's admin answers a refusal by sending the user home, saying so."""
        self.assertRedirects(response, reverse("wagtailadmin_home"), fetch_redirect_response=False)

    def member(self, *codenames):
        """A member of ``kenya`` with the admin and ``codenames``' product permissions."""
        user = User.objects.create_user(f"member-{'-'.join(codenames) or 'none'}", "m@test.com", "pw")
        join_org(user, "kenya")
        user.user_permissions.add(Permission.objects.get(codename="access_admin"))
        user.user_permissions.add(
            *Permission.objects.filter(content_type__app_label="georivaprocessing", codename__in=codenames)
        )
        self.client.force_login(user)
        return user


# ---- the listing ------------------------------------------------------------------


class ListingTests(AdminTestCase):
    def test_it_lists_the_organisations_products_as_cards_with_their_state(self):
        self.product(slug="draft-mean", name="Draft mean")
        self.live()
        other = make_organisation("uganda")
        other_catalog = Catalog.objects.create(organisation=other, name="Other", slug="other", file_format="geotiff")
        publish_daily(self.materializer, other_catalog)
        products.new_product(
            organisation=other,
            name="Uganda mean",
            slug="mean",
            graph=reduce_over_t("mean", collection_id="other/daily"),
            arguments={"range": RANGE},
            output_variable="t2m",
        )

        soup = self.soup(reverse("products_list"))

        cards = {
            card.select_one(".gr-cards-card__link").get_text(strip=True): card.select_one(
                ".gr-cards-card__status"
            ).get_text(" ", strip=True)
            for card in soup.select(".gr-cards-card")
        }
        self.assertEqual(cards, {"Draft mean": "Draft", "Mean temperature": "Live"})

    def test_a_card_opens_its_product_page(self):
        product = self.product()
        soup = self.soup(reverse("products_list"))
        self.assertEqual(soup.select_one(".gr-cards-card__link")["href"], reverse("products_page", args=[product.pk]))

    def test_the_state_chips_filter_the_listing(self):
        self.product(slug="draft-mean", name="Draft mean")
        self.live()
        soup = self.soup(reverse("products_list"), state="live")
        self.assertEqual([a.get_text(strip=True) for a in soup.select(".gr-cards-card__link")], ["Mean temperature"])

    def test_with_no_products_it_says_so_and_offers_to_start_from_a_template(self):
        soup = self.soup(reverse("products_list"))
        self.assertIn("No derived products yet", soup.get_text(" ", strip=True))
        self.assertIsNotNone(soup.select_one(f'a[href="{reverse("products_new")}"]'))

    def test_the_data_menu_has_derived_products(self):
        from django.test import RequestFactory
        from wagtail.admin.menu import admin_menu

        request = RequestFactory().get("/admin/")
        request.user = self.admin
        data = next(i for i in admin_menu.menu_items_for_request(request) if str(i.label) == "Data")
        item = next(i for i in data.menu.menu_items_for_request(request) if str(i.label) == "Derived products")
        self.assertEqual(str(item.url), reverse("products_list"))


# ---- the product's page ------------------------------------------------------------


class ProductPageTests(AdminTestCase):
    TABS = ["Overview", "Workflow", "Inputs & outputs", "Runs", "Settings"]

    def tabs(self, soup):
        return [a.get_text(strip=True) for a in soup.select(".gr-settings-tabs a")]

    def current_tab(self, soup):
        return soup.select_one('.gr-settings-tabs a[aria-current="page"]').get_text(strip=True)

    def test_every_tab_has_the_header_and_the_strip_with_itself_current(self):
        product = self.live()
        for name, label in [
            ("products_page", "Overview"),
            ("products_workflow", "Workflow"),
            ("products_neighbours", "Inputs & outputs"),
            ("products_runs", "Runs"),
        ]:
            with self.subTest(tab=label):
                soup = self.soup(reverse(name, args=[product.pk]))
                self.assertEqual(self.text(soup, ".gr-object-page__name"), "Mean temperature")
                self.assertEqual(self.text(soup, ".gr-object-page__head .gr-status"), "Live")
                self.assertEqual(self.tabs(soup), self.TABS)
                self.assertEqual(self.current_tab(soup), label)

    def test_the_overview_says_what_it_makes_and_from_which_template(self):
        product = self.live()
        soup = self.soup(reverse("products_page", args=[product.pk]))
        overview = soup.get_text(" ", strip=True)
        self.assertIn("Mean over a range", overview)
        self.assertIn("2026-01-01", overview)
        output = soup.select_one(f'a[href="{reverse("collection_items_list", args=[product.output_collection_id])}"]')
        self.assertIsNotNone(output)

    def test_the_workflow_is_a_list_of_steps_with_their_arguments_bound(self):
        product = self.live()
        soup = self.soup(reverse("products_workflow", args=[product.pk]))
        steps = soup.select(".gr-product-step")
        self.assertEqual(
            [self.text(step, ".gr-product-step__label") for step in steps],
            ["Load dataset", "Select months or season", "Mean over time"],
        )
        load, season, reduce = (step.get_text(" ", strip=True) for step in steps)
        self.assertIn("Daily", load)
        self.assertIn("degC", load)
        self.assertIn("2026-01-01", load)
        self.assertIn("annual", season)
        self.assertIn("the result of step 1", season)
        self.assertIn("Mean", reduce)
        self.assertIn("the result of step 2", reduce)

    def test_its_json_is_shown_only_to_who_may_see_it(self):
        product = self.live()
        url = reverse("products_workflow", args=[product.pk])
        self.assertIsNotNone(self.soup(url).select_one(".gr-product-json"))

        self.member("view_derivedproduct")
        self.assertIsNone(self.soup(url).select_one(".gr-product-json"))

    def test_inputs_and_outputs_names_its_neighbours_both_ways(self):
        product = self.live()
        reader = products.new_product(
            organisation=self.organisation,
            name="Maximum of the mean",
            slug="max-of-mean",
            graph=reduce_over_t("max", collection_id=f"models/{product.output_collection.slug}"),
            arguments={"range": RANGE},
            output_variable="t2m",
        )

        soup = self.soup(reverse("products_neighbours", args=[product.pk]))

        derived_from = soup.select_one(".gr-product-inputs")
        self.assertIn("Daily", derived_from.get_text(" ", strip=True))
        self.assertIsNotNone(
            derived_from.select_one(f'a[href="{reverse("collection_items_list", args=[self.collection.pk])}"]')
        )
        outputs = soup.select_one(".gr-product-outputs")
        self.assertIsNotNone(
            outputs.select_one(f'a[href="{reverse("collection_items_list", args=[product.output_collection_id])}"]')
        )
        used_by = soup.select_one(".gr-product-used-by")
        self.assertIsNotNone(used_by.select_one(f'a[href="{reverse("products_page", args=[reader.pk])}"]'))

    def test_an_input_another_product_makes_names_that_product(self):
        first = self.live()
        second = products.new_product(
            organisation=self.organisation,
            name="Maximum of the mean",
            slug="max-of-mean",
            graph=reduce_over_t("max", collection_id=f"models/{first.output_collection.slug}"),
            arguments={"range": RANGE},
            output_variable="t2m",
        )
        soup = self.soup(reverse("products_neighbours", args=[second.pk]))
        inputs = soup.select_one(".gr-product-inputs")
        self.assertIsNotNone(inputs.select_one(f'a[href="{reverse("products_page", args=[first.pk])}"]'))

    def test_runs_shows_each_units_state_and_why_one_failed(self):
        product = self.live()
        DerivationRun.objects.create(
            engine_type=product.engine_type,
            digest=product.published_digest,
            unit_key={"product": product.pk, "try": 2},
            unit_hash="f" * 64,
            origin=product.engine_type,
            status=DerivationRun.Status.FAILED,
            error="The workflow's result says no unit",
        )

        soup = self.soup(reverse("products_runs", args=[product.pk]))

        cells = soup.select("table.gr-object-activity td[data-outcome]")
        outcomes = sorted(cell.get_text(strip=True) for cell in cells)
        self.assertEqual(outcomes, ["Completed", "Failed"])
        self.assertIn("The workflow's result says no unit", soup.get_text(" ", strip=True))

        failed = self.soup(reverse("products_runs", args=[product.pk]), outcome="failed")
        self.assertEqual(len(failed.select("table.gr-object-activity tbody tr")), 1)

    def test_a_runs_output_links_to_its_items_page_with_what_it_was_made_from(self):
        product = self.live()
        item = Item.objects.get(collection=product.output_collection)
        soup = self.soup(reverse("products_runs", args=[product.pk]))
        links = {a.get_text(strip=True): a["href"] for a in soup.select("table.gr-object-activity a")}
        self.assertEqual(links["Its output and what it was made from"], reverse("item_preview", args=[item.pk]))
        self.assertEqual(links["Its history"], reverse("item_trace", args=[item.pk]))

    def test_a_draft_offers_publish_and_says_it_is_not_running(self):
        product = self.product()
        soup = self.soup(reverse("products_page", args=[product.pk]))
        self.assertEqual(self.text(soup, ".gr-object-page__head .gr-status"), "Draft")
        primary = soup.select_one(".gr-object-page__head .gr-panel__actions a.button")
        self.assertEqual(primary["href"], reverse("products_publish", args=[product.pk]))

    def test_a_live_product_changed_since_publishing_says_so(self):
        product = self.live()
        product.arguments = {"range": ["2026-01-01T00:00:00Z", "2026-01-03T00:00:00Z"]}
        product.save()
        soup = self.soup(reverse("products_page", args=[product.pk]))
        self.assertIn("Changed since it was published", self.text(soup, ".gr-object-page__reason"))

    def test_another_organisations_product_is_not_found(self):
        other = make_organisation("uganda")
        catalog = Catalog.objects.create(organisation=other, name="Other", slug="other", file_format="geotiff")
        publish_daily(self.materializer, catalog)
        theirs = products.new_product(
            organisation=other,
            name="Theirs",
            slug="theirs",
            graph=reduce_over_t("mean", collection_id="other/daily"),
            arguments={"range": RANGE},
            output_variable="t2m",
        )
        for name in ("products_page", "products_workflow", "products_runs", "products_publish", "products_settings"):
            with self.subTest(name=name):
                response = self.client.get(reverse(name, args=[theirs.pk]))
                self.assertEqual(response.status_code, 404)
        self.assertEqual(self.client.post(reverse("products_pause", args=[theirs.pk])).status_code, 404)


# ---- the wizard -------------------------------------------------------------------


class WizardTests(AdminTestCase):
    def test_it_offers_core_templates_to_start_from(self):
        soup = self.soup(reverse("products_new"))
        self.assertIn("Mean over a range", soup.get_text(" ", strip=True))

    def test_the_inputs_step_offers_the_organisations_variables(self):
        self.start()
        soup = self.soup(reverse("products_wizard", args=["inputs"]))
        options = [o.get_text(strip=True) for o in soup.select('select[name="load"] option') if o.get("value")]
        self.assertEqual(len(options), 1)
        self.assertIn("Daily", options[0])

    def test_the_templates_steps_are_listed_to_be_changed(self):
        self.start()
        self.client.post(reverse("products_wizard", args=["inputs"]), {"load": self.variable.pk})
        soup = self.soup(reverse("products_wizard", args=["steps"]))
        labels = [s.get_text(strip=True) for s in soup.select(".gr-product-step__label")]
        self.assertEqual(labels, ["Load dataset", "Select months or season", "Mean over time"])
        self.assertIsNotNone(soup.select_one('.gr-product-step button[value="remove:season"]'))

    def test_the_output_catalog_defaults_to_the_first_inputs(self):
        Catalog.objects.create(organisation=self.organisation, name="Another", slug="another", file_format="geotiff")
        self.start()
        self.client.post(reverse("products_wizard", args=["inputs"]), {"load": self.variable.pk})
        self.client.post(reverse("products_wizard", args=["steps"]))
        self.client.post(reverse("products_wizard", args=["schedule"]), {"start": "2026-01-01", "end": "2026-01-04"})
        soup = self.soup(reverse("products_wizard", args=["outputs"]))
        self.assertEqual(soup.select_one('select[name="catalog"] option[selected]')["value"], str(self.catalog.pk))

    def test_a_range_that_ends_before_it_starts_is_refused(self):
        self.start()
        self.client.post(reverse("products_wizard", args=["inputs"]), {"load": self.variable.pk})
        response = self.client.post(
            reverse("products_wizard", args=["schedule"]), {"start": "2026-01-04", "end": "2026-01-01"}
        )
        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "ends before it starts")

    def test_an_output_named_like_a_collection_already_in_the_catalog_is_refused(self):
        self.walk_to_publish()  # a name of its own is accepted …
        response = self.client.post(
            reverse("products_wizard", args=["outputs"]),
            {"name": "Daily again", "slug": "daily", "catalog": self.catalog.pk},
        )
        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "already has a collection")

    def test_a_clashing_address_name_is_refused_with_a_free_one_suggested(self):
        self.walk_to_publish()
        response = self.client.post(
            reverse("products_wizard", args=["outputs"]),
            {"name": "Daily again", "slug": "daily", "catalog": self.catalog.pk},
        )
        self.assertContains(response, "daily-2")

    def test_the_address_name_offered_is_free(self):
        self.product(slug="t2m-mean", name="Something else")
        self.start()
        self.client.post(reverse("products_wizard", args=["inputs"]), {"load": self.variable.pk})
        self.client.post(reverse("products_wizard", args=["steps"]))
        self.client.post(reverse("products_wizard", args=["schedule"]), {"start": "2026-01-01", "end": "2026-01-04"})
        soup = self.soup(reverse("products_wizard", args=["outputs"]))
        self.assertNotEqual(soup.select_one('input[name="slug"]')["value"], "t2m-mean")

    def test_two_products_of_one_name_are_refused(self):
        self.product(slug="other", name="Mean temperature")
        self.start()
        self.client.post(reverse("products_wizard", args=["inputs"]), {"load": self.variable.pk})
        self.client.post(reverse("products_wizard", args=["steps"]))
        self.client.post(reverse("products_wizard", args=["schedule"]), {"start": "2026-01-01", "end": "2026-01-04"})
        response = self.client.post(
            reverse("products_wizard", args=["outputs"]),
            {"name": "Mean temperature", "slug": "t2m-mean-2", "catalog": self.catalog.pk},
        )
        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "Another product is already named this")

    def test_inputs_offered_are_told_apart(self):
        from .workflow_data import publish_daily

        other = publish_daily(self.materializer, self.catalog, slug="daily-two")[1]
        Collection.objects.filter(pk=other.collection_id).update(name=self.variable.collection.name)
        self.start()
        soup = self.soup(reverse("products_wizard", args=["inputs"]))
        labels = [o.get_text(strip=True) for o in soup.select('select[name="load"] option') if o["value"]]
        self.assertEqual(len(labels), len(set(labels)), labels)

    def test_creating_a_draft_creates_it_and_nothing_runs(self):
        self.walk_to_publish()
        response = self.client.post(reverse("products_wizard", args=["publish"]), {"action": "draft"})
        product = DerivedProduct.objects.get(organisation=self.organisation, slug="t2m-mean")
        self.assertRedirects(response, reverse("products_page", args=[product.pk]))
        self.assertEqual((product.state, product.template), (DerivedProduct.State.DRAFT, MEAN))
        self.assertEqual(workflow.load_nodes(product.graph, product.arguments)["load"]["units"], "degC")
        self.assertFalse(DerivationRun.objects.exists())

    def test_publishing_from_the_wizard_makes_it_live_and_it_produces_its_output(self):
        self.walk_to_publish()
        self.client.post(reverse("products_wizard", args=["publish"]), {"action": "publish"})

        product = DerivedProduct.objects.get(organisation=self.organisation, slug="t2m-mean")
        self.assertEqual(product.state, DerivedProduct.State.LIVE)
        self.assertEqual(product.output_collection.catalog, self.catalog)
        self.assertEqual(product.output_collection.visibility, Collection.Visibility.PRIVATE)
        self.assertEqual(Item.objects.filter(collection=product.output_collection).count(), 1)

    def test_a_step_reached_out_of_order_starts_again(self):
        response = self.client.get(reverse("products_wizard", args=["outputs"]))
        self.assertRedirects(response, reverse("products_new"))


# ---- publishing, pausing, resuming ---------------------------------------------------------


class LifecycleTests(AdminTestCase):
    def test_the_publish_page_says_how_many_units_will_run(self):
        product = self.product()
        soup = self.soup(reverse("products_publish", args=[product.pk]))
        self.assertIn("runs 1 unit", soup.get_text(" ", strip=True))

    def test_the_publish_page_says_why_it_cannot_be_published(self):
        product = self.product()
        product.arguments = {"range": ["2026-01-04T00:00:00Z", "2026-01-01T00:00:00Z"]}
        product.save()
        soup = self.soup(reverse("products_publish", args=[product.pk]))
        self.assertIn("ends before it starts", soup.get_text(" ", strip=True))
        self.assertIsNone(soup.select_one('form button[type="submit"]'))

    def test_publishing_makes_it_live_and_runs_it(self):
        product = self.product()
        response = self.client.post(reverse("products_publish", args=[product.pk]))
        self.assertRedirects(response, reverse("products_page", args=[product.pk]))
        product.refresh_from_db()
        self.assertEqual(product.state, DerivedProduct.State.LIVE)
        self.assertEqual(Item.objects.filter(collection=product.output_collection).count(), 1)

    def test_more_than_a_hundred_units_need_confirming(self):
        product = self.product()
        many = [{"product": product.pk, "n": n} for n in range(101)]
        with mock.patch("georiva.processing.products.unit_list.units", return_value=many):
            soup = self.soup(reverse("products_publish", args=[product.pk]))
            self.assertIsNotNone(soup.select_one('input[name="confirm"]'))
            self.client.post(reverse("products_publish", args=[product.pk]))
        product.refresh_from_db()
        self.assertEqual(product.state, DerivedProduct.State.DRAFT)

    def test_pause_and_resume(self):
        product = self.live()
        pause = reverse("products_pause", args=[product.pk])
        self.assertIn("Pause", self.soup(pause).get_text(" ", strip=True))
        self.assertRedirects(self.client.post(pause), reverse("products_page", args=[product.pk]))
        product.refresh_from_db()
        self.assertEqual(product.state, DerivedProduct.State.PAUSED)
        soup = self.soup(reverse("products_page", args=[product.pk]))
        self.assertEqual(self.text(soup, ".gr-object-page__head .gr-badge"), "Paused")
        with self.assertRaisesMessage(ValueError, "paused"):
            products.run_units(product, dispatch=False)

        self.assertRedirects(
            self.client.post(reverse("products_resume", args=[product.pk])), reverse("products_page", args=[product.pk])
        )
        product.refresh_from_db()
        self.assertEqual(product.state, DerivedProduct.State.LIVE)

    def test_a_draft_cannot_be_paused(self):
        product = self.product()
        self.client.post(reverse("products_pause", args=[product.pk]))
        product.refresh_from_db()
        self.assertEqual(product.state, DerivedProduct.State.DRAFT)


# ---- Settings: every wizard question has a place -------------------------------------------


class SettingsTests(AdminTestCase):
    def step_url(self, product, step):
        return reverse("products_settings_step", args=[product.pk, step])

    def test_its_steps_follow_the_wizard(self):
        product = self.product()
        response = self.client.get(reverse("products_settings", args=[product.pk]))
        self.assertRedirects(response, self.step_url(product, "inputs"))
        soup = self.soup(self.step_url(product, "inputs"))
        steps = [a.get_text(strip=True) for a in soup.select(".gr-settings-steps a")]
        self.assertEqual(steps, ["Inputs", "Steps", "When it runs", "Outputs"])
        self.assertEqual(soup.select_one('.gr-settings-tabs a[aria-current="page"]').get_text(strip=True), "Settings")

    def test_changing_the_range(self):
        product = self.product()
        response = self.client.post(self.step_url(product, "schedule"), {"start": "2026-01-02", "end": "2026-01-04"})
        self.assertRedirects(response, self.step_url(product, "schedule"))
        product.refresh_from_db()
        self.assertEqual(product.arguments["range"], ["2026-01-02T00:00:00Z", "2026-01-04T00:00:00Z"])

    def test_changing_an_input_reads_the_new_variable_in_its_served_unit(self):
        other, variable, _ = publish_daily(self.materializer, self.catalog, slug="daily-two")
        product = self.product()
        self.client.post(self.step_url(product, "inputs"), {"load": variable.pk})
        product.refresh_from_db()
        load = workflow.load_nodes(product.graph, product.arguments)["load"]
        self.assertEqual((load["id"], load["units"]), ("models/daily-two", "degC"))

    def test_the_output_name_changes_and_its_place_is_fixed_once_it_exists(self):
        product = self.live()
        soup = self.soup(self.step_url(product, "outputs"))
        self.assertIsNone(soup.select_one('select[name="catalog"]'))
        self.assertIn(product.output_collection.slug, self.text(soup, ".gr-settings-fixed"))
        self.client.post(self.step_url(product, "outputs"), {"name": "Average temperature"})
        product.refresh_from_db()
        self.assertEqual(product.name, "Average temperature")

    def test_a_change_to_a_live_product_waits_for_publishing(self):
        product = self.live()
        self.client.post(self.step_url(product, "schedule"), {"start": "2026-01-02", "end": "2026-01-04"})
        product.refresh_from_db()
        self.assertEqual(product.state, DerivedProduct.State.LIVE)
        self.assertEqual(product.digest(), product.published_digest)
        self.assertNotEqual(products.edited(product).digest(), product.published_digest)


# ---- permissions --------------------------------------------------------------------


class PermissionTests(AdminTestCase):
    def test_without_view_permission_nothing_opens(self):
        product = self.product()
        self.member()
        for url in (reverse("products_list"), reverse("products_page", args=[product.pk])):
            with self.subTest(url=url):
                self.assertRefused(self.client.get(url))

    def test_a_viewer_reads_but_changes_nothing(self):
        product = self.product()
        self.member("view_derivedproduct")
        self.soup(reverse("products_list"))
        soup = self.soup(reverse("products_page", args=[product.pk]))
        self.assertIsNone(soup.select_one(".gr-object-page__head .gr-panel__actions a.button"))
        self.assertRefused(self.client.get(reverse("products_new")))
        settings = self.soup(reverse("products_settings_step", args=[product.pk, "schedule"]))
        fields = settings.select("form input:not([type=hidden])")
        self.assertTrue(fields and all(field.has_attr("disabled") for field in fields))
        schedule = reverse("products_settings_step", args=[product.pk, "schedule"])
        self.client.post(schedule, {"start": "2026-01-02", "end": "2026-01-04"})
        self.assertRefused(self.client.post(reverse("products_publish", args=[product.pk])))
        product.refresh_from_db()
        self.assertEqual((product.arguments["range"], product.state), (RANGE, DerivedProduct.State.DRAFT))

    def test_who_may_add_but_not_publish_creates_drafts_only(self):
        self.member("view_derivedproduct", "add_derivedproduct", "change_derivedproduct")
        self.walk_to_publish()
        soup = self.soup(reverse("products_wizard", args=["publish"]))
        actions = {button["value"] for button in soup.select('button[name="action"]')}
        self.assertEqual(actions, {"draft", "discard"})
        self.assertRefused(self.client.post(reverse("products_wizard", args=["publish"]), {"action": "publish"}))
        self.assertEqual(DerivedProduct.objects.get().state, DerivedProduct.State.DRAFT)

    def test_publishing_and_pausing_need_the_publish_permission(self):
        product = self.live()
        self.member("view_derivedproduct", "change_derivedproduct")
        self.assertRefused(self.client.post(reverse("products_pause", args=[product.pk])))
        self.member("view_derivedproduct", "publish_derivedproduct")
        self.client.post(reverse("products_pause", args=[product.pk]))
        product.refresh_from_db()
        self.assertEqual(product.state, DerivedProduct.State.PAUSED)

    def test_the_permissions_are_offered_to_groups(self):
        from wagtail import hooks

        offered = {permission.codename for hook in hooks.get_hooks("register_permissions") for permission in hook()}
        self.assertTrue(
            {
                "view_derivedproduct",
                "add_derivedproduct",
                "change_derivedproduct",
                "publish_derivedproduct",
                "view_json_derivedproduct",
            }
            <= offered
        )


class WordsOnPagesTests(AdminTestCase):
    """Words where machine text was: a latest output's summary, a step's arguments, one date format."""

    def test_the_latest_output_is_summarised_in_words(self):
        product = self.live()
        soup = self.soup(reverse("products_page", args=[product.pk]))
        facts = soup.select_one(".gr-product-latest").get_text(" ", strip=True)
        self.assertIn("Lowest", facts)
        self.assertIn("Cells with a value", facts)
        self.assertNotIn("valid_cells", facts)

    def test_an_output_with_no_values_says_so(self):
        from georiva.events.context import ensure_context
        from georiva.processing.products import events

        product = self.live()
        item = Item.objects.get(collection=product.output_collection)
        with (
            ensure_context(actor="test", organisation_id=product.organisation_id),
            mock.patch.object(
                events, "raster_summary", return_value={"min": None, "max": None, "mean": None, "valid_cells": 0}
            ),
        ):
            events.record_published(product, {}, item, [])
        soup = self.soup(reverse("products_page", args=[product.pk]))
        facts = soup.select_one(".gr-product-latest").get_text(" ", strip=True)
        self.assertIn("It holds no values", facts)
        self.assertNotIn("Lowest", facts)

    def test_a_steps_arguments_are_named_in_words(self):
        product = self.live()
        soup = self.soup(reverse("products_workflow", args=[product.pk]))
        names = [dt.get_text(strip=True) for dt in soup.select(".gr-product-step__arguments dt")]
        for raw in ("id", "temporal_extent", "bands", "units"):
            self.assertNotIn(raw, names)
        self.assertIn("Dataset", names)
        self.assertNotIn("_", " ".join(names))
        notes = " ".join(n.get_text(" ", strip=True) for n in soup.select(".gr-product-step__note"))
        self.assertNotIn("_", notes)

    def test_the_publish_step_writes_dates_as_the_others_do(self):
        self.walk_to_publish()
        text = self.soup(reverse("products_wizard", args=["publish"])).get_text(" ", strip=True)
        self.assertIn("2026-01-01 → 2026-01-04", text)


class SuitableInputsTests(AdminTestCase, PublishedForecastRainfall):
    def offered(self, soup, name="load"):
        return [o.get_text(strip=True) for o in soup.select(f'select[name="{name}"] option') if o["value"]]

    def test_a_forecast_input_offers_forecasts_only(self):
        self.client.post(reverse("products_new"), {"template": "core:areas-above-or-below-thresholds"})
        offered = self.offered(self.soup(reverse("products_wizard", args=["inputs"])))
        self.assertTrue(offered)
        self.assertTrue(all("AIFS" in label for label in offered), offered)

    def test_an_analysed_input_offers_no_forecast(self):
        self.start()
        offered = self.offered(self.soup(reverse("products_wizard", args=["inputs"])))
        self.assertFalse(any("AIFS" in label for label in offered), offered)

    def test_a_products_own_output_is_never_its_input(self):
        product = self.live()
        own = product.output_collection.name
        soup = self.soup(reverse("products_settings_step", args=[product.pk, "inputs"]))
        self.assertFalse(any(own in label for label in self.offered(soup)), self.offered(soup))
        steps = self.soup(reverse("products_settings_step", args=[product.pk, "steps"]))
        self.assertFalse(any(own in label for label in self.offered(steps, "load__id")))
