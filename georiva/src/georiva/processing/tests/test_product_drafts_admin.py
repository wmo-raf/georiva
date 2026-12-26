"""Draft beside live, publishing, deleting and previewing a product in the admin (ADR 0066 §12, §14, §25; #1022)."""

import json
import shutil
import tempfile
from unittest import mock

from django.conf import settings
from django.test import override_settings
from django.urls import reverse

from georiva.core.models import Catalog, Collection, Item
from georiva.core.storage import storage
from georiva.organisations.testing import make_organisation
from georiva.processing import previews, products
from georiva.processing.models import DerivedProduct
from georiva.processing.tasks import preview_task

from .test_products_admin import AdminTestCase
from .workflow_data import publish_daily, reduce_over_t


class DraftAdminTests(AdminTestCase):
    def change_range(self, product):
        url = reverse("products_settings_step", args=[product.pk, "schedule"])
        self.client.post(url, {"start": "2026-01-02", "end": "2026-01-04"})
        product.refresh_from_db()

    def test_changing_a_live_product_makes_a_draft_the_page_offers_to_publish_or_discard(self):
        product = self.live()
        self.change_range(product)

        soup = self.soup(reverse("products_page", args=[product.pk]))
        self.assertIn("A draft is waiting", self.text(soup, ".gr-object-page__reason"))
        self.assertEqual(self.text(soup, ".gr-object-page__head .gr-status"), "Live")
        primary = soup.select_one(".gr-object-page__head .gr-panel__actions a.button")
        self.assertEqual(primary["href"], reverse("products_publish", args=[product.pk]))
        menu = [a["href"] for a in soup.select(".gr-object-page__head [data-controller='w-dropdown'] a")]
        self.assertIn(reverse("products_discard", args=[product.pk]), menu)

    def test_settings_show_the_draft(self):
        product = self.live()
        self.change_range(product)

        soup = self.soup(reverse("products_settings_step", args=[product.pk, "schedule"]))
        self.assertEqual(soup.select_one('input[name="start"]')["value"], "2026-01-02")
        self.assertIn("changing its draft", soup.get_text(" ", strip=True))

    def test_discarding_the_draft_is_confirmed_first(self):
        product = self.live()
        self.change_range(product)
        url = reverse("products_discard", args=[product.pk])

        self.assertIn("Discard the changes", self.soup(url).get_text(" ", strip=True))
        self.assertTrue(products.has_draft(DerivedProduct.objects.get(pk=product.pk)))
        self.assertRedirects(self.client.post(url), reverse("products_page", args=[product.pk]))

        product.refresh_from_db()
        self.assertFalse(products.has_draft(product))

    def test_the_publish_page_says_the_steps_changed_when_they_did(self):
        product = self.live()
        products.edit(product, graph=reduce_over_t("max", units="degC"))
        text = self.soup(reverse("products_publish", args=[product.pk])).get_text(" ", strip=True)
        self.assertIn("Its steps changed", text)

    def test_publishing_a_draft_whose_digest_changed_says_every_output_is_made_again(self):
        product = self.live()
        self.change_range(product)

        soup = self.soup(reverse("products_publish", args=[product.pk]))
        text = soup.get_text(" ", strip=True)
        self.assertIn("makes its 1 output again", text)
        self.assertIn("When it runs changed", text)
        self.assertNotIn("workflow or fixed arguments", text)
        self.client.post(reverse("products_publish", args=[product.pk]))

        product.refresh_from_db()
        self.assertFalse(products.has_draft(product))
        self.assertEqual(product.arguments["range"], ["2026-01-02T00:00:00Z", "2026-01-04T00:00:00Z"])

    def test_more_than_a_hundred_units_need_confirming_and_are_run_once_confirmed(self):
        product = self.product()
        many = [{"product": product.pk, "n": n} for n in range(101)]
        with mock.patch("georiva.processing.products.unit_list.units", return_value=many):
            soup = self.soup(reverse("products_publish", args=[product.pk]))
            self.assertIn("Yes, run 101 units", soup.get_text(" ", strip=True))
            with mock.patch("georiva.processing.products.unit_list.run_units") as run:
                self.client.post(reverse("products_publish", args=[product.pk]), {"confirm": "1"})
        product.refresh_from_db()
        self.assertEqual(product.state, DerivedProduct.State.LIVE)
        self.assertEqual(len(run.call_args.kwargs["only"]), 101)


class AddressOfAReadProductTests(AdminTestCase):
    """A product others read keeps its address name and catalog: they name it by them (#1078)."""

    def setUp(self):
        super().setUp()
        self.normal = self.product()
        self.other = Catalog.objects.create(
            organisation=self.organisation, name="Other", slug="other", file_format="geotiff"
        )
        self.url = reverse("products_settings_step", args=[self.normal.pk, "outputs"])
        self.answers = {"name": "Mean", "slug": "t2m-mean", "catalog": self.catalog.pk}

    def reader(self, reads="models/t2m-mean"):
        return products.new_product(
            organisation=self.organisation,
            name="Max of mean",
            slug="max-of-mean",
            graph=reduce_over_t("max", collection_id=reads, units="degC"),
            arguments={"range": ["2026-01-01T00:00:00Z", "2026-01-04T00:00:00Z"]},
            output_catalog=self.catalog,
            output_variable="t2m",
        )

    def assertKept(self, reader):
        self.normal.refresh_from_db()
        self.assertEqual((self.normal.slug, self.normal.output_catalog), ("t2m-mean", self.catalog))
        self.assertEqual(products.inputs(products.edited(reader))[0].maker, self.normal)

    def test_the_address_name_and_catalog_are_refused_a_change_naming_the_reader(self):
        reader = self.reader()

        for change in ({"slug": "t2m-normal"}, {"catalog": self.other.pk}):
            with self.subTest(change):
                self.assertContains(self.client.post(self.url, {**self.answers, **change}), "Max of mean reads")
                self.assertKept(reader)

    def test_its_name_still_changes(self):
        self.reader()

        self.assertRedirects(self.client.post(self.url, self.answers), self.url)

        self.normal.refresh_from_db()
        self.assertEqual(self.normal.name, "Mean")

    def test_a_reader_whose_draft_only_reads_it_counts(self):
        reader = self.reader(reads="models/daily")
        products.publish(reader)
        products.edit(reader, graph=reduce_over_t("max", collection_id="models/t2m-mean", units="degC"))

        self.assertContains(self.client.post(self.url, {**self.answers, "slug": "t2m-normal"}), "Max of mean reads")
        self.assertKept(reader)

    def test_a_product_nothing_reads_takes_another_address_name(self):
        self.client.post(self.url, {**self.answers, "slug": "t2m-normal"})

        self.normal.refresh_from_db()
        self.assertEqual(self.normal.slug, "t2m-normal")

    def test_the_wizard_saving_its_draft_again_is_refused_it_too(self):
        reader = self.reader()

        with self.assertRaisesMessage(ValueError, "Max of mean reads"):
            self.product(slug="t2m-normal", into=self.normal)
        self.assertKept(reader)


class DiscardAdminTests(AdminTestCase):
    def test_discarding_a_draft_is_offered_as_the_destructive_action_it_is(self):
        product = self.live()
        products.edit(product, graph=reduce_over_t("max", units="degC"))
        button = self.soup(reverse("products_discard", args=[product.pk])).select_one('form button[type="submit"]')
        self.assertIn("no", button["class"])


class DeleteAdminTests(AdminTestCase):
    def test_deleting_asks_what_happens_to_its_outputs(self):
        product = self.live()
        url = reverse("products_delete", args=[product.pk])

        soup = self.soup(url)
        self.assertEqual({i["value"] for i in soup.select('input[name="outputs"]')}, {"keep", "retract"})
        self.client.post(url)
        self.assertTrue(DerivedProduct.objects.filter(pk=product.pk).exists())

    def test_kept_outputs_stay(self):
        product = self.live()
        collection = product.output_collection

        response = self.client.post(reverse("products_delete", args=[product.pk]), {"outputs": "keep"})

        self.assertRedirects(response, reverse("products_list"))
        self.assertFalse(DerivedProduct.objects.filter(pk=product.pk).exists())
        self.assertEqual(Item.objects.filter(collection=collection).count(), 1)

    def test_retracted_outputs_go(self):
        product = self.live()
        collection = product.output_collection

        self.client.post(reverse("products_delete", args=[product.pk]), {"outputs": "retract"})

        self.assertFalse(Collection.objects.filter(pk=collection.pk).exists())

    def test_a_product_another_reads_is_not_deleted_and_the_page_names_its_readers(self):
        first = self.live()
        second = products.new_product(
            organisation=self.organisation,
            name="Max of mean",
            slug="max-of-mean",
            graph=reduce_over_t("max", collection_id=f"models/{first.output_collection.slug}"),
            arguments={"range": ["2026-01-01T00:00:00Z", "2026-01-04T00:00:00Z"]},
            output_variable="t2m",
        )
        url = reverse("products_delete", args=[first.pk])

        soup = self.soup(url)
        readers = soup.select_one(".gr-product-readers")
        self.assertIsNotNone(readers.select_one(f'a[href="{reverse("products_page", args=[second.pk])}"]'))
        self.assertIsNone(soup.select_one('button[type="submit"]'))
        response = self.client.post(url, {"outputs": "keep"})
        self.assertEqual(response.status_code, 200)
        self.assertTrue(DerivedProduct.objects.filter(pk=first.pk).exists())
        with self.assertRaises(ValueError):
            products.delete(first, keep_outputs=True)

    def test_deleting_needs_the_delete_permission(self):
        product = self.product()
        self.member("view_derivedproduct", "change_derivedproduct", "publish_derivedproduct")

        self.assertRefused(self.client.post(reverse("products_delete", args=[product.pk]), {"outputs": "keep"}))
        self.assertTrue(DerivedProduct.objects.filter(pk=product.pk).exists())


def previewing(test):
    """Previews kept in a folder of ``test``'s own, each made where it is asked for."""
    tmp = tempfile.mkdtemp()
    test.addCleanup(shutil.rmtree, tmp, ignore_errors=True)
    override = override_settings(
        STORAGES={
            **settings.STORAGES,
            "georiva-previews": {
                "BACKEND": "django.core.files.storage.FileSystemStorage",
                "OPTIONS": {"location": tmp},
            },
        }
    )
    override.enable()
    test.addCleanup(override.disable)
    storage.forget_buckets()
    made = mock.patch.object(preview_task, "delay", side_effect=lambda **kw: preview_task.apply(kwargs=kw))
    made.start()
    test.addCleanup(made.stop)


class PreviewAdminTests(AdminTestCase):
    def setUp(self):
        super().setUp()
        previewing(self)

    def test_the_workflow_offers_a_preview_up_to_each_step(self):
        product = self.product()

        soup = self.soup(reverse("products_workflow", args=[product.pk]))

        links = [a["href"] for a in soup.select(".gr-product-step__preview")]
        base = reverse("products_preview", args=[product.pk])
        self.assertEqual(links, [f"{base}?step=load", f"{base}?step=season", f"{base}?step=reduce"])

    def test_a_preview_is_run_then_drawn_with_its_value_range_unit_and_resolution(self):
        product = self.product()
        url = reverse("products_preview", args=[product.pk])

        soup = self.soup(url)
        self.assertIsNotNone(soup.select_one('form[method="post"] button[type="submit"]'))
        self.assertIsNone(soup.select_one("#gr-preview-map"))

        response = self.client.post(url)
        self.assertEqual(response.status_code, 302)
        soup = self.soup(url)
        self.assertIsNotNone(soup.select_one("#gr-preview-map"))
        self.assertIn("degC", self.text(soup, ".gr-preview-facts"))
        self.assertIn("-1.15", self.text(soup, ".gr-preview-range"))
        self.assertIn("Full: 5 cells wide", self.text(soup, ".gr-preview-resolution"))
        config = json.loads(soup.select_one("#gr-preview-config").string)
        picture = self.client.get(config["image"])
        self.assertEqual((picture.status_code, picture["Content-Type"]), (200, "image/png"))

    def test_a_preview_being_computed_says_so_with_a_spinner_the_size_of_its_text(self):
        product = self.product()
        url = reverse("products_preview", args=[product.pk])
        with mock.patch.object(preview_task, "delay"):
            self.client.post(url)

        soup = self.soup(url)
        self.assertIsNotNone(soup.select_one(".gr-preview-waiting svg.gr-inline-spinner"))
        running = soup.select_one('.gr-preview-steps li[data-state="running"]')
        self.assertIsNotNone(running.select_one("svg.gr-inline-spinner"))

    def test_the_step_list_offers_a_preview_up_to_each_step(self):
        product = self.product()

        soup = self.soup(reverse("products_settings_step", args=[product.pk, "steps"]))

        links = [a["href"] for a in soup.select(".gr-product-step__preview")]
        base = reverse("products_preview", args=[product.pk])
        self.assertEqual(links, [f"{base}?step=load", f"{base}?step=season", f"{base}?step=reduce"])

    def test_the_preview_lists_every_step_saying_which_is_previewed(self):
        product = self.product()
        url = reverse("products_preview", args=[product.pk])
        self.client.post(f"{url}?step=load")

        soup = self.soup(url, step="reduce")

        steps = soup.select(".gr-preview-steps li")
        self.assertEqual([li["data-step"] for li in steps], ["load", "season", "reduce"])
        self.assertEqual([li["data-state"] for li in steps], ["done", "missing", "missing"])
        self.assertEqual(soup.select_one(".gr-preview-steps [aria-current]").parent["data-step"], "reduce")
        self.assertIn("step=load", steps[0].select_one("a")["href"])

    def test_moving_between_steps_already_previewed_computes_nothing(self):
        product = self.product()
        url = reverse("products_preview", args=[product.pk])
        self.client.post(f"{url}?step=load")
        self.client.post(url)

        with mock.patch.object(preview_task, "delay") as delay:
            for step in ("load", "reduce", "load"):
                soup = self.soup(url, step=step)
                self.assertIsNotNone(soup.select_one("#gr-preview-map"), step)
                self.client.post(f"{url}?step={step}")

        delay.assert_not_called()
        self.assertIn("3 times", self.text(self.soup(url, step="load"), ".gr-preview-facts"))

    @override_settings(GEORIVA_PREVIEW_MAX_WIDTH=2)
    def test_a_reduced_preview_says_so(self):
        product = self.product()
        url = reverse("products_preview", args=[product.pk])

        self.client.post(url)

        self.assertIn("Reduced", self.text(self.soup(url), ".gr-preview-resolution"))

    def test_while_it_runs_the_page_waits_on_its_state(self):
        product = self.product()
        url = reverse("products_preview", args=[product.pk])
        with mock.patch.object(preview_task, "delay"):
            self.client.post(url)

        waiting = self.soup(url).select_one("[data-preview-state]")
        state = self.client.get(waiting["data-preview-state"]).json()
        self.assertEqual(state, {"state": "running"})

    def test_previewing_needs_permission_to_change_it(self):
        product = self.product()
        self.member("view_derivedproduct")

        self.assertRefused(self.client.get(reverse("products_preview", args=[product.pk])))

    def test_who_may_only_see_a_product_reads_none_of_its_preview(self):
        product = self.product()
        key = previews.request(product, products.units(product)[0]).key
        self.member("view_derivedproduct")

        for name in ("state", "image", "areas"):
            self.assertRefused(self.client.get(reverse(f"products_preview_{name}", args=[product.pk, key])))

    def test_an_earlier_step_is_shown_when_a_later_ones_process_is_no_longer_installed(self):
        product = self.product()
        nodes = product.graph["process_graph"]
        nodes["reduce"].pop("result")
        nodes["gone"] = {"process_id": "no_such", "arguments": {"data": {"from_node": "reduce"}}, "result": True}
        product.save()
        url = reverse("products_preview", args=[product.pk])
        self.client.post(f"{url}?step=load")

        soup = self.soup(url, step="load")

        self.assertIsNotNone(soup.select_one("#gr-preview-map"))
        states = {li["data-step"]: li["data-state"] for li in soup.select(".gr-preview-steps li")}
        self.assertEqual((states["load"], states["gone"]), ("done", "missing"))
        self.assertIn("no_such", self.text(self.soup(url), ".help-critical"))

    def test_another_organisations_preview_is_not_found(self):
        other = make_organisation("uganda")
        catalog = Catalog.objects.create(organisation=other, name="Other", slug="other", file_format="geotiff")
        publish_daily(self.materializer, catalog)
        theirs = products.new_product(
            organisation=other,
            name="Theirs",
            slug="theirs",
            graph=reduce_over_t("mean", collection_id="other/daily"),
            arguments={"range": ["2026-01-01T00:00:00Z", "2026-01-04T00:00:00Z"]},
            output_variable="t2m",
        )
        key = previews.preview_key(theirs, products.units(theirs)[0])

        response = self.client.get(reverse("products_preview_image", args=[theirs.pk, key]))

        self.assertEqual(response.status_code, 404)
