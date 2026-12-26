"""The wizard's last steps (ADR 0066 §12, §21, §25): the product is saved as a draft once its outputs are
named, previewed up to any step from the Preview step and the Steps page's cards, then published the way its
Publish page publishes — the units counted, and more than a hundred confirmed — or kept as a draft, or
discarded."""

import json
from unittest import mock

from django.core.exceptions import ValidationError
from django.urls import reverse

from georiva.processing import previews, products
from georiva.processing.models import DerivationRun, DerivedProduct
from georiva.processing.tasks import preview_task
from georiva.processing.views import publishing

from .test_product_drafts_admin import previewing
from .test_products_admin import AdminTestCase


def url(step):
    return reverse("products_wizard", args=[step])


class DraftTests(AdminTestCase):
    def test_naming_its_outputs_saves_it_as_a_draft_and_goes_to_its_preview(self):
        self.walk_to_publish()
        product = DerivedProduct.objects.get(organisation=self.organisation, slug="t2m-mean")
        self.assertEqual((product.state, product.published_digest), (DerivedProduct.State.DRAFT, ""))

    def test_going_back_changes_the_same_draft(self):
        self.walk_to_publish()
        self.client.post(url("outputs"), {"name": "Mean again", "slug": "t2m-mean-2", "catalog": self.catalog.pk})
        self.client.post(url("schedule"), {"start": "2026-01-02", "end": "2026-01-04"})
        self.client.get(url("preview"))

        (product,) = DerivedProduct.objects.filter(organisation=self.organisation)
        self.assertEqual((product.name, product.slug), ("Mean again", "t2m-mean-2"))
        self.assertEqual(product.arguments["range"][0], "2026-01-02T00:00:00Z")

    def test_discarding_it_deletes_the_draft_and_starts_again(self):
        self.walk_to_publish()
        response = self.client.post(url("publish"), {"action": "discard"})
        self.assertRedirects(response, reverse("products_list"))
        self.assertFalse(DerivedProduct.objects.exists())
        self.assertRedirects(self.client.get(url("outputs")), reverse("products_new"))


class PublishTests(AdminTestCase):
    def test_the_last_step_says_how_many_units_will_run(self):
        self.walk_to_publish()
        self.assertIn("runs 1 unit", self.text(self.soup(url("publish")), ".gr-product-plan"))

    def test_more_than_a_hundred_units_are_confirmed_first(self):
        self.walk_to_publish()
        with mock.patch.object(publishing, "CONFIRM_ABOVE", 0):
            soup = self.soup(url("publish"))
            self.assertIsNotNone(soup.select_one('input[name="confirm"]'))

            refused = self.client.post(url("publish"), {"action": "publish"})
            self.assertEqual(refused.status_code, 200)
            product = DerivedProduct.objects.get(slug="t2m-mean")
            self.assertEqual(product.state, DerivedProduct.State.DRAFT)
            self.assertFalse(DerivationRun.objects.exists())

            self.client.post(url("publish"), {"action": "publish", "confirm": "1"})
        product.refresh_from_db()
        self.assertEqual(product.state, DerivedProduct.State.LIVE)

    def test_one_that_cannot_be_published_says_why_and_may_still_be_kept_as_a_draft(self):
        self.walk_to_publish()
        product = DerivedProduct.objects.get(slug="t2m-mean")
        with mock.patch.object(products.checks, "validate", side_effect=ValidationError(["It is broken"])):
            soup = self.soup(url("publish"))
            self.assertIn("It is broken", self.text(soup, ".help-critical"))
            self.assertIsNone(soup.select_one('button[value="publish"]'))
        self.assertRedirects(
            self.client.post(url("publish"), {"action": "draft"}), reverse("products_page", args=[product.pk])
        )


class WizardPreviewTests(AdminTestCase):
    def setUp(self):
        super().setUp()
        previewing(self)

    def test_the_preview_step_previews_up_to_each_step(self):
        self.walk_to_publish()
        product = DerivedProduct.objects.get(slug="t2m-mean")
        soup = self.soup(url("preview"))
        steps = [li["data-step"] for li in soup.select(".gr-preview-steps li")]
        self.assertEqual(steps, ["load", "season", "reduce"])

        self.assertEqual(self.client.post(f"{url('preview')}?step=season").status_code, 302)
        soup = self.soup(url("preview"), step="season")
        self.assertIn("degC", self.text(soup, ".gr-preview-facts"))
        config = json.loads(soup.select_one("#gr-preview-config").string)
        self.assertEqual(self.client.get(config["image"]).status_code, 200)
        self.assertEqual(DerivedProduct.objects.get().pk, product.pk)

    def test_a_preview_that_cannot_be_queued_says_why_instead_of_waiting(self):
        self.walk_to_publish()
        with mock.patch.object(preview_task, "delay", side_effect=ConnectionError("Redis is unreachable")):
            self.client.post(url("preview"))
        soup = self.soup(url("preview"))
        self.assertIsNone(soup.select_one("[data-preview-state]"))
        self.assertIn("Redis is unreachable", self.text(soup, ".help-critical"))

    def test_the_steps_cards_link_to_the_preview_once_it_is_saved(self):
        self.start()
        self.client.post(url("inputs"), {"load": self.variable.pk})
        self.assertEqual(self.soup(url("steps")).select(".gr-product-step__preview"), [])

        self.walk_to_publish()
        links = [a["href"] for a in self.soup(url("steps")).select(".gr-product-step__preview")]
        self.assertEqual(links, [f"{url('preview')}?step={step}" for step in ("load", "season", "reduce")])

    def test_a_step_with_no_dataset_yet_is_said_on_steps_not_a_server_error(self):
        self.walk_to_publish()
        self.client.post(url("steps"), {"action": "remove:load"})
        self.client.post(reverse("products_wizard_steps_add"), {"key": "load_collection", "lane": "", "at": "0"})

        for step in ("preview", "publish"):
            response = self.client.get(url(step), follow=True)

            self.assertRedirects(response, url("steps"))
            self.assertIn("no dataset yet", " ".join(str(m) for m in response.context["messages"]))


class WhoMayPreviewTests(AdminTestCase):
    """Who may add a product previews the one their wizard is making, and no other (ADR 0066 §26)."""

    def setUp(self):
        super().setUp()
        previewing(self)
        self.member("add_derivedproduct")

    def test_who_may_add_but_not_change_sees_the_preview_they_ran(self):
        self.walk_to_publish()
        with mock.patch.object(preview_task, "delay"):
            self.client.post(url("preview"))
        waiting = self.soup(url("preview")).select_one("[data-preview-state]")
        self.assertEqual(self.client.get(waiting["data-preview-state"]).json(), {"state": "running"})

    def test_the_picture_of_the_preview_they_ran_is_theirs_to_see(self):
        self.walk_to_publish()
        self.client.post(url("preview"))
        config = json.loads(self.soup(url("preview")).select_one("#gr-preview-config").string)
        self.assertEqual(self.client.get(config["image"]).status_code, 200)

    def test_the_draft_of_another_is_not(self):
        theirs = self.product(slug="theirs", name="Theirs")
        key = previews.request(theirs, products.units(theirs)[0]).key
        self.walk_to_publish()

        for name in ("state", "image", "areas"):
            self.assertRefused(self.client.get(reverse(f"products_preview_{name}", args=[theirs.pk, key])))
        self.assertRefused(self.client.get(reverse("products_preview", args=[theirs.pk])))
