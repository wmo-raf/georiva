"""What a derivation attempt's failure rolls up under on the dashboard (ADR 0033)."""

from django.test import TestCase
from django.urls import reverse

from georiva.organisations.testing import make_organisation
from georiva.processing.models import DerivationAttemptFinished, DerivedProduct


class DerivationFailureGroupTests(TestCase):
    def test_it_groups_under_the_product_it_came_from_named_and_linked(self):
        product = DerivedProduct.objects.create(
            organisation=make_organisation(), name="Mean temperature", slug="t2m-mean", graph={}
        )
        event = DerivationAttemptFinished(origin=product.engine_type, recipe_type=product.engine_type)

        group = event.failure_group()

        self.assertEqual(
            (group.key, group.label, group.url),
            (product.engine_type, "Mean temperature", reverse("products_runs", args=[product.pk])),
        )

    def test_without_an_origin_it_groups_under_its_engine_type(self):
        event = DerivationAttemptFinished(origin="", recipe_type="product:7")
        self.assertEqual(event.failure_group_key(), "product:7")

    def test_a_product_that_is_gone_is_labelled_by_its_engine_type_with_no_link(self):
        group = DerivationAttemptFinished(origin="product:999999", recipe_type="product:999999").failure_group()
        self.assertEqual((group.label, group.url), ("product:999999", None))
