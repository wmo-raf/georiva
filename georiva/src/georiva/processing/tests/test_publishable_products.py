"""Products that run but could not be published, and one that cannot run but was not said so (#1078, bugs 17 to 19)."""

from datetime import timedelta

from django.core.exceptions import ValidationError
from django.urls import reverse

from georiva.core.models import Item
from georiva.processing import products
from georiva.processing.models import DerivedProduct

from .test_products_admin import AdminTestCase
from .workflow_data import RANGE, reduce_over_t


class RunsWithoutAForecastTests(AdminTestCase):
    """A reanalysis or hindcast: its Items are of runs, and it is not marked a forecast."""

    def setUp(self):
        super().setUp()
        for item in Item.objects.filter(collection=self.collection):
            Item.objects.filter(pk=item.pk).update(reference_time=item.time - timedelta(hours=6))

    def make(self, run_mode, span, **arguments):
        return products.new_product(
            organisation=self.organisation,
            name="Reader",
            slug="reader",
            graph=reduce_over_t("mean", temporal_extent={"from_parameter": span}, units="degC"),
            arguments=arguments,
            run_mode=run_mode,
            output_variable="t2m",
        )

    def test_the_publish_page_of_a_product_per_arrival_says_why_it_cannot_be(self):
        product = self.make(DerivedProduct.RunMode.PER_ARRIVAL, "period")

        page = self.soup(reverse("products_publish", args=[product.pk]))

        self.assertIn("Daily holds model runs", page.get_text(" ", strip=True))

    def test_so_does_its_preview_page(self):
        product = self.make(DerivedProduct.RunMode.PER_ARRIVAL, "period")

        page = self.soup(reverse("products_preview", args=[product.pk]))

        self.assertIn("Daily holds model runs", page.get_text(" ", strip=True))

    def test_a_product_over_a_range_is_refused_too(self):
        product = self.make(DerivedProduct.RunMode.FIXED, "range", range=RANGE)

        with self.assertRaises(ValidationError) as refused:
            products.validate(product)

        self.assertIn("Daily holds model runs", " ".join(refused.exception.messages))
