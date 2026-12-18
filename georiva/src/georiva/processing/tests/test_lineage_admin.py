"""Following how products feed each other in the admin (ADR 0066 §23; #1026), through the Django test client.

The mean of ``kenya``'s daily temperature runs; "Maximum of the mean" reads what it makes.
Collection and product pages link what each is derived from and what uses it, the mean's
Inputs & outputs tab draws the whole chain, an output Item names the Items it was made
from, and a publish that would close a cycle says why it is refused.
"""

from django.urls import reverse

from georiva.processing import products

from .test_products_admin import AdminTestCase
from .workflow_data import RANGE, reduce_over_t


class LineageAdminTestCase(AdminTestCase):
    def setUp(self):
        super().setUp()
        self.mean = self.live()
        self.maximum = products.new_product(
            organisation=self.organisation,
            name="Maximum of the mean",
            slug="max-of-mean",
            graph=reduce_over_t("max", collection_id="models/t2m-mean", units="degC"),
            arguments={"range": RANGE},
            output_catalog=self.catalog,
            output_variable="t2m",
        )

    def link(self, soup, url):
        return soup.select_one(f'a[href="{url}"]')


class ProductChainTests(LineageAdminTestCase):
    def test_inputs_and_outputs_draws_the_whole_chain_from_the_data(self):
        soup = self.soup(reverse("products_neighbours", args=[self.maximum.pk]))
        chain = soup.select_one(".gr-product-chain")
        self.assertIsNotNone(chain)
        stages = [
            [self.text(node, ".gr-product-chain__name") for node in stage.select(".gr-product-chain__node")]
            for stage in chain.select(".gr-product-chain__stage")
        ]
        self.assertEqual(stages, [["Daily"], ["Mean temperature"], ["Maximum of the mean"]])
        self.assertIsNotNone(self.link(chain, reverse("collection_items_list", args=[self.collection.pk])))
        self.assertIsNotNone(self.link(chain, reverse("products_page", args=[self.mean.pk])))
        current = chain.select_one('.gr-product-chain__node[aria-current="true"]')
        self.assertEqual(self.text(current, ".gr-product-chain__name"), "Maximum of the mean")

    def test_a_product_reading_an_output_not_made_yet_is_used_by_its_maker(self):
        waiting = products.new_product(
            organisation=self.organisation,
            name="Range of the maximum",
            slug="range-of-max",
            graph=reduce_over_t("min", collection_id="models/max-of-mean", units="degC"),
            arguments={"range": RANGE},
            output_catalog=self.catalog,
            output_variable="t2m",
        )
        soup = self.soup(reverse("products_neighbours", args=[self.maximum.pk]))
        used_by = soup.select_one(".gr-product-used-by")
        self.assertIsNotNone(self.link(used_by, reverse("products_page", args=[waiting.pk])))
        derived_from = soup.select_one(".gr-product-inputs")
        self.assertIsNotNone(self.link(derived_from, reverse("products_page", args=[self.mean.pk])))

    def test_the_publish_page_says_why_a_cycle_is_refused(self):
        products.edit(self.mean, graph=reduce_over_t("mean", collection_id="models/max-of-mean", units="degC"))
        soup = self.soup(reverse("products_publish", args=[self.mean.pk]))
        text = soup.get_text(" ", strip=True)
        self.assertIn("close a cycle", text)
        self.assertIn("Mean temperature reads Maximum of the mean", text)
        self.assertIn("Maximum of the mean reads Mean temperature", text)
        self.assertIsNone(soup.select_one('form button[type="submit"]'))


class CollectionPageTests(LineageAdminTestCase):
    def test_a_products_output_is_derived_from_it_and_names_its_readers(self):
        soup = self.soup(reverse("collection_items_list", args=[self.mean.output_collection_id]))
        panel = soup.select_one(".ci-derived-products")
        self.assertIsNotNone(panel)
        derived_from = panel.select_one(".ci-derived-from")
        self.assertIsNotNone(self.link(derived_from, reverse("products_page", args=[self.mean.pk])))
        self.assertIsNotNone(
            self.link(derived_from, reverse("collection_items_list", args=[self.collection.pk])),
            "what the product reads is linked too",
        )
        used_by = panel.select_one(".gr-using-products")
        self.assertIsNotNone(self.link(used_by, reverse("products_page", args=[self.maximum.pk])))

    def test_published_data_is_derived_from_nothing_and_used_by_the_mean(self):
        soup = self.soup(reverse("collection_items_list", args=[self.collection.pk]))
        panel = soup.select_one(".ci-derived-products")
        self.assertIsNone(panel.select_one(".ci-derived-from"))
        self.assertIsNotNone(self.link(panel, reverse("products_page", args=[self.mean.pk])))


class ItemLineageTests(LineageAdminTestCase):
    def test_an_output_item_names_the_product_and_the_items_it_was_made_from(self):
        output = self.mean.output_collection.items.get()
        soup = self.soup(reverse("item_preview", args=[output.pk]))
        made = soup.select_one(".gr-item-lineage")
        self.assertIsNotNone(made)
        self.assertIsNotNone(self.link(made, reverse("products_page", args=[self.mean.pk])))
        for item in self.items:
            with self.subTest(item=item.time):
                self.assertIsNotNone(self.link(made, reverse("item_preview", args=[item.pk])))

    def test_an_input_item_names_what_was_made_from_it(self):
        output = self.mean.output_collection.items.get()
        soup = self.soup(reverse("item_preview", args=[self.items[0].pk]))
        made = soup.select_one(".gr-item-lineage")
        self.assertIsNotNone(self.link(made, reverse("item_preview", args=[output.pk])))

    def test_an_item_of_no_product_has_no_lineage(self):
        late = self.collection.items.order_by("-time").first()
        soup = self.soup(reverse("item_preview", args=[late.pk]))
        self.assertIsNone(soup.select_one(".gr-item-lineage"))
