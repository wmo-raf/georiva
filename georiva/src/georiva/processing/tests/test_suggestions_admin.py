"""Products suggested where the data is (ADR 0066 §22; #1023), through the Django test client.

``kenya`` has a daily collection of 2 m temperature that says what it measures. Core's
"Mean over a range", "Anomaly against a baseline" and "Trend over a range" fit it, and are
offered at the end of the pull feed wizard, on a feed's Derived products tab, on the
Collection page and on the empty products listing; a suggestion opens the product wizard with the data chosen.
"""

from unittest import mock

from bs4 import BeautifulSoup
from django.contrib.auth import get_user_model
from django.contrib.auth.models import Permission
from django.test import TestCase
from django.urls import reverse

from georiva.core.models import Catalog, Collection, Unit, Variable
from georiva.ingestion.models import PushFeed
from georiva.organisations.testing import dial_org, join_org, make_organisation
from georiva.processing import products
from georiva.processing.models import DerivedProduct
from georiva.processing.workflows.templates import template_catalogue
from georiva.sources.collection_definitions import CollectionDefinition, CollectionVariable
from georiva.sources.models import DataFeed, DataFeedCollectionLink
from georiva.sources.parameters import SourceKey

from .workflow_data import RANGE, reduce_over_t

User = get_user_model()

MEAN = "Mean over a range"
#: Core's templates a temperature fits: not the relative anomaly, which only a quantity measured from zero does.
FOR_TEMPERATURE = ["Anomaly against a baseline", "Areas above or below thresholds", MEAN, "Trend over a range"]


def _unit(symbol):
    return Unit.objects.get_or_create(symbol=symbol, defaults={"name": symbol})[0]


class SuggestionsAdminTestCase(TestCase):
    def setUp(self):
        dial_org(self.client, "kenya")
        self.organisation = make_organisation("kenya")
        self.admin = User.objects.create_superuser("admin", "admin@test.com", "pw")
        self.client.force_login(self.admin)
        self.catalog = Catalog.objects.create(
            organisation=self.organisation, name="Models", slug="models", file_format="geotiff"
        )
        self.collection = Collection.objects.create(
            catalog=self.catalog, name="Daily", slug="daily", time_resolution="daily"
        )
        self.variable = Variable.objects.create(
            collection=self.collection,
            name="2 m temperature",
            slug="t2m",
            source_unit=_unit("K"),
            unit=_unit("degC"),
            standard_name="air_temperature",
        )

    def soup(self, url):
        response = self.client.get(url)
        self.assertEqual(response.status_code, 200, url)
        return BeautifulSoup(response.content, "html.parser")

    def suggested(self, soup):
        return [
            card.select_one(".gr-object-card__name").get_text(strip=True)
            for card in soup.select(".gr-suggested-products > li")
        ]

    def card(self, soup, name):
        found = [
            card
            for card in soup.select(".gr-suggested-products > li")
            if card.select_one(".gr-object-card__name").get_text(strip=True) == name
        ]
        self.assertEqual(len(found), 1, name)
        return found[0]

    def fits(self, card):
        return " ".join(card.select_one(".gr-suggested-fits").get_text().split())

    def create_links(self, soup):
        return [a["href"] for a in soup.select(".gr-suggested-products a.button")]

    def using(self, soup):
        return [a.get_text(strip=True) for a in soup.select(".gr-using-products .gr-object-card__name a")]

    def product(self, name="Mean temperature", slug="t2m-mean"):
        return products.new_product(
            organisation=self.organisation,
            name=name,
            slug=slug,
            graph=reduce_over_t("mean"),
            arguments={"range": RANGE},
            output_variable="t2m",
        )

    def member(self, *codenames):
        user = User.objects.create_user("member", "m@test.com", "pw")
        join_org(user, "kenya")
        user.user_permissions.add(Permission.objects.get(codename="access_admin"))
        user.user_permissions.add(
            *Permission.objects.filter(content_type__app_label="georivaprocessing", codename__in=codenames)
        )
        self.client.force_login(user)
        return user


class FeedTabTests(SuggestionsAdminTestCase):
    def setUp(self):
        super().setUp()
        self.feed = DataFeed.objects.create(name="Feed", catalog=self.catalog)
        DataFeedCollectionLink.objects.create(data_feed=self.feed, collection=self.collection, definition_key="daily")
        self.url = reverse("feed_derived_products", args=[self.feed.pk])

    def test_a_pull_feeds_page_has_a_derived_products_tab(self):
        soup = self.soup(reverse("data_feed_detail", kwargs={"pk": self.feed.pk}))
        self.assertIn(self.url, [a["href"] for a in soup.select("a")])

    def test_it_lists_the_products_reading_its_collections_then_the_suggestions(self):
        self.product()
        soup = self.soup(self.url)
        self.assertEqual(self.using(soup), ["Mean temperature"])
        self.assertEqual(self.suggested(soup), FOR_TEMPERATURE)

    def test_with_no_product_reading_it_says_so(self):
        soup = self.soup(self.url)
        self.assertIn("No derived product reads", soup.select_one(".gr-feed-products-using").get_text())

    def test_a_template_already_made_for_the_variable_is_no_longer_suggested(self):
        products.from_template(
            template_catalogue.get("core:mean-over-range"),
            organisation=self.organisation,
            name="Mean temperature",
            slug="t2m-mean",
            inputs={"load": self.variable},
            arguments={"range": RANGE},
        )
        soup = self.soup(self.url)
        self.assertEqual(self.using(soup), ["Mean temperature"])
        self.assertEqual(self.suggested(soup), [t for t in FOR_TEMPERATURE if t != MEAN])

    def test_a_push_feed_has_the_tab_too_with_the_same_core_suggestions(self):
        pushed = Catalog.objects.create(organisation=self.organisation, name="WRF", slug="wrf", file_format="netcdf")
        collection = Collection.objects.create(catalog=pushed, name="Hourly", slug="hourly")
        Variable.objects.create(
            collection=collection,
            name="T2",
            slug="t2",
            source_unit=_unit("K"),
            unit=_unit("K"),
            standard_name="air_temperature",
        )
        push = PushFeed.objects.create(catalog=pushed, name="WRF push", valid_time_format="YYYYMMDD")
        url = reverse("push_feed_derived_products", args=[push.pk])
        self.assertIn(url, [a["href"] for a in self.soup(reverse("push_feed_page", args=[push.pk])).select("a")])
        self.assertEqual(self.suggested(self.soup(url)), FOR_TEMPERATURE)

    def test_another_organisations_feed_is_not_found(self):
        other = Catalog.objects.create(
            organisation=make_organisation("uganda"), name="O", slug="o", file_format="geotiff"
        )
        feed = DataFeed.objects.create(name="Theirs", catalog=other)
        self.assertEqual(self.client.get(reverse("feed_derived_products", args=[feed.pk])).status_code, 404)

    def test_someone_who_may_not_add_products_is_shown_suggestions_without_a_button(self):
        self.member("view_derivedproduct")
        soup = self.soup(self.url)
        self.assertEqual(self.suggested(soup), FOR_TEMPERATURE)
        self.assertEqual(self.create_links(soup), [])


class CollectionPageTests(SuggestionsAdminTestCase):
    def test_it_says_which_products_use_it_and_which_are_suggested(self):
        self.product()
        soup = self.soup(reverse("collection_items_list", args=[self.collection.pk]))
        panel = soup.select_one(".ci-derived-products")
        self.assertIsNotNone(panel)
        self.assertEqual(
            [h.get_text(strip=True) for h in panel.select("h3.ci-products-heading")], ["Used by", "Suggested"]
        )
        self.assertEqual(self.using(soup), ["Mean temperature"])
        self.assertEqual(self.suggested(soup), FOR_TEMPERATURE)

    def test_a_collection_nothing_fits_or_reads_has_no_panel(self):
        Variable.objects.filter(pk=self.variable.pk).update(standard_name="")
        soup = self.soup(reverse("collection_items_list", args=[self.collection.pk]))
        self.assertIsNone(soup.select_one(".ci-derived-products"))


class EmptyListingTests(SuggestionsAdminTestCase):
    def test_the_empty_listing_suggests_what_the_organisations_data_can_make(self):
        soup = self.soup(reverse("products_list"))
        self.assertEqual(self.suggested(soup), FOR_TEMPERATURE)

    def test_once_a_product_exists_the_listing_lists_it_instead(self):
        self.product()
        soup = self.soup(reverse("products_list"))
        self.assertEqual(self.suggested(soup), [])


class SuggestionStartsTheWizardTests(SuggestionsAdminTestCase):
    def test_a_variable_on_its_fits_line_opens_the_product_wizard_with_it_chosen(self):
        card = self.card(self.soup(reverse("products_list")), MEAN)
        [link] = [a["href"] for a in card.select(".gr-suggested-fits a")]
        response = self.client.get(link)
        self.assertRedirects(response, reverse("products_wizard", args=["inputs"]))
        soup = self.soup(reverse("products_wizard", args=["inputs"]))
        chosen = soup.select_one("select[name=load] option[selected]")
        self.assertEqual(chosen["value"], str(self.variable.pk))

    def test_create_opens_the_wizard_offering_only_what_fits_its_input(self):
        Variable.objects.create(
            collection=self.collection, name="Cloud cover", slug="tcc", source_unit=_unit("1"), unit=_unit("1")
        )
        card = self.card(self.soup(reverse("products_list")), MEAN)
        self.assertRedirects(
            self.client.get(card.select_one("a.button")["href"]), reverse("products_wizard", args=["inputs"])
        )
        soup = self.soup(reverse("products_wizard", args=["inputs"]))
        self.assertEqual([g["label"] for g in soup.select("select[name=load] optgroup")], ["Fits this input"])
        offered = [o["value"] for o in soup.select("select[name=load] option") if o["value"]]
        self.assertEqual(offered, [str(self.variable.pk)])

    def test_a_variable_the_organisation_may_not_read_is_not_chosen(self):
        other = Catalog.objects.create(
            organisation=make_organisation("uganda"), name="O", slug="o", file_format="geotiff"
        )
        hidden = Collection.objects.create(catalog=other, name="Theirs", slug="theirs", visibility="private")
        theirs = Variable.objects.create(
            collection=hidden,
            name="t",
            slug="t",
            source_unit=_unit("K"),
            unit=_unit("K"),
            standard_name="air_temperature",
        )
        self.client.get(
            reverse("products_new"), {"template": "core:mean-over-range", "input": "load", "variable": theirs.pk}
        )
        self.assertEqual(self.client.session["georiva_product_wizard"], {"template": "core:mean-over-range"})


class FeedWizardTests(SuggestionsAdminTestCase):
    """The pull feed wizard has no Derived Products step: it creates the feed and ends on what can be made."""

    MODEL = "datafeed"

    def definition(self, standard_name="air_temperature"):
        return CollectionDefinition(
            key="surface",
            name="Surface",
            time_resolution="daily",
            variables=(
                CollectionVariable(
                    key="t2m",
                    name="2 m temperature",
                    source_units="K",
                    output_units="degC",
                    source_variable=SourceKey(name="2t"),
                    standard_name=standard_name,
                ),
            ),
        )

    def provision(self, definition):
        session = self.client.session
        session[f"georiva_setup_wizard_{self.MODEL}"] = {
            "selected_collection_keys": ["surface"],
            "catalog_mode": "create",
            "new_catalog_name": "Surface",
            "new_catalog_slug": "surface",
            "new_catalog_format": "grib2",
            "new_feed_name": "Surface feed",
            "new_feed_interval": 360,
        }
        session.save()
        with (
            mock.patch("georiva.sources.views.get_child_model_by_name", return_value=DataFeed),
            mock.patch.object(DataFeed, "get_collection_definitions", return_value=[definition]),
        ):
            return self.client.get(reverse("wizard_provision", kwargs={"model_name": self.MODEL}))

    def test_the_collections_step_creates_the_feed_without_asking_for_products(self):
        session = self.client.session
        session[f"georiva_setup_wizard_{self.MODEL}"] = {"new_feed_name": "Surface feed", "new_feed_interval": 360}
        session.save()
        with (
            mock.patch("georiva.sources.views.get_child_model_by_name", return_value=DataFeed),
            mock.patch.object(DataFeed, "get_collection_definitions", return_value=[self.definition()]),
        ):
            response = self.client.post(
                reverse("wizard_step3_collections", kwargs={"model_name": self.MODEL}), {"collections": ["surface"]}
            )
        self.assertRedirects(
            response, reverse("wizard_provision", kwargs={"model_name": self.MODEL}), fetch_redirect_response=False
        )

    def test_it_ends_on_the_products_its_data_can_make_and_creates_none(self):
        response = self.provision(self.definition())
        feed = DataFeed.objects.get(name="Surface feed")
        self.assertRedirects(response, reverse("wizard_done", args=[feed.pk]))
        soup = self.soup(reverse("wizard_done", args=[feed.pk]))
        self.assertEqual(self.suggested(soup), FOR_TEMPERATURE)
        self.assertEqual(self.fits(self.card(soup, MEAN)), "Fits: 2 m temperature")
        self.assertFalse(DerivedProduct.objects.exists())
        self.assertEqual(Variable.objects.get(collection__catalog__slug="surface").standard_name, "air_temperature")

    def test_with_nothing_to_suggest_it_ends_on_the_feeds_page(self):
        self.provision(self.definition(standard_name=""))
        feed = DataFeed.objects.get(name="Surface feed")
        response = self.client.get(reverse("wizard_done", args=[feed.pk]))
        self.assertRedirects(
            response, reverse("data_feed_detail", kwargs={"pk": feed.pk}), fetch_redirect_response=False
        )


class OneCardPerTemplateTests(SuggestionsAdminTestCase):
    """A template is one card wherever suggestions are shown, naming the Variables it fits there (S1–S4)."""

    def setUp(self):
        super().setUp()
        self.feed = DataFeed.objects.create(name="Feed", catalog=self.catalog)
        DataFeedCollectionLink.objects.create(data_feed=self.feed, collection=self.collection, definition_key="daily")
        self.hourly = Collection.objects.create(catalog=self.catalog, name="Hourly", slug="hourly")
        DataFeedCollectionLink.objects.create(data_feed=self.feed, collection=self.hourly, definition_key="hourly")
        self.extra = [
            Variable.objects.create(
                collection=self.hourly,
                name=name,
                slug=slug,
                source_unit=_unit("K"),
                unit=_unit("K"),
                standard_name="air_temperature",
            )
            for name, slug in (("Dew point", "d2m"), ("Skin temperature", "skt"), ("Soil temperature", "stl1"))
        ]
        self.url = reverse("feed_derived_products", args=[self.feed.pk])

    def made(self, variable, slug):
        return products.from_template(
            template_catalogue.get("core:mean-over-range"),
            organisation=self.organisation,
            name=f"Mean {variable.name}",
            slug=slug,
            inputs={"load": variable},
            arguments={"range": RANGE},
        )

    def test_a_feeds_tab_shows_each_template_once_for_all_its_collections(self):
        soup = self.soup(self.url)
        self.assertEqual(self.suggested(soup), FOR_TEMPERATURE)
        self.assertEqual(self.fits(self.card(soup, MEAN)), "Fits: 2 m temperature, Dew point and 2 more")

    def test_two_fits_of_one_name_are_told_apart_by_their_collections(self):
        """CHIRPS Monthly's and Dekadal's are both "Precipitation"."""
        self.extra[0].name = self.variable.name
        self.extra[0].save(update_fields=["name"])
        card = self.card(self.soup(self.url), MEAN)
        named = f"{self.variable.name} ({self.collection.name}), {self.variable.name} (Hourly)"
        self.assertEqual(self.fits(card), f"Fits: {named} and 2 more")
        titles = [a["title"] for a in card.select(".gr-suggested-fits a")]
        self.assertEqual(titles[1], f"{self.catalog.name} › Hourly › {self.variable.name}")
        self.assertIn("Skin temperature", card.select_one(".gr-suggested-fits span[title]")["title"])

    def test_each_variable_named_starts_the_wizard_with_it(self):
        links = [a["href"] for a in self.card(self.soup(self.url), MEAN).select(".gr-suggested-fits a")]
        self.assertEqual(len(links), 2)
        self.assertIn(f"variable={self.variable.pk}", links[0])
        self.assertIn(f"variable={self.extra[0].pk}", links[1])

    def test_create_offers_the_feeds_data_first(self):
        other = Collection.objects.create(catalog=self.catalog, name="Elsewhere", slug="elsewhere")
        theirs = Variable.objects.create(
            collection=other,
            name="Air",
            slug="air",
            source_unit=_unit("K"),
            unit=_unit("K"),
            standard_name="air_temperature",
        )
        self.client.get(self.card(self.soup(self.url), MEAN).select_one("a.button")["href"])
        soup = self.soup(reverse("products_wizard", args=["inputs"]))
        offered = [int(o["value"]) for o in soup.select("select[name=load] option") if o["value"]]
        self.assertEqual(offered[-1], theirs.pk)
        self.assertEqual(set(offered[:-1]), {self.variable.pk, *(v.pk for v in self.extra)})

    def test_a_used_template_stays_while_a_variable_is_left_and_says_who_uses_it(self):
        used = self.made(self.variable, "t2m-mean")
        card = self.card(self.soup(self.url), MEAN)
        self.assertEqual(self.fits(card), "Fits: Dew point, Skin temperature and 1 more")
        said = card.select_one(".gr-suggested-used")
        self.assertIn("Already used by 1 product", said.get_text(" ", strip=True))
        self.assertEqual([a["href"] for a in said.select("a")], [reverse("products_page", args=[used.pk])])

    def test_a_template_every_variable_of_which_is_used_is_not_suggested(self):
        for index, variable in enumerate([self.variable, *self.extra]):
            self.made(variable, f"mean-{index}")
        self.assertNotIn(MEAN, self.suggested(self.soup(self.url)))

    def test_the_collection_page_shows_each_template_once_for_that_collection(self):
        soup = self.soup(reverse("collection_items_list", args=[self.hourly.pk]))
        self.assertEqual(self.suggested(soup), FOR_TEMPERATURE)
        self.assertEqual(self.fits(self.card(soup, MEAN)), "Fits: Dew point, Skin temperature and 1 more")

    def test_the_empty_listing_shows_each_template_once(self):
        soup = self.soup(reverse("products_list"))
        self.assertEqual(self.suggested(soup), FOR_TEMPERATURE)
        self.assertEqual(self.fits(self.card(soup, MEAN)), "Fits: 2 m temperature, Dew point and 2 more")
