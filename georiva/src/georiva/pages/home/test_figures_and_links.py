"""The home page's figures, its latest catalogs and its featured cards: only what the visitor can open (#1084)."""

import re
from datetime import UTC, datetime

from django.test import TestCase, override_settings

from georiva.core.models import Catalog, Collection, Item
from georiva.organisations.provisioning import provision_organisation
from georiva.organisations.testing import make_org_tree
from georiva.organisations.tests.factories import add_member, make_user
from georiva.pages.datasets.models import DatasetsIndexPage
from georiva.pages.home.models import FeaturedCatalog, HomePage

Visibility = Collection.Visibility


@override_settings(GEORIVA_BASE_DOMAIN="georiva.test", ALLOWED_HOSTS=["*"])
class HomePageCase(TestCase):
    @classmethod
    def setUpTestData(cls):
        cls.organisation = provision_organisation(name="Kenya Met", slug="kenya")
        cls.home = HomePage.objects.get(pk=cls.organisation.site.root_page_id)

    def setUp(self):
        self.client.defaults["HTTP_HOST"] = "kenya.georiva.test"

    def tree(self, slug, *, visibility=Visibility.PUBLIC, got_data=None, covers_to=None):
        """A catalog of one collection holding one item, which arrived on ``got_data``."""
        tree = make_org_tree(self.organisation, slug=slug)
        Collection.objects.filter(pk=tree["collection"].pk).update(visibility=visibility, time_end=covers_to)
        if got_data:
            Item.objects.filter(pk=tree["item"].pk).update(created=got_data)
        return tree

    def body(self):
        response = self.client.get("/")
        self.assertEqual(response.status_code, 200)
        return response.content.decode()

    def figure(self, label):
        """The figure printed over ``label`` in the stats bar."""
        found = re.search(
            rf'<span class="gr-stat-value[^>]*>\s*([^<]*?)\s*</span>\s*'
            rf'<span class="gr-stat-label">\s*{label}\s*</span>',
            self.body(),
        )
        self.assertIsNotNone(found, label)
        return found.group(1)


class HomePageFigureTests(HomePageCase):
    def setUp(self):
        super().setUp()
        self.tree("rain", got_data=datetime(2026, 3, 1, tzinfo=UTC))
        self.tree("staff", visibility=Visibility.PRIVATE, got_data=datetime(2026, 4, 2, tzinfo=UTC))
        self.tree("inputs", visibility=Visibility.INTERNAL, got_data=datetime(2026, 5, 3, tzinfo=UTC))

    def test_a_visitor_is_told_of_public_collections_only(self):
        self.assertEqual(self.figure("Collections"), "1")

    def test_a_member_is_told_of_private_ones_too_and_never_of_internal_ones(self):
        member = make_user("asha")
        add_member(member, self.organisation)
        self.client.force_login(member)

        self.assertEqual(self.figure("Collections"), "2")
        self.assertEqual(self.figure("Last Updated"), "02 Apr 2026")

    def test_last_updated_is_when_a_collection_the_visitor_sees_last_got_data(self):
        self.assertEqual(self.figure("Last Updated"), "01 Mar 2026")

    def test_a_collection_of_an_inactive_catalog_is_not_counted(self):
        Catalog.objects.filter(slug="rain").update(is_active=False)

        self.assertEqual(self.figure("Collections"), "—")
        self.assertEqual(self.figure("Last Updated"), "—")


class LatestCatalogsTests(HomePageCase):
    def test_catalogs_are_ordered_by_the_data_the_visitor_can_see(self):
        self.tree("older", covers_to=datetime(2026, 1, 1, tzinfo=UTC))
        self.tree("newer", covers_to=datetime(2026, 2, 1, tzinfo=UTC))
        hidden = Collection.objects.create(
            catalog=Catalog.objects.get(slug="older"), name="Inputs", slug="inputs", visibility=Visibility.INTERNAL
        )
        Collection.objects.filter(pk=hidden.pk).update(time_end=datetime(2026, 3, 1, tzinfo=UTC))

        body = self.body()

        self.assertLess(body.index("kenya newer"), body.index("kenya older"))


class FeaturedCatalogTests(HomePageCase):
    def feature(self, catalog):
        FeaturedCatalog.objects.create(page=self.home, catalog=catalog)

    def featured_links(self):
        """Where the featured cards lead; None when the page has no featured section."""
        section = re.search(r'<section class="gr-section gr-section--alt">.*?</section>', self.body(), re.S)
        if section is None:
            return None
        return re.findall(r'<a href="([^"]+)"\s+class="gr-catalog-card', section.group())

    def test_a_card_leads_to_its_catalog_wherever_the_datasets_page_is(self):
        self.feature(self.tree("rain")["catalog"])
        index = DatasetsIndexPage.objects.descendant_of(self.home).get()
        index.slug = "data"
        index.save_revision().publish()

        (link,) = self.featured_links()

        self.assertEqual(self.client.get(link).status_code, 200, link)

    def test_an_inactive_catalog_has_no_card(self):
        self.feature(self.tree("rain")["catalog"])
        gone = self.tree("gone")["catalog"]
        self.feature(gone)
        Catalog.objects.filter(pk=gone.pk).update(is_active=False)

        (link,) = self.featured_links()

        self.assertTrue(link.endswith("/rain/"), link)

    def test_another_organisations_catalog_has_no_card(self):
        # Its page is a 404 on this portal.
        other = provision_organisation(name="Uganda Met", slug="uganda")
        self.feature(make_org_tree(other, slug="lakes")["catalog"])

        self.assertIsNone(self.featured_links())

    def test_with_no_card_to_show_there_is_no_section(self):
        gone = self.tree("gone")["catalog"]
        self.feature(gone)
        Catalog.objects.filter(pk=gone.pk).update(is_active=False)

        self.assertIsNone(self.featured_links())
