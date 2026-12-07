"""Where a Collection's download access is changed, over HTTP (ADR 0057 §9, ADR 0059).

The Catalog and Collection edit pages carried an Access tab that summarised a
node's download access. Those pages are gone; the Collection page says the
effective setting (``core/tests/test_collection_page_fixed_fields.py``) and
links to the node on the Download access page, which is the only place the setting
is changed and where its grants and downloads are read
(``test_data_access_page.py``, ``test_grants.py``, ``test_download_log.py``).
What is held here is the link: that it opens the Download access page at the node.
"""

from django.urls import reverse

from georiva.downloads.summary import manage_url
from georiva.organisations.tests.factories import grant_everything

from .test_data_access_page import RESTRICTED, DataAccessTestCase
from .test_gate import build_catalog, build_collection


class DataAccessLinkTestCase(DataAccessTestCase):
    """Kenya's "archive" catalog is Restricted; its "station-obs" collection inherits it."""

    @classmethod
    def setUpTestData(cls):
        super().setUpTestData()
        grant_everything(cls.admin)
        cls.archive = build_catalog(cls.kenya, "archive", access=RESTRICTED)
        cls.station_obs = build_collection(cls.archive, "station-obs")

    def setUp(self):
        super().setUp()
        self.login(self.admin)

    def initial_node(self, url):
        return self.client.get(url).context["data_access_config"]["initialNode"]


class CollectionPageLinkTests(DataAccessLinkTestCase):
    def link(self, collection):
        response = self.client.get(reverse("collection_items_list", args=[collection.pk]))
        self.assertEqual(response.status_code, 200)
        url = response.context["data_access_url"]
        self.assertContains(response, f'href="{url}"')
        return url

    def test_its_link_selects_the_collection_on_the_data_access_page(self):
        initial = self.initial_node(self.link(self.station_obs))

        self.assertEqual(initial["ref"], f"collection:{self.station_obs.pk}")
        self.assertEqual(initial["path"], [f"catalog:{self.archive.pk}"])
        self.assertEqual(self.client.get(initial["detailUrl"]).context["node"], self.station_obs)

    def test_the_page_it_opens_says_the_setting_comes_from_the_catalog(self):
        initial = self.initial_node(self.link(self.station_obs))

        self.assertContains(self.client.get(initial["detailUrl"]), "inherited from")

    def test_the_page_it_opens_says_a_collections_own_setting_is_set_here(self):
        initial = self.initial_node(self.link(self.licensed))

        self.assertContains(self.client.get(initial["detailUrl"]), "set here")


class CatalogLinkTests(DataAccessLinkTestCase):
    def test_a_catalogs_address_selects_the_catalog(self):
        initial = self.initial_node(manage_url(self.archive))

        self.assertEqual((initial["ref"], initial["path"]), (f"catalog:{self.archive.pk}", []))


class DataAccessPageInitialNodeTests(DataAccessLinkTestCase):
    def test_another_organisations_node_selects_nothing(self):
        page = self.client.get(reverse("data_access"), {"node": f"catalog:{self.uganda_catalog.pk}"})

        self.assertIsNone(page.context["data_access_config"]["initialNode"])

    def test_no_node_selects_nothing(self):
        page = self.client.get(reverse("data_access"))

        self.assertIsNone(page.context["data_access_config"]["initialNode"])
