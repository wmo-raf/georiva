"""Every address the Connect panel gives for a private collection carries the key (#1084).

A client pasting one is anonymous: without the key it is told the collection does
not exist. The addresses are asked here as such a client would ask them, with a
real key in the placeholder's place.
"""

import re
from datetime import UTC, datetime
from html import unescape

from django.test import Client, TestCase, override_settings

from georiva.accounts.models import ApiKey
from georiva.core.models import Asset, Collection, Item
from georiva.organisations.provisioning import provision_organisation
from georiva.organisations.testing import make_org_tree
from georiva.organisations.tests.factories import add_member, make_user

HOST = "kenya.georiva.test"
ORIGIN = f"http://{HOST}"


@override_settings(GEORIVA_BASE_DOMAIN="georiva.test", ALLOWED_HOSTS=["*"])
class PrivateConnectAddressTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        cls.organisation = provision_organisation(name="Kenya Met", slug="kenya")
        from georiva.pages.datasets.models import DatasetsIndexPage

        cls.index = DatasetsIndexPage.objects.descendant_of(cls.organisation.site.root_page).get()
        tree = make_org_tree(cls.organisation)
        cls.catalog = tree["catalog"]
        cls.collection = tree["collection"]
        cls.variable = tree["variable"]
        cls.item = tree["item"]
        Asset.objects.filter(item=cls.item).update(format=Asset.Format.COG)
        Collection.objects.filter(pk=cls.collection.pk).update(visibility=Collection.Visibility.PRIVATE)
        cls.member = make_user("connect-key-member")
        add_member(cls.member, cls.organisation)
        _, cls.secret = ApiKey.objects.mint(user=cls.member, name="a web map")
        cls.edr = f"{ORIGIN}/api/edr/collections/{cls.catalog.slug}.{cls.collection.slug}/"
        cls.stac = f"{ORIGIN}/api/stac/collections/{cls.catalog.slug}/{cls.collection.slug}/{cls.variable.slug}/"

    def setUp(self):
        self.client.defaults["HTTP_HOST"] = HOST
        self.client.force_login(self.member)

    def _panel(self):
        response = self.client.get(f"{self.index.url}{self.catalog.slug}/{self.collection.slug}/")
        self.assertEqual(response.status_code, 200)
        body = response.content.decode()
        panel = body[body.index('<div class="gr-connect">') :]
        return panel[: panel.index('<div class="gr-sidepanel-backdrop"')]

    def _guide(self, name):
        panel = self._panel()
        guide = panel[panel.index(f'id="grHowto-{name}"') :]
        return unescape(guide[: guide.index("</template>")])

    def _copied(self):
        return [unescape(url) for url in re.findall(r'data-copy="([^"]+)"', self._panel())]

    def assertAnswersAnOutsideClient(self, url):
        self.assertIn("YOUR_KEY", url)
        path = url.replace("YOUR_KEY", self.secret).removeprefix(ORIGIN)
        self.assertEqual(Client(HTTP_HOST=HOST).get(path).status_code, 200, url)

    def test_every_copied_address_carries_the_key(self):
        copied = self._copied()
        self.assertEqual(len(copied), 5)  # STAC, WMTS and its Capabilities, XYZ, EDR
        for url in copied:
            self.assertIn("api_key=YOUR_KEY", url)

    def test_the_catalogue_addresses_answer_once_the_key_is_filled_in(self):
        for url in self._copied():
            if url.startswith(f"{ORIGIN}/api/"):
                with self.subTest(url=url):
                    self.assertAnswersAnOutsideClient(url)

    def test_the_web_map_examples_fetch_their_times_with_the_key(self):
        for has_runs in (False, True):
            if has_runs:
                Item.objects.filter(pk=self.item.pk).update(reference_time=datetime(2026, 1, 1, tzinfo=UTC))
            guide = self._guide("xyz")
            fetched = re.findall(r'const EDR = "([^"]+)"', guide)
            self.assertEqual(len(fetched), 2)  # Leaflet and MapLibre
            for url in fetched:
                with self.subTest(has_runs=has_runs, url=url):
                    self.assertAnswersAnOutsideClient(url)
            self.assertEqual(guide.count(self.edr), guide.count(f"{self.edr}?api_key=YOUR_KEY"))

    def test_the_curl_examples_carry_the_key(self):
        for name in ("edr", "stac"):
            with self.subTest(guide=name):
                (url,) = re.findall(rf'curl "({ORIGIN}[^"]+)"', self._guide(name))
                self.assertAnswersAnOutsideClient(url)

    def test_the_edr_guide_says_where_the_key_comes_from(self):
        self.assertIn("Replace YOUR_KEY with an API key", self._guide("edr"))

    def test_the_open_links_leave_the_placeholder_out(self):
        # They are followed in this browser, whose session already lets the member in.
        # A key that is no key is refused before the session is looked at (ADR 0014).
        links = [unescape(url) for url in re.findall(r'<a href="([^"]+)" class="gr-api-pill-btn"', self._panel())]
        self.assertEqual(len(links), 4)
        for url in links:
            with self.subTest(url=url):
                self.assertNotIn("YOUR_KEY", url)
                if url.startswith(f"{ORIGIN}/api/"):
                    self.assertEqual(self.client.get(url.removeprefix(ORIGIN)).status_code, 200)

    def test_a_private_variable_of_shapes_carries_the_key_too(self):
        Asset.objects.filter(item=self.item).update(format=Asset.Format.GEOJSON, media_type="application/geo+json")
        self.assertEqual(self._copied(), [f"{self.stac}?api_key=YOUR_KEY"])
