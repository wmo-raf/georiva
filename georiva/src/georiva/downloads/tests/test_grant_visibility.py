"""A Download grant lets its holder see the ``private`` collection it reaches (ADR 0057 §3).

This amends ADR 0014: ``private`` is now served to members *and* to the holders
of a live grant reaching it. Every plane asks ``visible_to``, so each is proven
here by asking it over HTTP: STAC, the dataset pages, the Tile gateway, EDR, WMTS
capabilities, the runs API and analysis time series. What
the grant does *not* do is proven alongside: the organisation's other private
collections still do not exist for the grantee, ``internal`` still exists for no
one, and an ended grant shows nothing.
"""

from datetime import timedelta

from django.urls import reverse
from django.utils import timezone

from georiva.core.models import Collection, Variable
from georiva.organisations.tests.factories import make_user
from georiva.organisations.tests.test_private_visibility import (
    INTERNAL_SLUG,
    PRIVATE_SLUG,
    PUBLIC_SLUG,
    PrivateTierTestCase,
)
from georiva.organisations.tests.test_tile_gateway import titiler_uri

from .test_grants import grant

#: A second private collection of Kenya's, which no grant names.
OTHER_PRIVATE_SLUG = "other-private"


class GrantVisibilityTestCase(PrivateTierTestCase):
    @classmethod
    def setUpTestData(cls):
        super().setUpTestData()
        cls.partner = make_user("university-partner")
        cls.private = cls.kenya_tree[Collection.Visibility.PRIVATE]
        cls.other_private = Collection.objects.create(
            catalog=cls.kenya_tree["catalog"],
            name=OTHER_PRIVATE_SLUG,
            slug=OTHER_PRIVATE_SLUG,
            visibility=Collection.Visibility.PRIVATE,
        )
        unit = cls.private["variable"].unit
        Variable.objects.create(
            collection=cls.other_private,
            name=OTHER_PRIVATE_SLUG,
            slug=OTHER_PRIVATE_SLUG,
            source_unit=unit,
            unit=unit,
            value_min=0,
            value_max=50,
        )

    def stac_ids(self):
        response = self.client.get(reverse("stac:collection-list", args=["forecast"]))
        self.assertEqual(response.status_code, 200)
        return {c["id"].split("/")[0] for c in response.json()["collections"]}

    def stac_detail_status(self, slug):
        return self.client.get(reverse("stac:collection-detail", args=["forecast", slug, slug])).status_code

    def dates_status(self, slug):
        return self.client.get(
            reverse("datasets:collection-available-dates", args=["forecast", slug]),
            {"level": "years", "variable": slug},
        ).status_code

    def tile_status(self, slug):
        return self.client.get(reverse("tile_auth"), HTTP_X_ORIGINAL_URI=titiler_uri(slug)).status_code


class AGranteeSeesTheGrantedCollectionTests(GrantVisibilityTestCase):
    def setUp(self):
        super().setUp()
        grant(self.partner, self.private["collection"])
        self.login(self.partner)

    def test_stac_lists_it_and_only_it_beside_the_public_one(self):
        self.assertEqual(self.stac_ids(), {PUBLIC_SLUG, PRIVATE_SLUG})

    def test_stac_serves_it(self):
        self.assertEqual(self.stac_detail_status(PRIVATE_SLUG), 200)

    def test_stac_does_not_serve_the_organisations_other_private_collection(self):
        self.assertEqual(self.stac_detail_status(OTHER_PRIVATE_SLUG), 404)

    def test_stac_does_not_serve_internal(self):
        self.assertEqual(self.stac_detail_status(INTERNAL_SLUG), 404)

    def test_the_catalog_document_links_to_it(self):
        response = self.client.get(reverse("stac:catalog-detail", args=["forecast"]))
        hrefs = " ".join(link["href"] for link in response.json()["links"] if link["rel"] == "child")
        self.assertIn(PRIVATE_SLUG, hrefs)
        self.assertNotIn(OTHER_PRIVATE_SLUG, hrefs)

    def test_the_dataset_pages_answer_for_it(self):
        self.assertEqual(self.dates_status(PRIVATE_SLUG), 200)

    def test_the_dataset_pages_do_not_answer_for_the_other_private_collection(self):
        self.assertEqual(self.dates_status(OTHER_PRIVATE_SLUG), 404)

    def test_the_tile_gateway_lets_its_tiles_through(self):
        self.assertEqual(self.tile_status(PRIVATE_SLUG), 204)

    def test_the_tile_gateway_refuses_the_other_private_collection(self):
        self.assertEqual(self.tile_status(OTHER_PRIVATE_SLUG), 403)

    def test_the_tile_gateway_refuses_internal(self):
        self.assertEqual(self.tile_status(INTERNAL_SLUG), 403)


class AGranteeSeesItOnTheOtherPlanesTests(GrantVisibilityTestCase):
    """EDR, WMTS capabilities, the runs API and analysis read ``visible_to`` too."""

    def setUp(self):
        super().setUp()
        grant(self.partner, self.private["collection"])
        self.login(self.partner)

    def edr_ids(self):
        response = self.client.get(reverse("edr:collection-list"))
        self.assertEqual(response.status_code, 200)
        return {c["id"].partition("forecast.")[2] for c in response.json()["collections"]}

    def edr_status(self, slug):
        return self.client.get(reverse("edr:collection-detail", args=[f"forecast.{slug}"])).status_code

    def test_edr_lists_and_serves_it_but_not_the_other_private_collection(self):
        self.assertEqual(self.edr_ids(), {PUBLIC_SLUG, PRIVATE_SLUG})
        self.assertEqual(self.edr_status(PRIVATE_SLUG), 200)
        self.assertEqual(self.edr_status(OTHER_PRIVATE_SLUG), 404)

    def wmts_layers(self):
        from georiva.accounts.models import ApiKey

        _, secret = ApiKey.objects.mint(user=self.partner, name="qgis")
        response = self.client.get(reverse("wmts:capabilities", args=["kenya"]), {"api_key": secret})
        self.assertEqual(response.status_code, 200)
        return response.content.decode()

    def test_wmts_capabilities_offer_its_layer_but_not_the_other_private_collections(self):
        document = self.wmts_layers()
        self.assertIn(PRIVATE_SLUG, document)
        self.assertNotIn(OTHER_PRIVATE_SLUG, document)
        self.assertNotIn(INTERNAL_SLUG, document)

    def runs_status(self, slug):
        return self.client.get(reverse("run-list", args=["forecast", slug])).status_code

    def test_the_runs_api_answers_for_it_but_not_the_other_private_collection(self):
        self.assertEqual(self.runs_status(PRIVATE_SLUG), 200)
        self.assertEqual(self.runs_status(OTHER_PRIVATE_SLUG), 404)

    def timeseries_status(self, slug):
        return self.client.get(
            reverse("timeseries:point"), {"variable": f"forecast/{slug}/{slug}", "lon": "36.8", "lat": "-1.3"}
        ).status_code

    def test_a_timeseries_is_accepted_for_it_but_not_the_other_private_collection(self):
        self.assertNotEqual(self.timeseries_status(PRIVATE_SLUG), 400)
        self.assertEqual(self.timeseries_status(OTHER_PRIVATE_SLUG), 400)


class WhichGrantsConferVisibilityTests(GrantVisibilityTestCase):
    def test_an_api_key_grantee_sees_it(self):
        from georiva.accounts.models import ApiKey

        grant(self.partner, self.private["collection"])
        _, secret = ApiKey.objects.mint(user=self.partner, name="script")
        response = self.client.get(
            reverse("stac:collection-detail", args=["forecast", PRIVATE_SLUG, PRIVATE_SLUG]),
            HTTP_AUTHORIZATION=f"Bearer {secret}",
        )
        self.assertEqual(response.status_code, 200)

    def test_a_grant_on_a_variable_shows_its_collection(self):
        grant(self.partner, self.private["variable"])
        self.login(self.partner)
        self.assertEqual(self.stac_detail_status(PRIVATE_SLUG), 200)

    def test_a_grant_on_the_catalog_shows_every_private_collection_but_not_internal(self):
        grant(self.partner, self.kenya_tree["catalog"])
        self.login(self.partner)
        self.assertEqual(self.stac_ids(), {PUBLIC_SLUG, PRIVATE_SLUG, OTHER_PRIVATE_SLUG})

    def test_an_ended_grant_shows_nothing(self):
        grant(self.partner, self.private["collection"], ends_at=timezone.now() - timedelta(seconds=1))
        self.login(self.partner)
        self.assertEqual(self.stac_detail_status(PRIVATE_SLUG), 404)
        self.assertEqual(self.tile_status(PRIVATE_SLUG), 403)

    def test_a_grant_from_another_organisation_shows_nothing_here(self):
        grant(self.partner, self.uganda_tree[Collection.Visibility.PRIVATE]["collection"])
        self.login(self.partner)
        self.assertEqual(self.stac_ids(), {PUBLIC_SLUG})

    def test_a_grant_on_an_internal_collection_shows_nothing(self):
        grant(self.partner, self.kenya_tree[Collection.Visibility.INTERNAL]["collection"])
        self.login(self.partner)
        self.assertEqual(self.stac_detail_status(INTERNAL_SLUG), 404)

    def test_no_grant_shows_nothing(self):
        self.login(self.partner)
        self.assertEqual(self.stac_ids(), {PUBLIC_SLUG})
