"""An admin chooses a Collection's Timeseries route on its Timeseries tab (ADR 0058, ADR 0059)."""

from django.contrib.auth import get_user_model
from django.test import TestCase
from django.urls import reverse

from georiva.organisations.testing import dial_org, make_org_tree, make_organisation


class TimeseriesRouteFieldTests(TestCase):
    def test_the_tab_offers_the_route_direct_by_default(self):
        collection = make_org_tree(make_organisation())["collection"]
        dial_org(self.client)
        self.client.force_login(get_user_model().objects.create_superuser("root", "r@x.com", "pw"))

        response = self.client.get(reverse("collection_settings", args=[collection.pk, "timeseries"]))

        field = response.context["form"]["timeseries_route"]
        self.assertEqual([label for _, label in field.field.choices], ["Direct", "Full Zarr"])
        self.assertEqual(field.value(), "direct")
        html = response.content.decode()
        self.assertRegex(html, r'<input[^>]*name="timeseries_route"[^>]*value="direct"[^>]*checked')
