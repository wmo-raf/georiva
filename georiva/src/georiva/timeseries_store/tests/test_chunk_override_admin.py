"""An admin overrides a Timeseries store's tile on the Collection form (#915, ADR 0058).

Driven through the Collection editor, as an operator would. The store holds one
closed run over the tests' 10 × 10 grid, so the grid is known.
"""

from django.contrib.messages import get_messages
from django.test import TestCase
from django.urls import reverse
from wagtail.test.utils.form_data import inline_formset, nested_form_data, streamfield

from georiva.analysis.timeseries.tests import at
from georiva.core.models import Collection
from georiva.organisations.models import OrganisationMembership
from georiva.organisations.tests.factories import PASSWORD, grant_everything, make_user

from .support import FullZarrCollectionMixin

RUN = at(1, 0)
SOURCE = {"source_name": "t2", "vertical_dimension": "", "vertical_value": ""}


class ChunkOverrideAdminTests(FullZarrCollectionMixin, TestCase):
    def setUp(self):
        super().setUp()
        self.add_run(RUN, {at(1, 0): 10.0, at(1, 6): 20.0, at(1, 12): 30.0})
        self.close_run(RUN)
        user = grant_everything(make_user("amina"))
        OrganisationMembership.objects.create(
            user=user, organisation=self.organisation, role=OrganisationMembership.Role.ADMIN
        )
        self.client.login(username="amina", password=PASSWORD)

    def post(self, *, tile_height="", tile_width="", period="", forecast=True):
        collection, variable = self.collection, self.variable
        row = {
            "id": variable.pk,
            "name": variable.name,
            "slug": variable.slug,
            "is_active": "on",
            "description": "",
            "source_unit": variable.source_unit_id,
            "unit": variable.unit_id,
            "transform_type": variable.transform_type,
            "time_statistic": variable.time_statistic,
            "statistic_window": variable.statistic_window,
            "sources": streamfield([("primary", SOURCE)]),
        }
        data = nested_form_data(
            {
                "name": collection.name,
                "catalog": collection.catalog_id,
                "description": "",
                "bounds": "",
                "crs": collection.crs,
                "time_resolution": collection.time_resolution,
                "is_active": "on",
                "visibility": collection.visibility,
                "sort_order": 0,
                **({"is_forecast": "on"} if forecast else {}),
                "forecast_horizon_hours": "",
                "boundary_stats_levels": [],
                "timeseries_route": collection.timeseries_route,
                "timeseries_tile_height": tile_height,
                "timeseries_tile_width": tile_width,
                "timeseries_chunk_period": period,
                "slug": collection.slug,
                "variables": inline_formset([row], initial=1),
            }
        )
        return self.client.post(reverse("collection:edit", args=[collection.pk]), data)

    def errors(self, response) -> dict:
        self.assertEqual(response.status_code, 200)
        return {name: " ".join(messages) for name, messages in response.context["form"].errors.items()}

    def test_the_form_offers_the_override_blank_by_default(self):
        form = self.client.get(reverse("collection:edit", args=[self.collection.pk])).context["form"]

        for name in ("timeseries_tile_height", "timeseries_tile_width", "timeseries_chunk_period"):
            with self.subTest(name=name):
                self.assertIn(name, form.fields)
                self.assertFalse(form.fields[name].required)

    def test_a_tile_larger_than_the_grid_is_refused(self):
        errors = self.errors(self.post(tile_height=11, tile_width=5))

        self.assertIn("larger than the grid (10 × 10)", errors["timeseries_tile_height"])
        self.collection.refresh_from_db()
        self.assertIsNone(self.collection.timeseries_tile_height)

    def test_an_empty_tile_is_refused(self):
        errors = self.errors(self.post(tile_height=0, tile_width=5))

        self.assertIn("at least one cell", errors["timeseries_tile_height"])

    def test_a_tile_needs_both_its_sides(self):
        errors = self.errors(self.post(tile_height=5))

        self.assertIn("both", errors["timeseries_tile_width"])

    def test_a_forecast_collection_has_no_period_to_override(self):
        errors = self.errors(self.post(period="month"))

        self.assertIn("one run", errors["timeseries_chunk_period"])

    def test_a_period_the_cadence_cannot_be_stored_by_is_refused(self):
        Collection.objects.filter(pk=self.collection.pk).update(
            is_forecast=False, time_resolution=Collection.TimeResolution.MONTHLY
        )
        self.collection.refresh_from_db()

        errors = self.errors(self.post(period="day", forecast=False))

        self.assertIn("cannot be stored by day", errors["timeseries_chunk_period"])

    def test_an_accepted_override_far_from_the_target_saves_with_a_warning(self):
        response = self.post(tile_height=5, tile_width=4)

        self.assertEqual(response.status_code, 302)
        self.collection.refresh_from_db()
        self.assertEqual((self.collection.timeseries_tile_height, self.collection.timeseries_tile_width), (5, 4))
        warnings = [str(m) for m in get_messages(response.wsgi_request) if m.level_tag == "warning"]
        self.assertEqual(len(warnings), 1, warnings)
        self.assertIn("far from the 4–8 MB", warnings[0])
