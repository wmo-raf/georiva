"""An admin chooses a Collection's Timeseries route on its edit form (ADR 0058)."""

from django.test import TestCase

from georiva.core.models import Collection


class TimeseriesRouteFieldTests(TestCase):
    def test_the_collection_form_offers_the_route_direct_by_default(self):
        form_class = Collection.edit_handler.bind_to_model(Collection).get_form_class()
        field = form_class.base_fields["timeseries_route"]

        self.assertEqual(field.label, "Timeseries route")
        self.assertEqual([label for _, label in field.choices], ["Direct", "Full Zarr"])
        self.assertEqual(Collection._meta.get_field("timeseries_route").default, "direct")
