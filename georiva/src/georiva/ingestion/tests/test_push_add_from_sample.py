"""A push feed adds a collection or a file variable after setup, from a new sample file (ADR 0061 §6)."""

import json
import threading
from importlib import import_module
from io import BytesIO
from unittest.mock import MagicMock, patch

import numpy as np
import xarray as xr
from django.conf import settings
from django.contrib.auth import get_user_model
from django.contrib.messages import get_messages
from django.db import connection
from django.test import Client, TestCase, TransactionTestCase

from georiva.core.models import Catalog, Collection, Unit, Variable
from georiva.core.provisioning import passthrough_sources
from georiva.ingestion.add_from_sample import SESSION_KEY
from georiva.ingestion.derived_variables import primary_source_name
from georiva.ingestion.models import PushFeed
from georiva.organisations.models import Organisation
from georiva.organisations.testing import dial_org, make_organisation

User = get_user_model()


def _plugin(names=("2t", "10u", "10v"), file_format="grib2"):
    plugin = MagicMock()
    plugin.name = file_format
    plugin.list_variables.return_value = [{"name": n, "long_name": f"{n} long", "units": "K"} for n in names]
    plugin.forecast_evidence.return_value = ""
    info = MagicMock()
    info.data = xr.DataArray(np.array([[-5.0, 45.0]]), dims=("y", "x"))
    plugin.open_variable.return_value.__enter__.return_value = info
    return plugin


def _assignment(name, collection_idx=0, **overrides):
    return {
        "variable_name": name,
        "long_name": f"{name} long",
        "units": "K",
        "source_symbol": "K",
        "unit_id": Unit.objects.get(symbol="K").pk,
        "unit_create": "",
        "value_min": 200.0,
        "value_max": 330.0,
        "collection_idx": collection_idx,
        **overrides,
    }


class AddFromSampleBase(TestCase):
    is_forecast = False

    def setUp(self):
        self.user = User.objects.create_superuser("adder", "a@x.com", "pw")
        dial_org(self.client)
        self.client.force_login(self.user)
        self.catalog = Catalog.objects.create(
            organisation=make_organisation(), name="NWP", slug="nwp", file_format="grib2"
        )
        self.feed = PushFeed.objects.create(
            catalog=self.catalog, name="Surface", valid_time_format="CONTENT", is_forecast=self.is_forecast
        )
        self.surface = Collection.objects.create(catalog=self.catalog, name="Surface", slug="surface")
        self.feed.mark_collections(retain_past_forecasts=False)
        self.kelvin = Unit.objects.get(symbol="K")
        Variable.objects.create(
            collection=self.surface,
            slug="2t",
            name="2m temperature",
            unit=self.kelvin,
            source_unit=self.kelvin,
            sources=passthrough_sources("2t"),
        )
        self.base = f"/admin/push-feeds/{self.feed.pk}/settings/add-from-sample/"
        self.collections_page = f"/admin/push-feeds/{self.feed.pk}/settings/collections/"

    def scan(self, plugin):
        sample = BytesIO(b"fake")
        sample.name = "20250115.grib2"
        with patch("georiva.ingestion.upload_wizard_views.format_registry") as registry:
            registry.get_for_file.return_value = plugin
            return self.client.post(self.base + "scan/", {"sample_file": sample}).json()

    def pick(self, names):
        return self.client.post(self.base, {"selected_variables_json": json.dumps(list(names))})

    def save(self, collections, assignments):
        return self.client.post(
            self.base + "collections/",
            {"collections_json": json.dumps(collections), "assignments_json": json.dumps(assignments)},
        )

    def messages(self, response):
        return [str(m) for m in get_messages(response.wsgi_request)]


class SampleFileTests(AddFromSampleBase):
    def test_the_page_renders_under_the_collections_step(self):
        response = self.client.get(self.base)
        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "Add from a sample file")
        self.assertContains(response, self.base + "scan/")

    def test_only_the_variables_the_feed_does_not_read_yet_are_offered(self):
        data = self.scan(_plugin())
        self.assertEqual([v["name"] for v in data["variables"]], ["10u", "10v"])
        self.assertEqual(data["already_read"], ["2t"])

    def test_a_sample_of_another_format_is_refused(self):
        data = self.scan(_plugin(file_format="netcdf"))
        self.assertIn("error", data)
        self.assertIn("GRIB", data["error"])
        self.assertNotIn(SESSION_KEY, self.client.session)

    def test_a_sample_the_feed_reads_whole_offers_nothing(self):
        data = self.scan(_plugin(names=("2t",)))
        self.assertIn("error", data)

    def test_only_an_offered_variable_can_be_picked(self):
        self.scan(_plugin())
        response = self.pick(["2t"])
        self.assertEqual(response.status_code, 200)
        self.assertIn("Invalid selection data — please try again.", self.messages(response))
        self.assertFalse(Variable.objects.filter(slug="10u").exists())

    def test_picking_goes_on_to_the_collections(self):
        self.scan(_plugin())
        response = self.pick(["10u"])
        self.assertRedirects(response, self.base + "collections/", fetch_redirect_response=False)
        page = self.client.get(self.base + "collections/")
        self.assertEqual(page.status_code, 200)
        self.assertContains(page, "10u")

    def test_the_collections_page_without_a_pick_goes_back_to_the_sample(self):
        response = self.client.get(self.base + "collections/")
        self.assertRedirects(response, self.base, fetch_redirect_response=False)


class SaveTests(AddFromSampleBase):
    def setUp(self):
        super().setUp()
        self.scan(_plugin())
        self.pick(["10u", "10v"])

    def test_variables_are_added_to_an_existing_collection(self):
        response = self.save([{"existing_id": self.surface.pk}], [_assignment("10u"), _assignment("10v", long_name="")])
        self.assertRedirects(response, self.collections_page, fetch_redirect_response=False)
        added = {primary_source_name(v): v for v in self.surface.variables.all()}
        self.assertEqual(set(added), {"2t", "10u", "10v"})
        self.assertEqual(added["10u"].slug, "10u")
        self.assertEqual(added["10u"].name, "10u long")
        self.assertEqual(added["10u"].unit, self.kelvin)
        self.assertEqual(added["10u"].served_range, (200.0, 330.0))
        self.assertTrue(any("10u long (Surface)" in m for m in self.messages(response)))
        self.assertNotIn(str(self.feed.pk), self.client.session.get(SESSION_KEY, {}))

    def test_a_new_collection_is_created_with_its_variables(self):
        response = self.save([{"name": "Winds"}], [_assignment("10u"), _assignment("10v")])
        self.assertRedirects(response, self.collections_page, fetch_redirect_response=False)
        winds = Collection.objects.get(catalog=self.catalog, slug="winds")
        self.assertEqual(winds.name, "Winds")
        self.assertEqual({primary_source_name(v) for v in winds.variables.all()}, {"10u", "10v"})
        self.assertTrue(any("new collection Winds" in m for m in self.messages(response)))

    def test_a_new_collections_time_resolution_is_asked_for_and_kept(self):
        page = self.client.get(self.base + "collections/")
        self.assertContains(page, '<option value="daily">Daily</option>', html=True)

        self.save([{"name": "Winds", "slug": "winds", "time_resolution": "daily"}], [_assignment("10u")])

        self.assertEqual(Collection.objects.get(slug="winds").time_resolution, "daily")

    def test_a_new_collection_whose_slug_the_catalog_has_is_refused(self):
        response = self.save([{"name": "Surface"}], [_assignment("10u")])
        self.assertEqual(response.status_code, 200)
        self.assertEqual(Collection.objects.filter(catalog=self.catalog).count(), 1)
        self.assertFalse(Variable.objects.filter(slug="10u").exists())

    def test_a_new_collection_whose_name_makes_no_slug_is_refused_once(self):
        response = self.save([{"name": "የዝናብ መጠን"}], [_assignment("10u")])
        self.assertEqual(len([m for m in self.messages(response) if "የዝናብ መጠን" in m]), 1)
        self.assertEqual(len(self.messages(response)), 1)
        self.assertEqual(Collection.objects.filter(catalog=self.catalog).count(), 1)

    def test_a_slug_the_collection_has_already_is_made_free(self):
        # A hand-made variable took the slug the new file variable would get.
        Variable.objects.create(
            collection=self.surface,
            slug="10u",
            name="Something else",
            unit=self.kelvin,
            source_unit=self.kelvin,
            sources=[],
        )
        response = self.save([{"existing_id": self.surface.pk}], [_assignment("10u")])
        self.assertRedirects(response, self.collections_page, fetch_redirect_response=False)
        added = next(v for v in self.surface.variables.all() if primary_source_name(v) == "10u")
        self.assertEqual(added.slug, "10u-2")
        self.assertEqual(Variable.objects.get(collection=self.surface, slug="10u").name, "Something else")

    def test_a_variable_the_sample_did_not_offer_is_refused(self):
        response = self.save([{"existing_id": self.surface.pk}], [_assignment("2t")])
        self.assertEqual(response.status_code, 200)
        self.assertEqual(self.surface.variables.count(), 1)

    def test_another_catalogs_collection_is_refused(self):
        other = Catalog.objects.create(organisation=self.catalog.organisation, name="O", slug="o", file_format="grib2")
        foreign = Collection.objects.create(catalog=other, name="Foreign", slug="foreign")
        response = self.save([{"existing_id": foreign.pk}], [_assignment("10u")])
        self.assertEqual(response.status_code, 200)
        self.assertFalse(foreign.variables.exists())

    def test_a_wind_speed_is_added_from_the_two_components(self):
        speed = _assignment(
            "",
            long_name="Wind speed",
            derived={"transform": "vector_magnitude", "u_source": "10u", "v_source": "10v"},
            value_min=0.0,
            value_max=50.0,
        )
        response = self.save([{"existing_id": self.surface.pk}], [_assignment("10u"), _assignment("10v"), speed])
        self.assertRedirects(response, self.collections_page, fetch_redirect_response=False)
        wind = Variable.objects.get(collection=self.surface, slug="wind-speed")
        self.assertEqual(wind.transform_type, Variable.TransformType.VECTOR_MAGNITUDE)

    def test_nothing_is_saved_when_one_variable_is_wrong(self):
        response = self.save(
            [{"existing_id": self.surface.pk}],
            [_assignment("10u"), _assignment("10v", value_min=10.0, value_max=1.0)],
        )
        self.assertEqual(response.status_code, 200)
        self.assertEqual(self.surface.variables.count(), 1)


class SubmittedTwiceTests(AddFromSampleBase):
    """A double click sends the form twice, both loaded with the session before the first
    submission cleared it (#1075)."""

    def setUp(self):
        super().setUp()
        self.scan(_plugin())
        self.pick(["10u", "10v"])

    def save_twice(self, collections, assignments):
        loaded = self.client.session[SESSION_KEY]
        first = self.save(collections, assignments)
        self.assertRedirects(first, self.collections_page, fetch_redirect_response=False)
        session = self.client.session
        session[SESSION_KEY] = loaded
        session.save()
        return self.save(collections, assignments)

    def slugs(self):
        return sorted(Variable.objects.filter(collection__catalog=self.catalog).values_list("slug", flat=True))

    def test_the_second_submission_adds_nothing(self):
        response = self.save_twice([{"existing_id": self.surface.pk}], [_assignment("10u"), _assignment("10v")])
        self.assertEqual(self.slugs(), ["10u", "10v", "2t"])
        self.assertRedirects(response, self.collections_page, fetch_redirect_response=False)
        self.assertIn("'Surface' already reads 10u, 10v, so nothing more was added.", self.messages(response))
        self.assertNotIn(str(self.feed.pk), self.client.session.get(SESSION_KEY, {}))

    def test_the_second_submission_of_a_new_collection_adds_nothing(self):
        response = self.save_twice([{"name": "Winds"}], [_assignment("10u"), _assignment("10v")])
        self.assertEqual(self.slugs(), ["10u", "10v", "2t"])
        self.assertEqual(Collection.objects.filter(catalog=self.catalog).count(), 2)
        self.assertRedirects(response, self.collections_page, fetch_redirect_response=False)

    def test_the_second_submission_of_a_wind_speed_alone_adds_nothing(self):
        speed = _assignment(
            "",
            long_name="Wind speed",
            derived={"transform": "vector_magnitude", "u_source": "10u", "v_source": "10v"},
        )
        response = self.save_twice([{"existing_id": self.surface.pk}], [speed])
        self.assertEqual(self.slugs(), ["2t", "wind-speed"])
        self.assertRedirects(response, self.collections_page, fetch_redirect_response=False)


class SubmittedAtOnceTests(TransactionTestCase):
    """Two submissions running at the same moment: needs two connections, hence real transactions."""

    def _fixture_teardown(self):
        # No flush: it would take the migrations' data with it (see
        # core/tests/test_item_delete_races_asset_write.py). The test removes what it made.
        pass

    def setUp(self):
        self.user = User.objects.create_superuser("race-1075", "race@x.com", "pw")
        self.addCleanup(User.objects.filter(pk=self.user.pk).delete)
        central = Organisation.objects.get(site__is_default_site=True)
        self.catalog = Catalog.objects.create(organisation=central, name="Race", slug="race-1075", file_format="grib2")
        self.addCleanup(Catalog.objects.filter(pk=self.catalog.pk).delete)
        self.feed = PushFeed.objects.create(catalog=self.catalog, name="Race", valid_time_format="CONTENT")
        self.surface = Collection.objects.create(catalog=self.catalog, name="Surface", slug="surface")

    def _client(self):
        client = Client(raise_request_exception=False)
        client.force_login(self.user)
        session = client.session
        scanned = [{"name": "10u", "long_name": "10u long", "units": "K"}]
        session[SESSION_KEY] = {
            str(self.feed.pk): {"scanned": scanned, "variables": scanned, "selected_variable_names": ["10u"]}
        }
        session.save()
        self.addCleanup(import_module(settings.SESSION_ENGINE).SessionStore(session.session_key).delete)
        return client

    def test_two_submissions_at_once_create_each_variable_once(self):
        from georiva.ingestion import upload_wizard_views

        provision, both_saving = upload_wizard_views.provision_variables, threading.Barrier(2)

        def provision_together(*args, **kwargs):
            # Lets both past every check before either writes, unless one is made to wait for the other.
            try:
                both_saving.wait(2)
            except threading.BrokenBarrierError:
                pass
            return provision(*args, **kwargs)

        form = {
            "collections_json": json.dumps([{"existing_id": self.surface.pk}]),
            "assignments_json": json.dumps([_assignment("10u")]),
        }
        statuses = []

        def submit(client):
            try:
                url = f"/admin/push-feeds/{self.feed.pk}/settings/add-from-sample/collections/"
                statuses.append(client.post(url, form).status_code)
            finally:
                connection.close()

        with patch.object(upload_wizard_views, "provision_variables", provision_together):
            threads = [threading.Thread(target=submit, args=(self._client(),)) for _ in range(2)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(20)

        self.assertEqual(statuses, [302, 302])
        self.assertEqual([v.slug for v in self.surface.variables.all()], ["10u"])


class ForecastFeedTests(AddFromSampleBase):
    is_forecast = True

    def test_a_new_collection_is_a_forecast_and_keeps_what_the_feeds_collections_keep(self):
        self.scan(_plugin())
        self.pick(["10u"])
        self.save([{"name": "Winds"}], [_assignment("10u")])
        winds = Collection.objects.get(catalog=self.catalog, slug="winds")
        self.assertTrue(winds.is_forecast)
        self.assertFalse(winds.retain_past_forecasts)
