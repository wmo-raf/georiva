"""A collection's model runs, and which is the latest complete one (ADR 0026, ADR 0036).

A forecast client opens the newest run that has *finished arriving*. A run still
arriving must never be offered, and a run a late file reopened is not complete
again until it closes — the client falls back to the run before it.
"""

from datetime import UTC, datetime, timedelta
from urllib.parse import parse_qs, urlsplit

from django.db import connection
from django.test import TestCase
from django.test.utils import CaptureQueriesContext
from django.urls import reverse
from django_redis import get_redis_connection
from drf_spectacular.generators import SchemaGenerator

from georiva.api import urls as api_urls
from georiva.core.machine_plane.addresses import (
    render_config_token,
    titiler_encoded_preview_url,
    titiler_vector_preview_url,
)
from georiva.core.machine_plane.data_versions import data_versions_key, publish_asset
from georiva.core.machine_plane.remote_assets import timestep_field
from georiva.core.models import Asset, Catalog, Collection, Item, Unit, Variable
from georiva.ingestion.models import RunIngestion
from georiva.organisations.testing import dial_org, make_organisation

REF = datetime(2026, 9, 2, 0, 0, tzinfo=UTC)


class RunApiTests(TestCase):
    def setUp(self):
        dial_org(self.client)
        self.catalog = Catalog.objects.create(
            organisation=make_organisation(), name="Models", slug="models", file_format="grib2"
        )
        self.collection = self._collection("ifs-surface")

    def _collection(self, slug, visibility=Collection.Visibility.PUBLIC, is_forecast=True):
        return Collection.objects.create(
            catalog=self.catalog, name=slug, slug=slug, visibility=visibility, is_forecast=is_forecast
        )

    def _run(self, hours, status=RunIngestion.Status.CLOSED, collection=None, closed_by="declared_set", **extra):
        return RunIngestion.objects.create(
            collection=collection or self.collection,
            reference_time=REF + timedelta(hours=hours),
            status=status,
            closed_by=closed_by if status == RunIngestion.Status.CLOSED else "",
            **extra,
        )

    def _get(self, collection=None):
        slug = (collection or self.collection).slug
        return self.client.get(reverse("run-list", args=["models", slug]))

    def test_latest_complete_is_newest_closed_run(self):
        self._run(0)
        newest = self._run(12)
        body = self._get().json()
        self.assertEqual(body["latest_complete"]["reference_time"], newest.reference_time.isoformat())
        self.assertEqual(len(body["runs"]), 2)
        self.assertEqual(body["runs"][0]["reference_time"], newest.reference_time.isoformat())

    def test_run_still_arriving_is_not_latest_complete(self):
        done = self._run(0)
        self._run(12, status=RunIngestion.Status.OPEN)
        body = self._get().json()
        self.assertEqual(body["latest_complete"]["reference_time"], done.reference_time.isoformat())
        self.assertFalse(body["runs"][0]["complete"])
        self.assertTrue(body["runs"][1]["complete"])

    def test_reopened_run_falls_back_to_previous_complete_run(self):
        previous = self._run(0)
        late = self._run(12)
        RunIngestion.record_file(self.collection, late.reference_time)
        body = self._get().json()
        self.assertEqual(body["latest_complete"]["reference_time"], previous.reference_time.isoformat())
        reopened = body["runs"][0]
        self.assertFalse(reopened["complete"])
        self.assertEqual(reopened["revision"], 1)

    def test_no_complete_run_is_200_with_null(self):
        self._run(0, status=RunIngestion.Status.OPEN)
        response = self._get()
        self.assertEqual(response.status_code, 200)
        self.assertIsNone(response.json()["latest_complete"])

    def test_collection_without_runs_is_200_with_empty_list(self):
        body = self._get().json()
        self.assertEqual(body["runs"], [])
        self.assertIsNone(body["latest_complete"])

    def test_run_exposes_evidence_for_the_client_to_judge(self):
        self._run(0, closed_by="quiet_period", file_count=3, expected_file_count=5)
        run = self._get().json()["latest_complete"]
        self.assertEqual(run["closed_by"], "quiet_period")
        self.assertEqual(run["file_count"], 3)
        self.assertEqual(run["expected_file_count"], 5)
        self.assertIn("version", run)

    def test_internal_collection_is_not_discoverable(self):
        internal = self._collection("hidden", visibility=Collection.Visibility.INTERNAL)
        self._run(0, collection=internal)
        self.assertEqual(self._get(internal).status_code, 404)

    def test_private_collection_is_not_discoverable_by_anonymous(self):
        private = self._collection("members", visibility=Collection.Visibility.PRIVATE)
        self._run(0, collection=private)
        self.assertEqual(self._get(private).status_code, 404)

    def test_unknown_collection_is_404(self):
        response = self.client.get(reverse("run-list", args=["models", "nope"]))
        self.assertEqual(response.status_code, 404)

    def test_limit_caps_the_listing(self):
        for h in range(0, 60, 12):
            self._run(h)
        body = self.client.get(reverse("run-list", args=["models", "ifs-surface"]), {"limit": 2}).json()
        self.assertEqual(len(body["runs"]), 2)

    def test_closed_by_narrows_latest_complete(self):
        strong = self._run(0, closed_by="declared_set")
        self._run(12, closed_by="quiet_period")
        url = reverse("run-list", args=["models", "ifs-surface"])
        body = self.client.get(url, {"closed_by": "declared_set,upload_session"}).json()
        self.assertEqual(body["latest_complete"]["reference_time"], strong.reference_time.isoformat())
        self.assertEqual(len(body["runs"]), 2)

    def test_closed_by_with_no_match_is_null(self):
        self._run(0, closed_by="quiet_period")
        url = reverse("run-list", args=["models", "ifs-surface"])
        body = self.client.get(url, {"closed_by": "declared_set"}).json()
        self.assertIsNone(body["latest_complete"])

    def test_unknown_closed_by_is_400(self):
        response = self.client.get(reverse("run-list", args=["models", "ifs-surface"]), {"closed_by": "bogus"})
        self.assertEqual(response.status_code, 400)


class RunValidTimeTests(TestCase):
    """A client that picked a run next needs that run's valid times (#600).

    The EDR collection document only carries a bounded window of recent runs, so
    the route that says which runs exist is also the one that answers "what
    times does *this* run have?" — opt-in, because a listing of twenty runs with
    every lead time each is the unbounded body all over again.
    """

    def setUp(self):
        dial_org(self.client)
        self.catalog = Catalog.objects.create(
            organisation=make_organisation(), name="Models", slug="models", file_format="grib2"
        )
        self.collection = Collection.objects.create(
            catalog=self.catalog, name="IFS", slug="ifs-surface", visibility=Collection.Visibility.PUBLIC
        )

    def _run(self, hours, lead_times=3):
        reference_time = REF + timedelta(hours=hours)
        run = RunIngestion.objects.create(
            collection=self.collection,
            reference_time=reference_time,
            status=RunIngestion.Status.CLOSED,
            closed_by="declared_set",
        )
        for lead in range(lead_times):
            Item.objects.create(
                collection=self.collection,
                reference_time=reference_time,
                time=reference_time + timedelta(hours=6 * lead),
            )
        return run

    def _get(self, **params):
        return self.client.get(reverse("run-list", args=["models", "ifs-surface"]), params)

    def test_valid_times_are_absent_unless_asked_for(self):
        self._run(0)
        self.assertNotIn("valid_times", self._get().json()["runs"][0])
        self.assertNotIn("valid_times", self._get().json()["latest_complete"])

    def test_valid_times_are_each_runs_own_times_oldest_first(self):
        self._run(0, lead_times=2)
        self._run(12, lead_times=3)
        body = self._get(valid_times="true").json()
        newest, older = body["runs"]
        self.assertEqual(
            newest["valid_times"],
            [(REF + timedelta(hours=12 + 6 * lead)).isoformat() for lead in range(3)],
        )
        self.assertEqual(older["valid_times"], [REF.isoformat(), (REF + timedelta(hours=6)).isoformat()])
        self.assertEqual(body["latest_complete"]["valid_times"], newest["valid_times"])

    def test_a_run_whose_items_have_not_arrived_has_an_empty_list(self):
        RunIngestion.objects.create(collection=self.collection, reference_time=REF, status=RunIngestion.Status.OPEN)
        self.assertEqual(self._get(valid_times="1").json()["runs"][0]["valid_times"], [])

    def test_one_run_can_be_asked_for_by_reference_time(self):
        self._run(0)
        wanted = self._run(12)
        body = self._get(reference_time=wanted.reference_time.isoformat(), valid_times="1").json()
        self.assertEqual([r["reference_time"] for r in body["runs"]], [wanted.reference_time.isoformat()])
        self.assertEqual(len(body["runs"][0]["valid_times"]), 3)
        # Narrowing the listing does not change which run is the latest complete one.
        self.assertEqual(body["latest_complete"]["reference_time"], wanted.reference_time.isoformat())

    def test_an_unknown_reference_time_is_an_empty_listing_not_a_404(self):
        self._run(0)
        response = self._get(reference_time=(REF + timedelta(hours=36)).isoformat())
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["runs"], [])

    def test_an_unparseable_reference_time_is_a_400(self):
        self._run(0)
        response = self._get(reference_time="yesterday")
        self.assertEqual(response.status_code, 400)

    def test_a_reference_time_that_is_no_date_is_a_400(self):
        self._run(0)
        for asked in ("2026-13-40T00:00:00Z", "2026-02-30T00:00:00Z", "2026-02-03T25:00:00Z"):
            with self.subTest(asked):
                response = self._get(reference_time=asked)
                self.assertEqual(response.status_code, 400)
                self.assertIn("ISO 8601", response.json()["detail"])

    def test_a_reference_time_at_either_end_of_the_calendar_matches_no_run(self):
        self._run(0)
        for asked in ("0001-01-01T00:00:00+14:00", "9999-12-31T23:59:59-12:00"):
            with self.subTest(asked):
                response = self._get(reference_time=asked)
                self.assertEqual(response.status_code, 200)
                self.assertEqual(response.json()["runs"], [])

    def test_asking_for_valid_times_bounds_the_listing_tighter(self):
        # Runs alone are cheap and the ceiling stays 200; runs × lead times is
        # the body #600 is about, so that listing is held to a shorter window.
        for hours in range(0, 12 * 25, 12):
            self._run(hours, lead_times=1)
        self.assertEqual(len(self._get(limit=200).json()["runs"]), 25)
        self.assertEqual(len(self._get(limit=200, valid_times="1").json()["runs"]), 20)


class VariableRunsMixin:
    """A collection of two Variables, and steps that hold either."""

    def setUp(self):
        dial_org(self.client)
        self.catalog = Catalog.objects.create(
            organisation=make_organisation(), name="Models", slug="models", file_format="grib2"
        )
        self.collection = Collection.objects.create(
            catalog=self.catalog, name="IFS", slug="ifs-surface", visibility=Collection.Visibility.PUBLIC
        )
        self.wind = self._variable("wind_u_10m")
        self.precipitation = self._variable("total_precipitation")

    def _variable(self, slug, collection=None, **extra):
        unit, _ = Unit.objects.get_or_create(name="Metre", symbol="m")
        return Variable.objects.create(
            collection=collection or self.collection, name=slug, slug=slug, source_unit=unit, unit=unit, **extra
        )

    def _run(self, hours, status=RunIngestion.Status.CLOSED):
        reference_time = REF + timedelta(hours=hours)
        return RunIngestion.objects.create(
            collection=self.collection,
            reference_time=reference_time,
            status=status,
            closed_by="declared_set" if status == RunIngestion.Status.CLOSED else "",
        )

    def _step(self, run, lead, *variables, format=Asset.Format.COG):
        item, _ = Item.objects.get_or_create(
            collection=self.collection,
            reference_time=run.reference_time,
            time=run.reference_time + timedelta(hours=lead),
        )
        for variable in variables:
            Asset.objects.create(item=item, variable=variable, href=f"{variable.slug}/{lead}.tif", format=format)
        return item

    def _get(self, **params):
        return self.client.get(reverse("run-list", args=["models", "ifs-surface"]), params)


class RunVariableTimeTests(VariableRunsMixin, TestCase):
    """A client drawing one variable needs the steps *that variable* has (#896).

    A run's valid times are every item time in it, but a run-total accumulation
    has no value at step 0: the item at the run's first step carries wind and
    no precipitation. A timeline built from the run offers that step for
    precipitation and Titiler has nothing to draw there.
    """

    def test_a_variable_gets_only_the_steps_that_hold_it(self):
        run = self._run(0)
        self._step(run, 0, self.wind)
        self._step(run, 6, self.wind, self.precipitation)
        self._step(run, 12, self.wind, self.precipitation)

        body = self._get(variable="total_precipitation", valid_times="1").json()

        self.assertEqual(body["runs"][0]["valid_times"], ["2026-09-02T06:00:00+00:00", "2026-09-02T12:00:00+00:00"])
        self.assertEqual(body["latest_complete"]["valid_times"], body["runs"][0]["valid_times"])
        self.assertEqual(
            self._get(variable="wind_u_10m", valid_times="1").json()["runs"][0]["valid_times"],
            ["2026-09-02T00:00:00+00:00", "2026-09-02T06:00:00+00:00", "2026-09-02T12:00:00+00:00"],
        )
        # Without a variable, the run's times are every step it holds, as before.
        self.assertEqual(
            self._get(valid_times="1").json()["runs"][0]["valid_times"],
            ["2026-09-02T00:00:00+00:00", "2026-09-02T06:00:00+00:00", "2026-09-02T12:00:00+00:00"],
        )

    def test_a_step_whose_only_asset_titiler_cannot_draw_is_not_offered(self):
        run = self._run(0)
        self._step(run, 0, self.precipitation, format=Asset.Format.GRIB2)
        self._step(run, 6, self.precipitation)

        times = self._get(variable="total_precipitation", valid_times="1").json()["runs"][0]["valid_times"]

        self.assertEqual(times, ["2026-09-02T06:00:00+00:00"])

    def test_an_unknown_variable_is_a_400_that_names_it(self):
        self._run(0)

        response = self._get(variable="total_precipitaton", valid_times="1")

        self.assertEqual(response.status_code, 400)
        self.assertIn("total_precipitaton", response.json()["detail"])

    def test_an_inactive_variable_is_a_400(self):
        self._variable("snowfall", is_active=False)
        self._run(0)

        self.assertEqual(self._get(variable="snowfall", valid_times="1").status_code, 400)

    def test_another_collections_variable_is_a_400(self):
        other = Collection.objects.create(
            catalog=self.catalog, name="GFS", slug="gfs-surface", visibility=Collection.Visibility.PUBLIC
        )
        self._variable("snow_depth", collection=other)
        self._run(0)

        self.assertEqual(self._get(variable="snow_depth", valid_times="1").status_code, 400)

    def test_asking_for_a_variable_asks_for_its_times(self):
        run = self._run(0)
        self._step(run, 6, self.precipitation)

        body = self._get(variable="total_precipitation").json()

        self.assertEqual(body["runs"][0]["valid_times"], ["2026-09-02T06:00:00+00:00"])

    def test_asking_for_a_variable_bounds_the_listing_like_valid_times(self):
        for hours in range(0, 12 * 25, 12):
            self._run(hours)

        self.assertEqual(len(self._get(variable="total_precipitation", limit=200).json()["runs"]), 20)

    def test_a_run_without_the_variable_is_listed_with_no_times(self):
        older = self._run(0)
        self._step(older, 6, self.wind, self.precipitation)
        newest = self._run(12)
        self._step(newest, 0, self.wind)

        runs = self._get(variable="total_precipitation").json()["runs"]

        self.assertEqual(
            [(r["reference_time"], r["valid_times"]) for r in runs],
            [("2026-09-02T12:00:00+00:00", []), ("2026-09-02T00:00:00+00:00", ["2026-09-02T06:00:00+00:00"])],
        )

    def test_a_variable_combines_with_one_run_by_reference_time(self):
        older = self._run(0)
        self._step(older, 6, self.precipitation)
        wanted = self._run(12)
        self._step(wanted, 0, self.wind)
        self._step(wanted, 6, self.wind, self.precipitation)

        runs = self._get(variable="total_precipitation", reference_time="2026-09-02T12:00:00+00:00").json()["runs"]

        self.assertEqual(
            [(r["reference_time"], r["valid_times"]) for r in runs],
            [("2026-09-02T12:00:00+00:00", ["2026-09-02T18:00:00+00:00"])],
        )

    def test_a_slug_with_surrounding_spaces_is_the_slug(self):
        run = self._run(0)
        self._step(run, 6, self.precipitation)

        response = self._get(variable=" total_precipitation ")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["runs"][0]["valid_times"], ["2026-09-02T06:00:00+00:00"])

    def test_the_latest_complete_run_outside_the_listing_has_the_variables_times_too(self):
        closed = self._run(0)
        self._step(closed, 0, self.wind)
        self._step(closed, 6, self.wind, self.precipitation)
        self._run(12, status=RunIngestion.Status.OPEN)

        body = self._get(variable="total_precipitation", limit=1).json()

        self.assertEqual([r["reference_time"] for r in body["runs"]], ["2026-09-02T12:00:00+00:00"])
        self.assertEqual(body["latest_complete"]["reference_time"], "2026-09-02T00:00:00+00:00")
        self.assertEqual(body["latest_complete"]["valid_times"], ["2026-09-02T06:00:00+00:00"])


class RunDataVersionTests(VariableRunsMixin, TestCase):
    """A client that writes its own texture addresses needs each step's data version (#1080).

    A texture is kept by caches only when its ``v=`` names the render config
    *and* the data, so the listing that says which steps to draw says which data
    each holds.
    """

    #: What the forecast viewer's own tests hold too (``web/src/api/addresses.test.ts``):
    #: a literal, so a change to how either side writes ``v=`` shows up on that side.
    U_V = "fd3ed983-e5f6ef6c"
    VECTOR_V = "fd3ed983-e5f6ef6c.934dea70-5ea71b38"

    def _stamp(self, item, variable, hour, checksum):
        """The asset's row as a write at ``hour`` left it; ``update`` keeps ``modified`` as given."""
        Asset.objects.filter(item=item, variable=variable).update(
            modified=datetime(2026, 9, 2, hour, 30, tzinfo=UTC), checksum=checksum
        )

    def test_each_valid_time_has_its_version_in_the_same_place(self):
        run = self._run(0)
        self._step(run, 6, self.wind, self.precipitation)
        self._step(run, 12, self.wind, self.precipitation)
        self._step(run, 0, self.wind)

        body = self._get(variable="total_precipitation").json()

        listed = body["runs"][0]
        self.assertEqual(listed["valid_times"], ["2026-09-02T06:00:00+00:00", "2026-09-02T12:00:00+00:00"])
        self.assertEqual(len(listed["data_versions"]), 2)
        self.assertNotEqual(*listed["data_versions"])
        self.assertEqual(body["latest_complete"]["data_versions"], listed["data_versions"])

    def test_the_versions_are_the_asked_variables_drawable_assets(self):
        run = self._run(0)
        item = self._step(run, 6, self.wind, self.precipitation)
        Asset.objects.create(item=item, variable=self.wind, href="w.grib2", format=Asset.Format.GRIB2)

        for variable in (self.wind, self.precipitation):
            listed = self._get(variable=variable.slug).json()["runs"][0]
            written = self._v(titiler_encoded_preview_url(item, variable))
            self.assertEqual(written.split("-")[1:], listed["data_versions"])

    def test_the_version_is_the_one_the_tile_server_is_told(self):
        item = self._step(self._run(0), 6, self.wind)
        key = data_versions_key(self.catalog.organisation.slug, "models", "ifs-surface", "wind_u_10m")
        redis = get_redis_connection("default")
        self.addCleanup(redis.delete, key)

        publish_asset(item.assets.get().pk)

        [listed] = self._get(variable="wind_u_10m").json()["runs"][0]["data_versions"]
        self.assertEqual(redis.hget(key, timestep_field(item.time, item.reference_time)).decode(), listed)

    def test_corrected_data_is_another_version(self):
        run = self._run(0)
        item = self._step(run, 6, self.wind)
        self._step(run, 12, self.wind)
        before = self._get(variable="wind_u_10m").json()["runs"][0]["data_versions"]

        item.assets.get().save()

        after = self._get(variable="wind_u_10m").json()["runs"][0]["data_versions"]
        self.assertNotEqual(after[0], before[0])
        self.assertEqual(after[1], before[1])

    def test_a_listing_for_no_variable_has_no_versions(self):
        self._step(self._run(0), 6, self.wind)

        self.assertNotIn("data_versions", self._get(valid_times="1").json()["runs"][0])

    def test_a_run_without_the_variable_has_no_version(self):
        self._step(self._run(0), 6, self.wind)

        self.assertEqual(self._get(variable="total_precipitation").json()["runs"][0]["data_versions"], [])

    def test_more_steps_ask_no_more_queries(self):
        run = self._run(0)
        self._step(run, 0, self.wind)
        self._get(variable="wind_u_10m")
        with CaptureQueriesContext(connection) as one:
            self._get(variable="wind_u_10m")
        for lead in range(6, 60, 6):
            self._step(run, lead, self.wind)
        self._step(self._run(12), 6, self.wind)

        with self.assertNumQueries(len(one)):
            self._get(variable="wind_u_10m")

    def test_no_cache_keeps_the_listing(self):
        """Kept, it would go on naming the version from before a correction."""
        self.assertEqual(self._get(variable="wind_u_10m")["Cache-Control"], "no-store")

    def test_a_client_writes_the_v_that_core_writes(self):
        u, v = self.wind, self._variable("wind_v_10m", value_min=-20.0, value_max=20.0)
        type(u).objects.filter(pk=u.pk).update(value_min=0.0, value_max=40.0)
        u.refresh_from_db()
        item = self._step(self._run(0), 6, u, v)
        self._stamp(item, u, 7, "aaa")
        self._stamp(item, v, 8, "bbb")
        item.refresh_from_db()

        [u_data] = self._get(variable="wind_u_10m").json()["runs"][0]["data_versions"]
        [v_data] = self._get(variable="wind_v_10m").json()["runs"][0]["data_versions"]
        u_v, v_v = f"{render_config_token(u)}-{u_data}", f"{render_config_token(v)}-{v_data}"

        self.assertEqual(u_v, self.U_V)
        self.assertEqual(self._v(titiler_encoded_preview_url(item, u)), self.U_V)
        self.assertEqual(f"{u_v}.{v_v}", self.VECTOR_V)
        self.assertEqual(self._v(titiler_vector_preview_url(item, u, v)), self.VECTOR_V)

    def test_the_openapi_description_names_them(self):
        routes = [route for route in api_urls.urlpatterns if getattr(route, "name", "") == "run-list"]
        schema = SchemaGenerator(patterns=routes).get_schema(request=None, public=True)

        [operations] = schema["paths"].values()
        self.assertIn("variable", [parameter["name"] for parameter in operations["get"]["parameters"]])
        self.assertIn("data_versions", schema["components"]["schemas"]["Run"]["properties"])

    @staticmethod
    def _v(url):
        return parse_qs(urlsplit(url).query)["v"][0]
