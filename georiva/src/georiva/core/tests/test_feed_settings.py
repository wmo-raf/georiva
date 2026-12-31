"""A feed is where you change what you set up through it (ADR 0061).

A feed's Settings is a strip of steps that follow its wizard; a step over many
objects lists them, and each opens a sub-page with the object's own Settings
tabs — the very tabs its own settings page uses — and the tabs only a feed has.
Driven as a data manager drives it: through the admin over HTTP.
"""

from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.core.exceptions import ValidationError
from django.test import TestCase
from django.urls import reverse

from georiva.core.models import Catalog, Collection, Unit, Variable
from georiva.core.testing import sign_in_member
from georiva.downloads.models import DownloadGrant
from georiva.harvest.models import HarvestFeed, UpstreamShape, VariableMapping
from georiva.ingestion.models import PushFeed
from georiva.organisations.testing import dial_org, make_organisation
from georiva.organisations.tests.factories import make_user
from georiva.processing.models import DerivedProduct
from georiva.processing.tests.workflow_data import reduce_over_t
from georiva.sources.models import DataFeed, DataFeedCollectionLink

User = get_user_model()


def _catalog(slug, **fields):
    return Catalog.objects.create(
        organisation=make_organisation(), name=slug.title(), slug=slug, file_format="grib", **fields
    )


def _collection(catalog, slug="rain", **fields):
    return Collection.objects.create(catalog=catalog, name=slug.title(), slug=slug, **fields)


def _variable(collection, slug="precip", **fields):
    unit, _ = Unit.objects.get_or_create(name="Millimetre", symbol="mm")
    return Variable.objects.create(
        collection=collection, slug=slug, name=slug.title(), unit=unit, source_unit=unit, **fields
    )


class _FeedSettings(TestCase):
    def setUp(self):
        from georiva.sources.tests.support import ensure_base_datafeed_viewset

        ensure_base_datafeed_viewset()
        dial_org(self.client)
        self.user = User.objects.create_superuser("manager", "m@x.com", "pw")
        self.client.force_login(self.user)

    def pull(self):
        feed = DataFeed.objects.create(name="IFS", catalog=_catalog("ifs"))
        collection = _collection(feed.catalog)
        DataFeedCollectionLink.objects.create(data_feed=feed, collection=collection, definition_key="rain")
        return feed, collection, _variable(collection)

    def harvest(self, **fields):
        feed = HarvestFeed.objects.create(
            name="Upstream rain",
            catalog=_catalog("upstream"),
            upstream_url="https://stac.upstream.example/catalog.json",
            upstream_collection_id="rain",
            **fields,
        )
        collection = _collection(feed.catalog)
        DataFeedCollectionLink.objects.create(data_feed=feed, collection=collection, definition_key="harvest")
        return feed, collection, _variable(collection)

    def push(self):
        feed = PushFeed.objects.create(catalog=_catalog("wrf"), name="WRF", valid_time_format="YYYYMMDD")
        collection = _collection(feed.catalog, "surface")
        return feed, collection, _variable(collection, "t2m")

    def steps(self, response):
        return [str(step["label"]) for step in response.context["feed_steps"]]

    def url(self, name, feed, **kwargs):
        kind = "push" if isinstance(feed, PushFeed) else "pull"
        return reverse(name, kwargs={"kind": kind, "feed_pk": feed.pk, **kwargs})


class StepsFollowTheWizardTests(_FeedSettings):
    def test_a_pull_feeds_steps(self):
        feed, _, _ = self.pull()
        response = self.client.get(self.url("feed_settings", feed), follow=True)
        self.assertEqual(self.steps(response), ["Catalog", "Feed", "Collections", "Download access"])

    def test_a_harvest_feeds_steps_follow_its_wizard(self):
        feed, _, _ = self.harvest()
        response = self.client.get(self.url("feed_settings", feed), follow=True)
        self.assertEqual(
            self.steps(response),
            ["Upstream", "Images and files", "Schedule", "Catalog", "Collection", "Download access"],
        )
        self.assertEqual(response.request["PATH_INFO"], reverse("harvest_settings_upstream", args=[feed.pk]))

    def test_a_store_harvest_calls_its_variables_step_as_its_wizard_does(self):
        feed, _, _ = self.harvest(upstream_shape=UpstreamShape.STORE)
        response = self.client.get(reverse("harvest_settings_variables", args=[feed.pk]))
        self.assertIn("Maps and places", self.steps(response))

    def test_a_push_feeds_steps(self):
        feed, _, _ = self.push()
        response = self.client.get(self.url("feed_settings", feed), follow=True)
        self.assertEqual(self.steps(response), ["Catalog", "Feed", "File format", "Collections", "Download access"])

    def test_download_access_is_for_organisation_admins_only(self):
        feed, _, _ = self.pull()
        sign_in_member(self.client, "change_collection", "change_catalog")
        response = self.client.get(self.url("feed_settings", feed), follow=True)
        self.assertNotIn("Download access", self.steps(response))
        # The admin turns a refusal into a redirect home.
        response = self.client.get(self.url("feed_settings_download_access", feed))
        self.assertRedirects(response, reverse("wagtailadmin_home"), 302, 200)

    def test_the_settings_tab_opens_the_first_step(self):
        feed, _, _ = self.push()
        response = self.client.get(self.url("feed_settings", feed))
        self.assertRedirects(response, self.url("feed_settings_catalog", feed), 302, 302)


class CatalogStepTests(_FeedSettings):
    def test_the_catalog_step_is_the_catalogs_own_describe_tab(self):
        feed, _, _ = self.pull()
        url = self.url("feed_settings_catalog_tab", feed, tab="describe")
        response = self.client.get(url)
        self.assertEqual(response.status_code, 200)
        self.assertTemplateUsed(response, "core/feeds/page/base.html")

        response = self.client.post(url, {"name": "Renamed", "description": "", "provider": "", "provider_url": ""})

        self.assertRedirects(response, url)
        feed.catalog.refresh_from_db()
        self.assertEqual(feed.catalog.name, "Renamed")

    def test_what_the_wizard_fixed_is_shown_with_why(self):
        feed, _, _ = self.pull()
        response = self.client.get(self.url("feed_settings_catalog_tab", feed, tab="identity"))
        self.assertContains(response, "ifs")
        self.assertContains(response, "Fixed when the feed was created")

    def test_the_catalogs_own_settings_page_leads_to_the_feed(self):
        feed, _, _ = self.pull()
        response = self.client.get(reverse("catalog_settings", args=[feed.catalog.pk, "describe"]))
        self.assertContains(response, "Set up by the feed “IFS”")
        self.assertContains(response, self.url("feed_settings_catalog_tab", feed, tab="describe"))


class CollectionUnderAFeedTests(_FeedSettings):
    def test_a_collection_opens_on_its_source_then_has_its_own_tabs_and_its_variables(self):
        feed, collection, _ = self.pull()
        response = self.client.get(self.url("feed_settings_collection", feed, collection_pk=collection.pk), follow=True)
        labels = [tab["label"] for tab in response.context["settings_tabs"]]
        self.assertEqual(labels[0], "Source")
        self.assertIn("Describe", labels)
        self.assertIn("Publishing", labels)
        self.assertEqual(labels[-1], "Variables")

    def test_a_save_on_its_tab_is_the_collections_own_save(self):
        feed, collection, _ = self.pull()
        url = self.url("feed_settings_collection_tab", feed, collection_pk=collection.pk, tab="publishing")
        response = self.client.post(url, {"is_active": "on", "visibility": "private"})
        self.assertRedirects(response, url)
        collection.refresh_from_db()
        self.assertEqual(collection.visibility, "private")

    def test_when_area_statistics_are_computed_is_chosen_under_the_feed_too(self):
        feed, collection, variable = self.pull()
        url = self.url("feed_settings_collection_tab", feed, collection_pk=collection.pk, tab="area-statistics")
        self.assertContains(self.client.get(url), "<dt>As data arrives</dt>", html=True)

        refused = self.client.post(url, {"boundary_stats_timing": "on_arrival"})
        self.assertContains(refused, "Tick at least one boundary level")

        chosen = {"boundary_stats_timing": "on_arrival", "boundary_stats_levels": ["1"]}
        self.assertContains(self.client.post(url, chosen), "Tick at least one variable, or choose Off")

        response = self.client.post(url, {**chosen, "area_map_variables": [variable.pk]})
        self.assertRedirects(response, url)
        collection.refresh_from_db()
        self.assertEqual((collection.boundary_stats_timing, collection.boundary_stats_levels), ("on_arrival", [1]))

    def test_which_variables_have_an_area_map_is_chosen_under_the_feed_too(self):
        feed, collection, variable = self.pull()
        url = self.url("feed_settings_collection_tab", feed, collection_pk=collection.pk, tab="area-statistics")
        self.assertContains(self.client.get(url), "Show an area map")

        self.assertRedirects(self.client.post(url, {"boundary_stats_timing": "off"}), url)
        variable.refresh_from_db()
        self.assertFalse(variable.has_area_map)

    def test_a_variable_with_its_area_map_off_is_led_to_the_feeds_own_tab(self):
        feed, collection, variable = self.pull()
        Collection.objects.filter(pk=collection.pk).update(boundary_stats_timing="on_view")
        Variable.objects.filter(pk=variable.pk).update(has_area_map=False)
        opened_from = self.url("feed_settings_variable", feed, collection_pk=collection.pk, variable_pk=variable.pk)
        styling = reverse("variable_styling", args=[collection.pk, variable.pk])

        response = self.client.get(styling, {"view": "areas", "next": opened_from})

        self.assertContains(response, "area map is turned off")
        tab = self.url("feed_settings_collection_tab", feed, collection_pk=collection.pk, tab="area-statistics")
        self.assertContains(response, f'href="{tab}"')

    def test_a_collection_of_another_feed_is_not_found_under_this_one(self):
        feed, _, _ = self.pull()
        other, other_collection, _ = self.push()
        url = self.url("feed_settings_collection_tab", feed, collection_pk=other_collection.pk, tab="describe")
        self.assertEqual(self.client.get(url).status_code, 404)

    def test_the_source_tab_edits_the_links_cadence_without_plugin_fields(self):
        feed, collection, _ = self.pull()
        url = self.url("feed_settings_collection_tab", feed, collection_pk=collection.pk, tab="source")
        response = self.client.post(url, {"interval_minutes": "180"})
        self.assertRedirects(response, url)
        self.assertEqual(DataFeedCollectionLink.objects.get(collection=collection).interval_minutes, 180)

    def test_a_collection_read_by_a_product_says_so(self):
        feed, collection, _ = self.pull()
        DerivedProduct.objects.create(
            organisation=feed.catalog.organisation,
            name="Climatology",
            slug="clim",
            graph=reduce_over_t(collection_id=f"{feed.catalog.slug}/{collection.slug}", units="mm"),
        )
        response = self.client.get(
            self.url("feed_settings_collection_tab", feed, collection_pk=collection.pk, tab="describe")
        )
        self.assertContains(response, "Also used by Climatology")

    def test_a_member_who_may_not_change_collections_reads_them(self):
        feed, collection, _ = self.pull()
        sign_in_member(self.client, "view_collection", "view_catalog")
        url = self.url("feed_settings_collection_tab", feed, collection_pk=collection.pk, tab="describe")
        response = self.client.get(url)
        self.assertEqual(response.status_code, 200)
        self.assertTrue(all(field.field.disabled for field in response.context["form"]))
        self.assertContains(response, "You can read these settings but not change them.")
        self.assertRedirects(self.client.post(url, {"name": "X"}), reverse("wagtailadmin_home"), 302, 200)
        collection.refresh_from_db()
        self.assertEqual(collection.name, "Rain")


class VariableUnderAFeedTests(_FeedSettings):
    def test_a_variables_tab_is_its_own_settings_tab(self):
        feed, _, variable = self.pull()
        url = self.url(
            "feed_settings_variable_tab",
            feed,
            collection_pk=variable.collection_id,
            variable_pk=variable.pk,
            tab="describe",
        )
        response = self.client.post(url, {"name": "Rainfall", "description": "", "is_active": "on"})
        self.assertRedirects(response, url)
        variable.refresh_from_db()
        self.assertEqual(variable.name, "Rainfall")

    def test_styling_opens_its_own_surface_and_comes_back(self):
        feed, _, variable = self.pull()
        url = self.url(
            "feed_settings_variable_tab",
            feed,
            collection_pk=variable.collection_id,
            variable_pk=variable.pk,
            tab="styling",
        )
        response = self.client.get(url)
        self.assertEqual(response.status_code, 302)
        self.assertTrue(
            response["Location"].startswith(reverse("variable_styling", args=[variable.collection_id, variable.pk]))
        )
        self.assertIn("next=", response["Location"])

    def test_the_styling_pages_tabs_lead_back_under_the_feed(self):
        feed, _, variable = self.pull()
        under = self.url("feed_settings_variable", feed, collection_pk=variable.collection_id, variable_pk=variable.pk)
        styling = self.client.get(
            self.url(
                "feed_settings_variable_tab",
                feed,
                collection_pk=variable.collection_id,
                variable_pk=variable.pk,
                tab="styling",
            )
        )["Location"]

        tabs = {str(tab["label"]): tab["url"] for tab in self.client.get(styling).context["settings_tabs"]}

        self.assertTrue(tabs["Describe"].startswith(under), tabs["Describe"])
        self.assertTrue(tabs["Units"].startswith(under), tabs["Units"])

    def test_the_styling_page_reached_otherwise_keeps_the_variables_own_tabs(self):
        _, _, variable = self.pull()
        page = reverse("variable_styling", args=[variable.collection_id, variable.pk])

        tabs = {str(tab["label"]): tab["url"] for tab in self.client.get(page).context["settings_tabs"]}

        self.assertTrue(tabs["Describe"].startswith("/admin/collection/"), tabs["Describe"])

    def test_correcting_the_source_unit_comes_back_to_the_units_tab(self):
        feed, _, variable = self.pull()
        units = self.url(
            "feed_settings_variable_tab",
            feed,
            collection_pk=variable.collection_id,
            variable_pk=variable.pk,
            tab="units",
        )
        correct = self.client.get(units).context["correct_source_unit_url"]
        self.assertIn(f"next={units}", correct)

        page = self.client.get(correct)
        self.assertEqual(page.context["cancel_url"], units)


class HarvestStepsTests(_FeedSettings):
    def test_the_upstream_step_shows_what_is_fixed_and_offers_a_recheck(self):
        feed, _, _ = self.harvest()
        response = self.client.get(reverse("harvest_settings_upstream", args=[feed.pk]))
        self.assertContains(response, "https://stac.upstream.example/catalog.json")
        self.assertContains(response, "create a new feed")
        self.assertContains(response, reverse("harvest_recheck_upstream", kwargs={"pk": feed.pk}))

    def test_the_variables_step_lists_what_each_is_read_from(self):
        feed, _, variable = self.harvest(surveyed_assets=[{"key": "rain", "title": "Rain"}, {"key": "temp"}])
        VariableMapping.objects.create(feed=feed, asset_key="rain", variable=variable)
        response = self.client.get(reverse("harvest_settings_variables", args=[feed.pk]))
        self.assertContains(response, "<code>rain</code>", html=True)
        self.assertContains(response, "no variable is read from")

    def test_a_variables_mapping_tab_maps_it(self):
        feed, _, variable = self.harvest(surveyed_assets=[{"key": "rain", "title": "Rain"}])
        url = self.url(
            "feed_settings_variable_tab",
            feed,
            collection_pk=variable.collection_id,
            variable_pk=variable.pk,
            tab="mapping",
        )
        response = self.client.post(url, {"asset_key": "rain"})
        self.assertRedirects(response, url)
        self.assertEqual(VariableMapping.objects.get(feed=feed, variable=variable).asset_key, "rain")

        response = self.client.post(url, {"asset_key": ""})
        self.assertFalse(VariableMapping.objects.filter(feed=feed, variable=variable).exists())

    def test_a_statistic_is_not_mapped_as_a_fixed_field(self):
        feed, collection, variable = self.harvest(
            upstream_shape=UpstreamShape.STORE,
            store_href="s3://bucket/store.icechunk",
            surveyed_assets=[{"key": "rain"}],
        )
        Variable.objects.filter(pk=variable.pk).update(time_statistic="sum", statistic_window="run_start")
        url = self.url(
            "feed_settings_variable_tab", feed, collection_pk=collection.pk, variable_pk=variable.pk, tab="mapping"
        )

        self.assertNotContains(self.client.get(url), 'name="fixed_field"')

        self.client.post(url, {"asset_key": "rain", "fixed_field": "on"})

        self.assertFalse(VariableMapping.objects.get(feed=feed, variable=variable).fixed_field)

    def test_a_statistic_mapped_as_a_fixed_field_is_refused_until_it_is_unticked(self):
        feed, collection, variable = self.harvest(
            upstream_shape=UpstreamShape.STORE,
            store_href="s3://bucket/store.icechunk",
            surveyed_assets=[{"key": "rain"}],
        )
        VariableMapping.objects.create(feed=feed, asset_key="rain", variable=variable, fixed_field=True)
        Variable.objects.filter(pk=variable.pk).update(time_statistic="sum", statistic_window="run_start")
        url = self.url(
            "feed_settings_variable_tab", feed, collection_pk=collection.pk, variable_pk=variable.pk, tab="mapping"
        )

        response = self.client.post(url, {"asset_key": "rain", "fixed_field": "on"})
        self.assertContains(response, "Only an instantaneous field can be fixed")

        self.client.post(url, {"asset_key": "rain"})
        self.assertFalse(VariableMapping.objects.get(feed=feed, variable=variable).fixed_field)

    def test_a_selection_goes_with_the_array_it_was_of(self):
        feed, collection, variable = self.harvest(
            upstream_shape=UpstreamShape.STORE,
            store_href="s3://bucket/store.icechunk",
            surveyed_assets=[{"key": "t", "selectable": [{"name": "level", "values": [500, 850]}]}, {"key": "rain"}],
        )
        VariableMapping.objects.create(feed=feed, asset_key="t", variable=variable, selection={"level": 500})
        url = self.url(
            "feed_settings_variable_tab", feed, collection_pk=collection.pk, variable_pk=variable.pk, tab="mapping"
        )
        self.assertContains(self.client.get(url), 'data-w-rules="{&quot;asset_key&quot;: [&quot;t&quot;]}"')

        # An array with an axis still needs a value of it.
        self.assertEqual(self.client.post(url, {"asset_key": "t", "selection": ""}).status_code, 200)

        # Another without one takes none, whatever is left in the hidden box.
        for left in ('{"level": 500}', "{not json"):
            with self.subTest(left=left):
                VariableMapping.objects.filter(feed=feed).update(asset_key="t", selection={"level": 500})
                self.assertRedirects(self.client.post(url, {"asset_key": "rain", "selection": left}), url)
                mapping = VariableMapping.objects.get(feed=feed, variable=variable)
                self.assertEqual((mapping.asset_key, mapping.selection), ("rain", {}))

        self.assertRedirects(self.client.post(url, {"asset_key": "", "selection": "{not json"}), url)
        self.assertFalse(VariableMapping.objects.filter(feed=feed, variable=variable).exists())

    def test_a_mapping_with_no_selection_shows_an_empty_box(self):
        from georiva.harvest.settings_forms import OptionalJSONField

        field = OptionalJSONField(required=False)

        self.assertEqual((field.prepare_value(None), field.prepare_value({})), ("", ""))
        self.assertEqual(field.prepare_value({"member": 0}), '{"member": 0}')
        self.assertIsNone(field.clean(""))

    def test_two_variables_are_not_read_from_one_asset(self):
        feed, collection, variable = self.harvest(surveyed_assets=[{"key": "rain"}])
        VariableMapping.objects.create(feed=feed, asset_key="rain", variable=variable)
        second = _variable(collection, "rain-again")
        url = self.url(
            "feed_settings_variable_tab", feed, collection_pk=collection.pk, variable_pk=second.pk, tab="mapping"
        )
        response = self.client.post(url, {"asset_key": "rain"})
        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "Another variable is already read from this asset key.")

    def test_the_schedule_offers_the_wizards_cadences(self):
        feed, _, _ = self.harvest(interval_minutes=1440)
        response = self.client.get(reverse("data_feed_edit", kwargs={"pk": feed.pk}))
        self.assertIn("Schedule", self.steps(response))
        choices = [value for value, _label in response.context["form"].fields["interval_minutes"].choices]
        self.assertEqual(choices, [360, 720, 1440, 10080])
        self.assertNotIn("catalog", response.context["form"].fields)

    def test_the_collection_step_has_no_variables_tab(self):
        feed, collection, _ = self.harvest()
        response = self.client.get(self.url("feed_settings_collection", feed, collection_pk=collection.pk), follow=True)
        self.assertNotIn("Variables", [tab["label"] for tab in response.context["settings_tabs"]])


class PullFeedStepTests(_FeedSettings):
    def test_the_feed_step_shows_its_catalog_and_does_not_offer_another(self):
        feed, _, _ = self.pull()
        response = self.client.get(reverse("data_feed_edit", kwargs={"pk": feed.pk}))
        self.assertNotIn("catalog", response.context["form"].fields)
        self.assertContains(response, "Chosen when the feed was created")


class PushFeedStepTests(_FeedSettings):
    def test_the_file_format_step_changes_how_times_are_read_and_shows_the_forecast_flag(self):
        feed, _, _ = self.push()
        url = reverse("push_feed_file_format", args=[feed.pk])
        self.assertContains(self.client.get(url), 'id="feed-is-forecast"')
        response = self.client.post(url, {"valid_time_format": "YYYYMMDDHH"})
        self.assertRedirects(response, url)
        feed.refresh_from_db()
        self.assertEqual(feed.valid_time_format, "YYYYMMDDHH")

    def test_the_feed_step_no_longer_holds_the_file_format(self):
        feed, _, _ = self.push()
        response = self.client.get(reverse("push_feed_edit", args=[feed.pk]))
        self.assertNotIn("valid_time_format", response.context["form"].fields)

    def test_a_collection_lists_its_variables_each_opening_its_settings(self):
        feed, collection, variable = self.push()
        response = self.client.get(
            self.url("feed_settings_collection_tab", feed, collection_pk=collection.pk, tab="variables")
        )
        self.assertContains(
            response,
            self.url("feed_settings_variable", feed, collection_pk=collection.pk, variable_pk=variable.pk),
        )


class DownloadAccessStepTests(_FeedSettings):
    def vector_of(self, u10, **fields):
        """A wind speed computed from ``u10`` and a v that no Variable stands for."""
        u10.sources = [("primary", {"source_name": "u10"})]
        u10.save()
        return Variable.objects.create(
            collection=u10.collection,
            name="Wind speed",
            slug="wind-speed",
            source_unit=u10.source_unit,
            unit=u10.unit,
            transform_type=Variable.TransformType.VECTOR_MAGNITUDE,
            sources=[("u_component", {"source_name": "u10"}), ("v_component", {"source_name": "v10"})],
            **fields,
        )

    def test_it_lists_the_catalog_its_collections_and_variables(self):
        feed, collection, variable = self.pull()
        response = self.client.get(self.url("feed_settings_download_access", feed))
        names = [row["name"] for row in response.context["rows"]]
        self.assertEqual(names, [feed.catalog.name, collection.name, variable.name])

    def test_restricting_asks_first(self):
        feed, collection, _ = self.pull()
        url = self.url("feed_settings_download_access", feed)
        response = self.client.post(url, {"node": f"collection:{collection.pk}", "setting": "restricted"})
        self.assertEqual(response.status_code, 200)
        self.assertTemplateUsed(response, "core/feeds/settings/download_access_confirm.html")
        collection.refresh_from_db()
        self.assertIsNone(collection.download_access)

        response = self.client.post(
            url, {"node": f"collection:{collection.pk}", "setting": "restricted", "confirmed": "1"}
        )
        self.assertRedirects(response, url)
        collection.refresh_from_db()
        self.assertEqual(collection.download_access, "restricted")

    def test_a_vector_is_restricted_by_its_u_or_v(self):
        # As on the Download access page: its files are computed from them (ADR 0057 §1, #1083).
        feed, _, u10 = self.pull()
        speed = self.vector_of(u10)
        url = self.url("feed_settings_download_access", feed)

        confirm = self.client.post(url, {"node": f"variable:{u10.pk}", "setting": "restricted"})
        self.assertContains(confirm, speed.name)
        self.client.post(url, {"node": f"variable:{u10.pk}", "setting": "restricted", "confirmed": "1"})
        response = self.client.get(url)

        row = next(row for row in response.context["rows"] if row["name"] == speed.name)
        self.assertTrue(row["restricted"])
        self.assertContains(response, f"because its u or v is restricted: {u10.name}")

    def test_the_confirmation_names_who_loses_a_vectors_files(self):
        feed, _, u10 = self.pull()
        speed = self.vector_of(u10, download_access="restricted")
        grant = DownloadGrant.objects.create(user=make_user("partner"), variable=speed)

        confirm = self.client.post(
            self.url("feed_settings_download_access", feed), {"node": f"variable:{u10.pk}", "setting": "restricted"}
        )

        self.assertContains(confirm, f'data-losing-grant="{grant.pk}"')

    def test_a_change_refused_as_it_is_saved_is_said_and_changes_nothing(self):
        # Somebody else's change filled the storage policy since this one was measured.
        feed, collection, _ = self.pull()
        url = self.url("feed_settings_download_access", feed)

        with patch("georiva.downloads.signals.measure_together", side_effect=ValidationError("No room left.")):
            response = self.client.post(
                url, {"node": f"collection:{collection.pk}", "setting": "restricted", "confirmed": "1"}, follow=True
            )

        self.assertRedirects(response, url)
        self.assertContains(response, "No room left.")
        self.assertNotContains(response, "set to Restricted")
        collection.refresh_from_db()
        self.assertIsNone(collection.download_access)

    def test_another_feeds_data_is_not_set_here(self):
        feed, _, _ = self.pull()
        _other, other_collection, _ = self.push()
        response = self.client.post(
            self.url("feed_settings_download_access", feed),
            {"node": f"collection:{other_collection.pk}", "setting": "open"},
        )
        self.assertEqual(response.status_code, 404)
