"""
Changing what a Variable is read from (#1077): the rows harvested before follow
the mapping, a wind goes with the arrays it is computed from, and a wind is
never itself read from an array.

The mapping is changed on the Variable's Mapping tab, as an operator does, or
saved directly where only the harvest is in question.
"""

from datetime import UTC, datetime
from unittest import mock

from django.contrib.auth import get_user_model
from django.test import TestCase
from django.urls import reverse

from georiva.core.models import Asset
from georiva.harvest.models import HarvestFeed, VariableMapping
from georiva.organisations.testing import dial_org

from .support import ASSET_HOST, HarvestFeedMixin, day
from .test_store_harvest import RUN_STEP_GRID, WHOLE_FIELD, hours
from .test_store_runs import STEPS, StoreRunsMixin
from .test_store_vectors import U, V, VectorFeedMixin

RENAMED = "u_wind_10m"


class MappingTabMixin:
    """An operator on the Mapping tab of one of the feed's Variables."""

    def setUp(self):
        super().setUp()
        self.client.force_login(get_user_model().objects.create_superuser("op", "op@test.com", "pw"))
        dial_org(self.client, self.feed.catalog.organisation.slug)
        patcher = mock.patch.object(HarvestFeed, "run_now")
        self.run_now = patcher.start()
        self.addCleanup(patcher.stop)

    def mapping_url(self, variable):
        return reverse(
            "feed_settings_variable_tab",
            kwargs={
                "kind": "pull",
                "feed_pk": self.feed.pk,
                "collection_pk": variable.collection_id,
                "variable_pk": variable.pk,
                "tab": "mapping",
            },
        )

    def remap(self, variable, asset_key, **fields):
        with self.captureOnCommitCallbacks(execute=True):
            return self.client.post(self.mapping_url(variable), {"asset_key": asset_key, **fields}, follow=True)

    def survey(self, *keys):
        HarvestFeed.objects.filter(pk=self.feed.pk).update(surveyed_assets=[{"key": key} for key in keys])
        self.feed.refresh_from_db()


class RemappedImagesTests(MappingTabMixin, HarvestFeedMixin, TestCase):
    """A feed of images: each asset remembers the key it was indexed from."""

    UPDATED = datetime(2026, 3, 5, 12, tzinfo=UTC)

    def setUp(self):
        super().setUp()
        self.rain = self.map_variable("rainfall")
        self.publish()
        self.harvest()

    def publish(self, signature=""):
        self.upstream.items.clear()
        for n in (1, 2):
            assets = {key: f"{ASSET_HOST}/{key}/{n}.tif{signature}" for key in ("rainfall", "anomaly")}
            self.upstream.add_item(day(n), assets, updated=self.UPDATED)

    def hrefs(self):
        return list(Asset.objects.order_by("item__time").values_list("href", flat=True))

    def test_every_item_follows_though_none_changed_upstream(self):
        response = self.remap(self.rain, "anomaly")
        self.assertContains(response, "is now read from anomaly")
        self.run_now.assert_called_once()

        result = self.harvest()

        self.assertEqual(self.hrefs(), [f"{ASSET_HOST}/anomaly/1.tif", f"{ASSET_HOST}/anomaly/2.tif"])
        self.assertEqual(result.updated, 2)
        self.assertEqual(self.harvest().updated, 0)

    def test_links_signed_anew_at_each_listing_are_not_rewritten(self):
        self.publish(signature="?sig=2")

        self.assertEqual(self.harvest().updated, 0)

    def test_an_asset_indexed_before_its_key_was_kept_follows_once(self):
        Asset.objects.update(extra_fields={"upstream_updated": self.UPDATED.isoformat()})
        self.assertEqual(self.harvest().updated, 0)

        VariableMapping.objects.update(asset_key="anomaly")

        self.assertEqual(self.harvest().updated, 2)
        self.publish(signature="?sig=2")
        self.assertEqual(self.harvest().updated, 0)

    def test_saving_the_same_mapping_again_harvests_nothing(self):
        self.remap(self.rain, "rainfall")

        self.run_now.assert_not_called()

    def test_files_copied_here_are_said_to_stay_as_they_are(self):
        Asset.objects.filter(item__time=day(1)).update(href="org/chirps/rain/1.tif")

        self.assertContains(self.remap(self.rain, "anomaly"), "copied into GeoRiva")


class RemappedStoreTests(MappingTabMixin, StoreRunsMixin, TestCase):
    """A forecast store: a closed run is asked about again once, whichever harvest comes next."""

    def setUp(self):
        super().setUp()
        self.hold_run("temperature_2m")
        self.hold_run("pressure_surface")

    def arrays_read(self):
        return set(Asset.objects.filter(variable=self.temperature).values_list("store_array", flat=True))

    def test_a_closed_run_follows_at_the_next_scheduled_harvest(self):
        self.harvest()
        self.assertTrue(self.record().is_complete)
        self.remap(self.temperature, "pressure_surface")
        self.run_now.assert_called_once()

        # Not a re-check: the run asked for may have been dropped, another harvest running.
        self.harvest()

        self.assertEqual(self.arrays_read(), {"pressure_surface"})

    def test_a_remap_made_while_a_harvest_runs_is_not_lost(self):
        listing = self.upstream.list_held_steps

        def remapped_meanwhile(*args, **kwargs):
            found = list(listing(*args, **kwargs))
            VariableMapping.objects.update(asset_key="pressure_surface")
            return found

        with mock.patch.object(self.upstream, "list_held_steps", remapped_meanwhile):
            self.harvest()
        self.assertEqual(self.arrays_read(), {"temperature_2m"})

        self.harvest()

        self.assertEqual(self.arrays_read(), {"pressure_surface"})

    def test_a_harvest_that_fails_leaves_the_recheck_due(self):
        self.harvest()
        VariableMapping.objects.update(asset_key="pressure_surface")
        with mock.patch("georiva.harvest.harvester.runs.keep_runs", side_effect=RuntimeError("lost")):
            self.harvest()

        self.assertTrue(VariableMapping.objects.get().recheck_due)

    def test_once_followed_closed_runs_are_left_alone_again(self):
        self.harvest()
        VariableMapping.objects.update(asset_key="pressure_surface")
        self.harvest()
        self.upstream.release("pressure_surface", self.run, run=self.run)

        self.harvest()

        self.assertEqual(len(self.steps()), STEPS)

    def test_a_field_no_longer_fixed_gets_its_runs_later_steps(self):
        VariableMapping.objects.update(fixed_field=True)
        self.upstream.release("temperature_2m", self.run + hours(3), run=self.run)
        self.upstream.release("temperature_2m", self.run + hours(6), run=self.run)
        self.harvest()
        self.assertTrue(self.record().is_complete)
        self.hold_run("temperature_2m")

        self.remap(self.temperature, "temperature_2m")
        self.run_now.assert_called_once()
        self.harvest()

        self.assertEqual(len(self.steps()), STEPS)

    def test_what_the_store_said_of_the_old_array_is_forgotten(self):
        VariableMapping.objects.update(store_declared={"statistic": "mean", "window": "preceding_interval"})

        self.remap(self.temperature, "pressure_surface")

        self.assertIsNone(VariableMapping.objects.get().declared_by_store)


class RemappedWindTests(MappingTabMixin, VectorFeedMixin, StoreRunsMixin, TestCase):
    """A wind goes with the arrays it is computed from (ADR 0048)."""

    arrays = {**VectorFeedMixin.arrays, RENAMED: (RUN_STEP_GRID, WHOLE_FIELD)}

    def setUp(self):
        super().setUp()
        self.speed = self.vector()
        for path in ("temperature_2m", U, V):
            self.hold_run(path)
        self.harvest()
        # The provider renamed u, and the operator checked the catalog again.
        self.survey("temperature_2m", RENAMED, V)
        self.hold_run(RENAMED)

    def parts(self):
        self.speed.refresh_from_db()
        return self.speed.vector_components.arrays

    def test_it_follows_an_array_mapped_under_its_new_name(self):
        before = Asset.objects.filter(variable=self.speed).first().modified

        response = self.remap(self.u, RENAMED)

        self.assertEqual(VariableMapping.objects.get(variable=self.u).asset_key, RENAMED)
        self.assertEqual(self.parts(), (RENAMED, V))
        self.assertContains(response, "Wind-Speed-10M")
        # Its own rows name no array, and what was computed of them is of the old one.
        self.assertGreater(Asset.objects.filter(variable=self.speed).first().modified, before)
        self.harvest()
        self.assertTrue(self.record().is_complete)
        self.assertEqual(len(self.steps(self.speed)), STEPS)

    def test_an_array_that_is_gone_can_be_unmapped(self):
        response = self.remap(self.u, "")

        self.assertFalse(VariableMapping.objects.filter(variable=self.u).exists())
        self.assertContains(response, "Wind-Speed-10M")

    def test_one_unmapped_and_mapped_later_under_its_new_name_takes_the_wind_along(self):
        self.remap(self.u, "")
        self.harvest()
        # Its old rows aged out in the meantime: nothing but the mapping says what it was.
        Asset.objects.filter(variable=self.u).delete()

        response = self.remap(self.u, RENAMED)

        self.assertEqual(self.parts(), (RENAMED, V))
        self.assertContains(response, "“Wind-Speed-10M” is now computed from it too.")
        self.harvest()
        self.assertEqual(len(self.steps(self.speed)), STEPS)

    def test_one_removed_on_the_admin_form_is_remembered_too(self):
        VariableMapping.objects.filter(variable=self.u).delete()

        self.remap(self.u, RENAMED)

        self.assertEqual(self.parts(), (RENAMED, V))

    def test_the_wind_stays_with_the_old_array_where_another_variable_now_reads_it(self):
        self.survey("temperature_2m", RENAMED, U, V)
        VariableMapping.objects.filter(variable=self.u).delete()
        self.map_variable(U, "the-same-wind")

        self.remap(self.u, RENAMED)

        self.assertEqual(self.parts(), (U, V))

    def test_one_a_wind_is_computed_from_still_cannot(self):
        self.survey("temperature_2m", U, V)

        response = self.remap(self.v, "")

        self.assertTrue(VariableMapping.objects.filter(variable=self.v).exists())
        self.assertContains(response, "Keep it mapped")

    def test_a_wind_that_is_switched_off_holds_no_array(self):
        self.survey("temperature_2m", U, V)
        type(self.speed).objects.filter(pk=self.speed.pk).update(is_active=False)

        self.remap(self.v, "")

        self.assertFalse(VariableMapping.objects.filter(variable=self.v).exists())

    def test_a_wind_already_without_a_part_holds_up_no_other_mapping(self):
        VariableMapping.objects.filter(variable=self.u).delete()
        self.survey("temperature_2m", "pressure_surface", U, V)

        self.remap(self.temperature, "pressure_surface")

        self.assertEqual(VariableMapping.objects.get(variable=self.temperature).asset_key, "pressure_surface")


class AWindIsNotReadFromAnArrayTests(MappingTabMixin, VectorFeedMixin, StoreRunsMixin, TestCase):
    def setUp(self):
        super().setUp()
        self.speed = self.vector()
        self.survey("temperature_2m", U, V, "pressure_surface")

    def test_it_has_no_mapping_tab(self):
        self.assertEqual(self.client.get(self.mapping_url(self.speed)).status_code, 404)
        self.assertEqual(self.client.get(self.mapping_url(self.u)).status_code, 200)

    def test_one_mapped_before_can_only_be_unmapped_and_is_computed_again(self):
        VariableMapping.objects.filter(variable=self.temperature).delete()
        VariableMapping.objects.create(feed=self.feed, asset_key="temperature_2m", variable=self.speed)
        for path in ("temperature_2m", U, V):
            self.hold_run(path)
        with mock.patch("georiva.harvest.harvester._vectors", return_value={}):
            self.harvest()
        self.assertTrue(self.record().is_complete)

        response = self.remap(self.speed, "pressure_surface")
        self.assertContains(response, "computed from its two parts")
        self.assertEqual(VariableMapping.objects.get(variable=self.speed).asset_key, "temperature_2m")

        self.assertContains(self.remap(self.speed, ""), "computed from its two parts")
        self.run_now.assert_called_once()
        self.harvest()

        read = set(Asset.objects.filter(variable=self.speed).values_list("store_array", flat=True))
        self.assertEqual(read, {""})
