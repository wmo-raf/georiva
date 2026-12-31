"""A Collection's Area statistics tab (ADR 0059, ADR 0065): when they are computed, at which boundary
levels, and which Variables have an area map."""

from datetime import timedelta

from adminboundarymanager.models import AdminBoundary
from bs4 import BeautifulSoup
from django.contrib.gis.geos import MultiPolygon, Polygon
from django.urls import reverse

from georiva.analysis.zonal_stats import service
from georiva.analysis.zonal_stats.models import BoundaryZonalStats
from georiva.core.models import Collection, Item, Variable
from georiva.core.testing import sign_in_member
from georiva.harvest.models import HarvestFeed, UpstreamShape
from georiva.organisations.testing import dial_org, make_org_tree, make_organisation

from .test_collection_settings import _Settings

ARRIVAL = {"boundary_stats_timing": "on_arrival"}
OFF = {"boundary_stats_timing": "off"}
ON_VIEW = {"boundary_stats_timing": "on_view"}


class AreaStatisticsTabTests(_Settings):
    def setUp(self):
        super().setUp()
        self.url = self.tab_url("area-statistics")

    def post(self, data, url=None, **kwargs):
        """Post the tab as the page does: its one Variable ticked unless ``data`` says otherwise."""
        return self.client.post(url or self.url, {"area_map_variables": [self.variable.pk], **data}, **kwargs)

    def test_the_strip_offers_it(self):
        response = self.client.get(self.tab_url("describe"))

        self.assertContains(response, f'href="{self.url}"')
        self.assertContains(response, "Area statistics")

    def test_it_shows_the_levels_now_chosen(self):
        response = self.client.get(self.url)

        self.assertEqual(response.context["form"]["boundary_stats_levels"].value(), [1, 2])

    def test_it_saves_the_levels(self):
        response = self.post({**ARRIVAL, "boundary_stats_levels": ["2", "3"]})

        self.assertRedirects(response, self.page_url)
        self.assertEqual(self.saved().boundary_stats_levels, [2, 3])

    def test_a_virtual_forecast_is_told_what_is_not_computed_as_data_arrives(self):
        told = "never computed as data arrives"
        self.assertNotContains(self.client.get(self.url), told)

        feed = HarvestFeed.objects.create(
            name="Store",
            catalog=self.collection.catalog,
            upstream_url="https://data.upstream.example/gfs.icechunk",
            upstream_shape=UpstreamShape.STORE,
        )
        Collection.objects.filter(pk=self.collection.pk).update(harvested_by=feed)

        self.assertContains(self.client.get(self.url), told)

    def test_off_hides_the_levels_and_variables_and_keeps_them(self):
        rule = "&quot;boundary_stats_timing&quot;: [&quot;on_view&quot;, &quot;on_arrival&quot;]"
        self.assertContains(self.client.get(self.url), rule, count=2)

        self.post({**OFF, "boundary_stats_levels": ["2"]})

        self.assertEqual(self.saved().boundary_stats_levels, [2])
        self.assertTrue(self.variable.__class__.objects.get(pk=self.variable.pk).has_area_map)

    def test_a_new_collection_is_off(self):
        response = self.client.get(self.url)

        self.assertEqual(response.context["form"]["boundary_stats_timing"].value(), "off")

    def test_it_saves_when_they_are_computed(self):
        self.post({**ARRIVAL, "boundary_stats_levels": ["1"]})
        self.assertEqual(self.saved().boundary_stats_timing, "on_arrival")

        self.post({**OFF, "boundary_stats_levels": ["1"]})
        self.assertEqual(self.saved().boundary_stats_timing, "off")

    def test_on_view_is_offered_and_needs_a_level_too(self):
        self.assertContains(self.client.get(self.url), "<dt>When someone views it</dt>", html=True)

        refused = self.post(ON_VIEW)
        self.assertContains(refused, "Tick at least one boundary level")

        self.post({**ON_VIEW, "boundary_stats_levels": ["2"]})
        self.assertEqual(self.saved().boundary_stats_timing, "on_view")

    def test_switching_to_as_data_arrives_records_when_and_saving_again_does_not_move_it(self):
        self.post({**ARRIVAL, "boundary_stats_levels": ["1"]})
        since = self.saved().boundary_stats_on_arrival_since
        self.assertIsNotNone(since)

        self.post({**ARRIVAL, "boundary_stats_levels": ["1", "2"]})
        self.assertEqual(self.saved().boundary_stats_on_arrival_since, since)

        self.post({**OFF, "boundary_stats_levels": ["1"]})
        self.post({**ARRIVAL, "boundary_stats_levels": ["1"]})
        self.assertGreater(self.saved().boundary_stats_on_arrival_since, since)

    def test_as_data_arrives_with_no_level_is_refused_with_a_message(self):
        response = self.post(ARRIVAL)

        self.assertContains(response, "Tick at least one boundary level")
        self.assertEqual(self.saved().boundary_stats_timing, "off")
        self.assertEqual(self.saved().boundary_stats_levels, [1, 2])

    def test_off_needs_no_level(self):
        response = self.post(OFF)

        self.assertRedirects(response, self.page_url)
        self.assertEqual(self.saved().boundary_stats_levels, [])

    def test_a_post_that_does_not_say_when_is_refused(self):
        response = self.post({"boundary_stats_levels": ["3"]})

        self.assertEqual(response.status_code, 200)
        self.assertEqual(self.saved().boundary_stats_levels, [1, 2])

    def test_each_choice_is_explained(self):
        response = self.client.get(self.url)

        self.assertContains(response, "<dt>Off</dt>", html=True)
        self.assertContains(response, "<dt>As data arrives</dt>", html=True)

    def test_a_level_that_does_not_exist_is_refused(self):
        response = self.post({**ARRIVAL, "boundary_stats_levels": ["1", "9"]})

        self.assertEqual(response.status_code, 200)
        self.assertEqual(self.saved().boundary_stats_levels, [1, 2])

    def test_it_says_what_was_saved(self):
        response = self.post({**ARRIVAL, "boundary_stats_levels": ["1"]}, follow=True)

        self.assertContains(response, f"Area statistics settings of {self.collection.name} saved.")

    def test_it_returns_to_where_it_was_launched_from(self):
        launched_from = reverse("catalog:index")

        response = self.post({**ARRIVAL, "boundary_stats_levels": ["1"]}, url=self.url + f"?next={launched_from}")

        self.assertRedirects(response, launched_from)

    def test_it_changes_nothing_but_its_own_field(self):
        before = Collection.objects.get(pk=self.collection.pk)

        self.post(
            {
                **ARRIVAL,
                "boundary_stats_levels": ["3"],
                # Other tabs' fields, and fields with no form at all.
                "name": "Renamed",
                "visibility": "internal",
                "slug": "moved",
                "is_forecast": "on",
                "forecast_horizon_hours": "240",
                "retain_past_forecasts": "on",
                "retain_latest_run_only": "on",
            },
        )

        saved = self.saved()
        self.assertEqual(saved.boundary_stats_levels, [3])
        for field in (
            "name",
            "visibility",
            "is_active",
            "slug",
            "is_forecast",
            "forecast_horizon_hours",
            "retain_past_forecasts",
            "retain_latest_run_only",
        ):
            self.assertEqual(getattr(saved, field), getattr(before, field), field)
        self.assertFalse(saved.is_forecast)

    def test_a_member_who_may_not_change_collections_is_refused(self):
        sign_in_member(self.client, "view_collection")

        for response in (
            self.client.get(self.url),
            self.post({**ARRIVAL, "boundary_stats_levels": ["3"]}),
        ):
            self.assertRedirects(response, reverse("wagtailadmin_home"), fetch_redirect_response=False)
        self.assertEqual(self.saved().boundary_stats_levels, [1, 2])

    def test_a_member_who_may_change_collections_saves(self):
        sign_in_member(self.client, "change_collection")

        self.post({**ARRIVAL, "boundary_stats_levels": ["3"]})

        self.assertEqual(self.saved().boundary_stats_levels, [3])

    def test_a_member_of_another_organisation_does_not_find_it(self):
        dial_org(self.client, "other-org")
        sign_in_member(self.client, "change_collection", slug="other-org")

        self.assertEqual(self.client.get(self.url).status_code, 404)
        self.assertEqual(self.post({**ARRIVAL, "boundary_stats_levels": ["3"]}).status_code, 404)
        self.assertEqual(self.saved().boundary_stats_levels, [1, 2])

    def test_the_instance_admin_does_not_find_another_organisations_collection_here(self):
        theirs = make_org_tree(make_organisation("other-org"))["collection"]

        self.assertEqual(self.client.get(self.tab_url("area-statistics", theirs)).status_code, 404)

    def test_a_save_appears_in_the_collection_pages_history_with_who_made_it(self):
        sign_in_member(self.client, "change_collection", username="amina")
        self.post({**ARRIVAL, "boundary_stats_levels": ["3"]})

        rows = self.client.get(self.page_url).context["history"].rows

        self.assertEqual([(row.actor, row.summary) for row in rows], [("amina", "Area statistics settings saved")])


class AreaMapVariablesTests(_Settings):
    """The tab's tick list: which of the Collection's Variables have an area map (#995)."""

    def setUp(self):
        super().setUp()
        self.url = self.tab_url("area-statistics")
        self.direction = self.add_variable("Wind direction")

    def add_variable(self, name, collection=None):
        return Variable.objects.create(
            collection=collection or self.collection,
            name=name,
            slug=name.lower().replace(" ", "-"),
            source_unit=self.variable.unit,
            unit=self.variable.unit,
        )

    def tick(self, *variables, timing=ON_VIEW, levels=("1",), url=None):
        return self.client.post(
            url or self.url,
            {**timing, "boundary_stats_levels": levels, "area_map_variables": [variable.pk for variable in variables]},
        )

    def on(self):
        """The names of the Variables with an area map."""
        return set(self.collection.variables.filter(has_area_map=True).values_list("name", flat=True))

    def since(self, variable):
        return Variable.objects.get(pk=variable.pk).area_map_since

    def test_every_variable_is_listed_by_name_and_starts_ticked(self):
        field = self.client.get(self.url).context["form"]["area_map_variables"]

        self.assertCountEqual([box.choice_label for box in field], [self.variable.name, "Wind direction"])
        self.assertTrue(all(box.data["selected"] for box in field))

    def test_the_ticks_are_saved_with_the_timing_and_levels(self):
        response = self.tick(self.variable, timing=ARRIVAL, levels=["2"])

        self.assertRedirects(response, self.page_url)
        self.assertEqual((self.saved().boundary_stats_timing, self.saved().boundary_stats_levels), ("on_arrival", [2]))
        self.assertEqual(self.on(), {self.variable.name})

        self.tick(self.variable, self.direction)
        self.assertEqual(self.on(), {self.variable.name, "Wind direction"})

    def test_unticking_every_variable_is_refused_unless_off(self):
        for timing in (ON_VIEW, ARRIVAL):
            with self.subTest(timing):
                self.assertContains(self.tick(timing=timing), "Tick at least one variable, or choose Off")
                self.assertEqual(self.saved().boundary_stats_timing, "off")
                self.assertEqual(self.on(), {self.variable.name, "Wind direction"})

        self.assertRedirects(self.tick(timing=OFF), self.page_url)
        self.assertEqual(self.on(), set())

    def test_a_collection_with_no_variable_yet_can_choose_when(self):
        self.collection.variables.all().delete()

        self.assertNotContains(self.client.get(self.url), "Show an area map")
        self.assertRedirects(self.tick(), self.page_url)
        self.assertEqual(self.saved().boundary_stats_timing, "on_view")

    def test_another_collections_or_organisations_variable_is_refused(self):
        sibling = Collection.objects.create(catalog=self.collection.catalog, name="Sibling", slug="sibling")
        others = {
            "collection": self.add_variable("Rain", sibling),
            "organisation": make_org_tree(make_organisation("other-org"))["variable"],
        }
        for whose, variable in others.items():
            Variable.objects.filter(pk=variable.pk).update(has_area_map=False)
            with self.subTest(whose):
                response = self.tick(self.variable, variable)

                self.assertEqual(response.status_code, 200)
                self.assertIn("area_map_variables", response.context["form"].errors)
                self.assertFalse(Variable.objects.get(pk=variable.pk).has_area_map)
                self.assertEqual(self.on(), {self.variable.name, "Wind direction"})

    def test_a_save_leaves_another_collections_variables_alone(self):
        theirs = make_org_tree(make_organisation("other-org"))["variable"]

        self.tick(self.variable)

        self.assertTrue(Variable.objects.get(pk=theirs.pk).has_area_map)

    def test_turning_one_on_records_when_for_it_alone_and_saving_again_does_not_move_it(self):
        self.tick(self.variable, timing=ARRIVAL)
        self.tick(self.variable, self.direction, timing=ARRIVAL)
        since = self.since(self.direction)
        self.assertIsNotNone(since)
        self.assertIsNone(self.since(self.variable))

        self.tick(self.variable, self.direction, timing=ARRIVAL, levels=["1", "2"])
        self.assertEqual(self.since(self.direction), since)

        self.tick(self.variable, timing=ARRIVAL)
        self.tick(self.variable, self.direction, timing=ARRIVAL)
        self.assertGreater(self.since(self.direction), since)

    def test_a_variable_added_since_the_page_was_opened_is_left_on(self):
        page = BeautifulSoup(self.client.get(self.url).content, "html.parser")
        listed = [field["value"] for field in page.select('input[name="listed_variables"]')]
        self.add_variable("Added since")

        self.client.post(
            self.url,
            {
                **ON_VIEW,
                "boundary_stats_levels": ["1"],
                "area_map_variables": [self.variable.pk],
                "listed_variables": listed,
            },
        )

        self.assertEqual(self.on(), {self.variable.name, "Added since"})

    def test_the_tab_warns_about_averages_of_directions(self):
        self.assertContains(self.client.get(self.url), "Averages of directions, such as wind direction, are misleading")


class AreasTooSmallTests(_Settings):
    """The tab says at which levels areas are smaller than the collection's grid can tell apart (#985)."""

    def setUp(self):
        super().setUp()
        service._shapes_held.clear()
        self.addCleanup(service._shapes_held.clear)
        self.url = self.tab_url("area-statistics")
        self.item = self.collection.items.get()
        self.wide = self.load(1, (-10, -10, 10, 10))
        self.small = [self.load(3, (at, 0.1, at + 0.2, 0.2)) for at in (0.1, 2.1)]
        self.load(3, (0, 0, 3, 3))
        self.load(3, (50, 50, 50.2, 50.2))  # off the grid, which says nothing of its size

    def load(self, level, bbox):
        return AdminBoundary.objects.create(
            name_0="Testland", gid_0="TST", level=level, geom=MultiPolygon(Polygon.from_bbox(bbox))
        )

    def warning(self):
        found = BeautifulSoup(self.client.get(self.url).content, "html.parser").select_one("[data-small-areas]")
        return found and " ".join(found.get_text(" ").split())

    def add_item(self, days):
        return Item.objects.create(collection=self.collection, time=self.item.time + timedelta(days=days))

    def add_statistics(self, item, counts):
        for boundary, count in zip(self.small, counts, strict=True):
            BoundaryZonalStats.objects.create(
                item=item, time=item.time, variable=self.variable, boundary=boundary, count=count
            )

    def give_grid(self, cells=40):
        Item.objects.filter(pk=self.item.pk).update(bounds=[-20, -20, 20, 20], width=cells, height=cells)

    def test_it_counts_them_per_level_on_the_grid_of_the_newest_item(self):
        self.give_grid()

        self.assertIn("Level 3: 2 of 4 areas", self.warning())
        self.assertNotIn("Level 1", self.warning())

    def test_a_grid_fine_enough_has_no_warning(self):
        self.give_grid(cells=400)

        self.assertIsNone(self.warning())

    def test_a_collection_without_data_or_a_known_grid_has_no_warning(self):
        self.assertIsNone(self.warning())
        self.item.delete()
        self.assertIsNone(self.warning())

    def test_without_a_known_grid_they_are_counted_from_the_newest_statistics(self):
        """A virtual forecast's items do not say what grid they are on."""
        self.add_statistics(self.item, (0, 0))
        self.add_statistics(self.add_item(days=1), (0, 5))

        self.assertIn("Level 3: 1 of 4 areas", self.warning())

    def test_statistics_from_before_small_areas_had_values_do_not_hide_them(self):
        self.add_statistics(self.item, (0, 0))
        self.add_statistics(self.add_item(days=1), (None, 5))

        self.assertIn("Level 3: 2 of 4 areas", self.warning())

    def test_it_does_not_stop_a_save(self):
        self.give_grid()

        response = self.client.post(
            self.url, {**ON_VIEW, "boundary_stats_levels": ["3"], "area_map_variables": [self.variable.pk]}
        )

        self.assertRedirects(response, self.page_url)
        self.assertEqual(self.saved().boundary_stats_levels, [3])
