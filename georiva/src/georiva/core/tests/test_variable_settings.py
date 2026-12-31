"""A Variable is changed one Settings tab at a time (ADR 0059).

Each row of the Collection page's variables table leads to that Variable's
settings: a strip of tabs of the same kind as the Collection's. Driven as a
data manager drives it — through the admin over HTTP.
"""

from django.contrib.auth import get_user_model
from django.test import TestCase
from django.urls import reverse

from georiva.core.models import Unit, Variable
from georiva.core.testing import sign_in_member
from georiva.core.time_statistic import Declared
from georiva.organisations.testing import dial_org, make_org_tree, make_organisation

User = get_user_model()

TABS = ("describe", "units", "time-statistic")

DESCRIBE = {"name": "Renamed", "description": "", "is_active": "on", "in_timeseries_store": "on"}

#: What no tab changes: the fields with no form, each with a value its tree does not have.
NO_FORM = {"slug": "moved", "transform_type": "vector_magnitude", "sources": "[]"}


def unit(symbol):
    found, _ = Unit.objects.get_or_create(symbol=symbol, defaults={"name": f"test {symbol}"})
    return found


class _Settings(TestCase):
    def setUp(self):
        dial_org(self.client)
        self.user = User.objects.create_superuser("manager", "m@x.com", "pw")
        self.client.force_login(self.user)
        tree = make_org_tree(make_organisation())
        self.collection, self.variable = tree["collection"], tree["variable"]
        self.page_url = reverse("collection_items_list", args=[self.collection.pk])
        self.settings_url = self.home_url()

    def home_url(self, variable=None):
        variable = variable or self.variable
        return reverse("variable_settings_home", args=[variable.collection_id, variable.pk])

    def tab_url(self, tab, variable=None):
        variable = variable or self.variable
        return reverse("variable_settings", args=[variable.collection_id, variable.pk, tab])

    def saved(self):
        return Variable.objects.get(pk=self.variable.pk)

    def no_form_values(self, variable):
        return (variable.slug, variable.transform_type, variable.sources.get_prep_value(), variable.source_unit_id)


class VariableRowTests(_Settings):
    def test_each_variable_on_the_collection_page_leads_to_its_settings(self):
        response = self.client.get(self.page_url)

        self.assertContains(response, f'href="{self.settings_url}"')

    def test_a_variable_that_is_switched_off_leads_to_its_settings_too(self):
        Variable.objects.filter(pk=self.variable.pk).update(is_active=False)

        response = self.client.get(self.page_url)

        self.assertContains(response, f'href="{self.settings_url}"')

    def test_a_member_who_may_change_collections_is_offered_it(self):
        sign_in_member(self.client, "change_collection")

        response = self.client.get(self.page_url)

        self.assertContains(response, f'href="{self.settings_url}"')

    def test_a_member_who_may_not_change_collections_is_not_offered_it(self):
        sign_in_member(self.client, "view_collection")

        response = self.client.get(self.page_url)

        self.assertEqual(response.status_code, 200)
        self.assertNotContains(response, self.settings_url)

    def test_settings_open_on_the_first_tab(self):
        response = self.client.get(self.settings_url)

        self.assertRedirects(response, self.tab_url("describe"))


class TabStripTests(_Settings):
    def test_each_tab_links_the_others(self):
        for shown in TABS:
            response = self.client.get(self.tab_url(shown))

            self.assertEqual(response.status_code, 200)
            for tab in TABS:
                with self.subTest(shown=shown, tab=tab):
                    self.assertContains(response, f'href="{self.tab_url(tab)}"')

    def test_every_crumb_but_the_last_leads_somewhere(self):
        response = self.client.get(self.tab_url("describe"))

        *trail, leaf = response.context["breadcrumbs_items"]
        self.assertIsNone(leaf["url"])
        self.assertEqual([crumb["label"] for crumb in trail if not crumb["url"]], [])
        self.assertEqual(trail[-1], {"url": self.page_url, "label": self.variable.name})

    def test_no_tab_offers_a_delete(self):
        for tab in TABS:
            with self.subTest(tab=tab):
                self.assertNotContains(self.client.get(self.tab_url(tab)), "delete", status_code=200)

    def test_a_variable_is_not_found_under_another_collection(self):
        other = make_org_tree(make_organisation(), slug="other")["collection"]

        response = self.client.get(reverse("variable_settings", args=[other.pk, self.variable.pk, "describe"]))

        self.assertEqual(response.status_code, 404)


class DescribeTabTests(_Settings):
    def test_it_saves_name_description_and_the_two_switches(self):
        # An unticked checkbox is not posted.
        response = self.client.post(self.tab_url("describe"), {"name": "Air temperature", "description": "At 2 m."})

        self.assertRedirects(response, self.page_url)
        saved = self.saved()
        self.assertEqual((saved.name, saved.description), ("Air temperature", "At 2 m."))
        self.assertFalse(saved.is_active)
        self.assertFalse(saved.in_timeseries_store)

    def test_it_saves_what_the_variable_measures(self):
        self.client.post(self.tab_url("describe"), {**DESCRIBE, "standard_name": "air_temperature"})

        self.assertEqual(self.saved().standard_name, "air_temperature")

    def test_a_standard_name_that_is_not_one_is_refused(self):
        response = self.client.post(self.tab_url("describe"), {**DESCRIBE, "standard_name": "Air Temperature"})

        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "A CF standard name")
        self.assertEqual(self.saved().standard_name, "")

    def test_it_says_what_was_saved(self):
        response = self.client.post(self.tab_url("describe"), DESCRIBE, follow=True)

        self.assertContains(response, "Describe settings of Renamed saved.")

    def test_it_changes_nothing_but_its_own_fields(self):
        before = self.saved()

        self.client.post(
            self.tab_url("describe"),
            {
                **DESCRIBE,
                **NO_FORM,
                "source_unit": unit("K").pk,
                # Other tabs' fields, and the Styling surface's.
                "unit": unit("K").pk,
                "water": "on",
                "time_statistic": "sum",
                "statistic_window": "run_start",
                "value_min": "5",
                "value_max": "6",
            },
        )

        saved = self.saved()
        self.assertEqual(saved.name, "Renamed")
        self.assertEqual(self.no_form_values(saved), self.no_form_values(before))
        for field in ("unit_id", "water", "time_statistic", "statistic_window", "value_min", "value_max"):
            self.assertEqual(getattr(saved, field), getattr(before, field), field)

    def test_a_missing_name_is_refused_and_nothing_is_saved(self):
        name = self.variable.name

        response = self.client.post(self.tab_url("describe"), {"name": "", "description": "x"})

        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "This field is required.")
        self.assertEqual(self.saved().name, name)
        self.assertTrue(self.saved().is_active)

    def test_it_returns_to_where_it_was_launched_from(self):
        launched_from = reverse("catalog:index")

        response = self.client.post(self.tab_url("describe") + f"?next={launched_from}", DESCRIBE)

        self.assertRedirects(response, launched_from)

    def test_a_variable_switched_off_can_be_switched_on_again(self):
        Variable.objects.filter(pk=self.variable.pk).update(is_active=False)

        self.client.post(self.tab_url("describe"), DESCRIBE)

        self.assertTrue(self.saved().is_active)

    def test_a_fault_in_what_another_surface_owns_does_not_block_it(self):
        # A range the Styling surface would refuse: not this tab's to judge.
        Variable.objects.filter(pk=self.variable.pk).update(value_min=9, value_max=1)

        response = self.client.post(self.tab_url("describe"), DESCRIBE)

        self.assertRedirects(response, self.page_url)
        self.assertEqual(self.saved().name, "Renamed")

    def test_a_served_unit_its_source_cannot_reach_does_not_block_it(self):
        # A pair the Units tab would refuse, stored before anything refused it: not this tab's to judge.
        Variable.objects.filter(pk=self.variable.pk).update(source_unit=unit("K"), unit=unit("mm"))

        response = self.client.post(self.tab_url("describe"), DESCRIBE)

        self.assertRedirects(response, self.page_url)
        saved = self.saved()
        self.assertEqual(saved.name, "Renamed")
        self.assertEqual(saved.unit.symbol, "mm")


class UnitsTabTests(_Settings):
    def setUp(self):
        super().setUp()
        self.hold("K")

    def hold(self, symbol):
        """The Variable's bytes are in ``symbol`` and served so: said past the lock (ADR 0046 §8)."""
        self.variable.unit = unit(symbol)
        self.variable.correct_source_unit(unit(symbol))
        self.variable.save()

    def test_it_saves_the_served_unit_with_its_conversion(self):
        response = self.client.post(self.tab_url("units"), {"unit": unit("degC").pk})

        self.assertRedirects(response, self.page_url)
        saved = self.saved()
        self.assertEqual(saved.unit.symbol, "degC")
        self.assertEqual((saved.scale, saved.offset), (1.0, -273.15))

    def test_it_shows_the_source_unit_and_where_to_correct_it(self):
        response = self.client.get(self.tab_url("units"))

        correct = reverse("variable_correct_source_unit", args=[self.collection.pk, self.variable.pk])
        self.assertContains(response, str(unit("K")))
        # It comes back to this tab.
        self.assertContains(response, f'href="{correct}?next={self.tab_url("units")}"')
        self.assertNotContains(response, 'name="source_unit"')

    def test_a_unit_the_source_cannot_be_converted_to_is_refused_with_the_reason(self):
        response = self.client.post(self.tab_url("units"), {"unit": unit("m/s").pk})

        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "Cannot convert from K to m/s: incompatible dimensions.")
        self.assertEqual(self.saved().unit.symbol, "K")

    def test_kg_m2_is_served_as_mm_only_when_it_is_water(self):
        self.hold("kg m-2")

        refused = self.client.post(self.tab_url("units"), {"unit": unit("mm").pk})

        self.assertEqual(refused.status_code, 200)
        self.assertContains(refused, "holds only for water")
        self.assertEqual(self.saved().unit.symbol, "kg m-2")

        saved = self.client.post(self.tab_url("units"), {"unit": unit("mm").pk, "water": "on"})

        self.assertRedirects(saved, self.page_url)
        self.assertEqual(self.saved().unit.symbol, "mm")
        self.assertTrue(self.saved().water)

    def test_it_explains_the_water_rule(self):
        response = self.client.get(self.tab_url("units"))

        self.assertContains(response, "kg m-2 and mm")

    def test_it_changes_nothing_but_its_own_fields(self):
        before = self.saved()

        self.client.post(
            self.tab_url("units"),
            {
                "unit": unit("degC").pk,
                **NO_FORM,
                "source_unit": unit("degF").pk,
                "name": "Renamed",
                "is_active": "",
                "time_statistic": "sum",
                "statistic_window": "run_start",
            },
        )

        saved = self.saved()
        self.assertEqual(saved.unit.symbol, "degC")
        self.assertEqual(self.no_form_values(saved), self.no_form_values(before))
        for field in ("name", "is_active", "in_timeseries_store", "time_statistic", "statistic_window"):
            self.assertEqual(getattr(saved, field), getattr(before, field), field)


class TimeStatisticTabTests(_Settings):
    def test_it_saves_the_statistic_and_its_window(self):
        response = self.client.post(
            self.tab_url("time-statistic"), {"time_statistic": "sum", "statistic_window": "run_start"}
        )

        self.assertRedirects(response, self.page_url)
        saved = self.saved()
        self.assertEqual((saved.time_statistic, saved.statistic_window), ("sum", "run_start"))

    def test_a_statistic_over_no_window_is_refused_with_the_reason(self):
        response = self.client.post(self.tab_url("time-statistic"), {"time_statistic": "max", "statistic_window": ""})

        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "Say which window this statistic is over.")
        self.assertEqual(self.saved().time_statistic, "instant")

    def test_a_total_that_resets_is_saved_with_its_hours_between_resets(self):
        self.client.post(
            self.tab_url("time-statistic"),
            {"time_statistic": "sum", "statistic_window": "since_reset", "statistic_reset_hours": "6"},
        )

        self.assertEqual(self.saved().declared, Declared("sum", "since_reset", 6))
        self.assertContains(self.client.get(self.page_url), "Since its last reset, every 6 hours")

    def test_a_total_that_resets_must_say_how_often(self):
        for hours in ("", "0"):
            with self.subTest(hours):
                response = self.client.post(
                    self.tab_url("time-statistic"),
                    {"time_statistic": "sum", "statistic_window": "since_reset", "statistic_reset_hours": hours},
                )
                self.assertEqual(response.status_code, 200)
                self.assertIn("statistic_reset_hours", response.context["form"].errors)
        self.assertEqual(self.saved().time_statistic, "instant")

    def test_only_a_total_that_resets_keeps_hours_between_resets(self):
        self.client.post(
            self.tab_url("time-statistic"),
            {"time_statistic": "sum", "statistic_window": "run_start", "statistic_reset_hours": "6"},
        )

        self.assertEqual(self.saved().declared, Declared("sum", "run_start"))

    def test_an_instantaneous_value_is_saved_whatever_is_left_of_a_window(self):
        """Its window and hours are hidden: what is wrong with them could not be mended."""
        for hours in ("", "0", "often"):
            with self.subTest(hours):
                Variable.objects.filter(pk=self.variable.pk).update(
                    time_statistic="sum", statistic_window="since_reset", statistic_reset_hours=6
                )
                response = self.client.post(
                    self.tab_url("time-statistic"),
                    {"time_statistic": "instant", "statistic_window": "since_reset", "statistic_reset_hours": hours},
                )
                self.assertRedirects(response, self.page_url)
                self.assertEqual(self.saved().declared, Declared("instant", ""))

    def test_the_page_hides_a_window_from_an_instantaneous_value(self):
        response = self.client.get(self.tab_url("time-statistic"))

        self.assertContains(response, 'data-controller="w-rules"')
        self.assertContains(response, 'data-w-rules-target="show"', count=2)
        self.assertContains(response, "&quot;statistic_window&quot;: [&quot;since_reset&quot;]")

    def test_an_instantaneous_value_is_over_no_window(self):
        Variable.objects.filter(pk=self.variable.pk).update(time_statistic="sum", statistic_window="run_start")

        self.client.post(self.tab_url("time-statistic"), {"time_statistic": "instant", "statistic_window": "run_start"})

        saved = self.saved()
        self.assertEqual((saved.time_statistic, saved.statistic_window), ("instant", ""))

    def test_it_changes_nothing_but_its_own_fields(self):
        before = self.saved()

        self.client.post(
            self.tab_url("time-statistic"),
            {
                "time_statistic": "mean",
                "statistic_window": "preceding_interval",
                **NO_FORM,
                "source_unit": unit("K").pk,
                "unit": unit("K").pk,
                "water": "on",
                "name": "Renamed",
                "is_active": "",
            },
        )

        saved = self.saved()
        self.assertEqual(saved.time_statistic, "mean")
        self.assertEqual(self.no_form_values(saved), self.no_form_values(before))
        for field in ("name", "is_active", "unit_id", "water"):
            self.assertEqual(getattr(saved, field), getattr(before, field), field)


class TimeStatisticOfAFixedFieldTests(_Settings):
    """A Fixed field is held at each run's first step only, where a statistic has
    none (#969): a Variable mapped as one stays instantaneous until it is unticked."""

    def setUp(self):
        from georiva.harvest.models import HarvestFeed, VariableMapping

        super().setUp()
        feed = HarvestFeed.objects.create(
            name="Upstream",
            catalog=self.collection.catalog,
            upstream_url="https://stac.upstream.example/catalog.json",
            upstream_collection_id="orography",
        )
        self.mapping = VariableMapping.objects.create(
            feed=feed, asset_key="orography", variable=self.variable, fixed_field=True
        )

    def post(self, statistic, window):
        posted = {"time_statistic": statistic, "statistic_window": window}
        return self.client.post(self.tab_url("time-statistic"), posted)

    def test_a_statistic_is_refused_with_the_reason(self):
        response = self.post("sum", "run_start")

        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "mapped as a fixed field")
        self.assertEqual(self.saved().time_statistic, "instant")

    def test_it_stays_instantaneous_without_complaint(self):
        response = self.post("instant", "")

        self.assertRedirects(response, self.page_url)

    def test_once_unticked_a_statistic_is_saved(self):
        self.mapping.fixed_field = False
        self.mapping.save()

        self.post("sum", "run_start")

        self.assertEqual(self.saved().time_statistic, "sum")


class PermissionTests(_Settings):
    def assertRefused(self, response):
        # Wagtail's admin answers a PermissionDenied with a redirect home and a message.
        self.assertRedirects(response, reverse("wagtailadmin_home"), fetch_redirect_response=False)

    def test_a_member_who_may_not_change_collections_is_refused_at_each_tab(self):
        sign_in_member(self.client, "view_collection")

        for tab in TABS:
            with self.subTest(tab=tab):
                self.assertRefused(self.client.get(self.tab_url(tab)))
                self.assertRefused(self.client.post(self.tab_url(tab), {**DESCRIBE, "time_statistic": "sum"}))
        self.assertRefused(self.client.get(self.settings_url))
        self.assertNotEqual(self.saved().name, "Renamed")

    def test_changing_collections_is_all_a_member_needs(self):
        sign_in_member(self.client, "change_collection")

        self.client.post(self.tab_url("describe"), DESCRIBE)

        self.assertEqual(self.saved().name, "Renamed")


class TenancyTests(_Settings):
    def test_a_member_of_another_organisation_does_not_find_it(self):
        dial_org(self.client, "other-org")
        sign_in_member(self.client, "change_collection", slug="other-org")

        for tab in TABS:
            with self.subTest(tab=tab):
                self.assertEqual(self.client.get(self.tab_url(tab)).status_code, 404)
                self.assertEqual(self.client.post(self.tab_url(tab), DESCRIBE).status_code, 404)
        self.assertEqual(self.client.get(self.settings_url).status_code, 404)
        self.assertNotEqual(self.saved().name, "Renamed")

    def test_the_instance_admin_does_not_find_another_organisations_variable_here(self):
        theirs = make_org_tree(make_organisation("other-org"))["variable"]

        for tab in TABS:
            with self.subTest(tab=tab):
                self.assertEqual(self.client.get(self.tab_url(tab, theirs)).status_code, 404)


class HistoryTests(_Settings):
    def test_a_save_appears_in_the_collection_pages_history_with_who_made_it(self):
        sign_in_member(self.client, "change_collection", username="amina")
        self.client.post(self.tab_url("describe"), DESCRIBE)

        response = self.client.get(self.page_url)

        rows = response.context["history"].rows
        self.assertEqual([(row.actor, row.summary) for row in rows], [("amina", "Describe settings of Renamed saved")])
        self.assertContains(response, "Describe settings of Renamed saved")

    def test_it_is_in_the_full_history_too(self):
        self.client.post(self.tab_url("time-statistic"), {"time_statistic": "sum", "statistic_window": "run_start"})

        response = self.client.get(reverse("collection_history", args=[self.collection.pk]))

        rows = response.context["page"].rows
        self.assertEqual(
            [(row.actor, row.summary) for row in rows],
            [("manager", f"Time statistic settings of {self.variable.name} saved")],
        )

    def test_another_collections_variables_are_not_in_it(self):
        other = make_org_tree(make_organisation(), slug="other")["variable"]
        self.client.post(self.tab_url("describe", other), DESCRIBE)

        response = self.client.get(self.page_url)

        self.assertEqual(response.context["history"].rows, [])
