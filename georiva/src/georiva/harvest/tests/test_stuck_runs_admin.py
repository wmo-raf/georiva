"""An admin sees why a store run does not close (ADR 0062).

A harvest records each open run's Shortfall; the Feeds card says Stuck once, as its
health, and the feed's page flags its Stuck runs and opens the newest, whose page names each short
Variable, the steps it lacks, and where the store declares its array otherwise.
"""

from bs4 import BeautifulSoup
from django.contrib.auth import get_user_model
from django.test import TestCase
from django.urls import reverse

from georiva.core.models import Variable
from georiva.core.time_statistic import Declared
from georiva.core.views import feed_settings
from georiva.organisations.testing import dial_org

from .test_store_harvest import RUN_STEP_GRID, WHOLE_FIELD, StoreFeedMixin, hours
from .test_store_runs import CLOUD, StoreRunsMixin

User = get_user_model()


class StuckRunsAdminTests(StoreRunsMixin, TestCase):
    arrays = {**StoreFeedMixin.arrays, CLOUD: (RUN_STEP_GRID, WHOLE_FIELD)}

    def setUp(self):
        from georiva.sources.tests.support import ensure_base_datafeed_viewset

        super().setUp()
        ensure_base_datafeed_viewset()
        # Declared instant, as the GFS Variables were: the store holds no step of it at lead 0.
        self.cloud = self.map_variable(CLOUD, "total-cloud-cover")
        self.upstream.declare(CLOUD, Declared("mean", "preceding_interval"))
        self.newer = self.run + hours(6)
        for run in (self.run, self.newer):
            self.hold_run("temperature_2m", run=run)
            self.hold(CLOUD, 3, 6, run=run)
        with self.assertLogs("georiva.core.models.variable", "WARNING"):
            self.harvest()
        self.client.force_login(User.objects.create_superuser("op", "op@test.com", "pw"))
        dial_org(self.client, self.organisation.slug)

    def run_url(self, run=None):
        return reverse("run_ingestion_detail", args=[self.record(run).pk])

    def stuck_chip(self, response):
        return BeautifulSoup(response.content, "html.parser").select_one("a.gr-status--warning")

    def stuck_chip_link(self, soup):
        return soup.select_one("a.gr-status--warning")

    def test_the_feeds_card_says_stuck_once(self):
        # Its health already says Stuck; its page opens the run.
        card = BeautifulSoup(self.client.get(reverse("feed_list")).content, "html.parser")

        self.assertIn("Stuck", card.select_one(".gr-status--warning").get_text())
        self.assertIsNone(self.stuck_chip_link(card))

    def test_the_feeds_page_flags_it_too(self):
        chip = self.stuck_chip(self.client.get(reverse("data_feed_detail", kwargs={"pk": self.feed.pk})))

        self.assertEqual(chip["href"], self.run_url())

    def test_the_run_page_names_the_short_variable_and_the_step_it_lacks(self):
        response = self.client.get(self.run_url())

        self.assertContains(response, "Why this run is open")
        panel = BeautifulSoup(response.content, "html.parser").select_one(".gr-run__why")
        row = panel.select_one("tbody tr")
        time_statistic = feed_settings.variable_url(self.feed, self.cloud, "time-statistic")
        self.assertEqual(row.select_one("a")["href"], time_statistic)
        self.assertIn("2 / 3", row.get_text())
        self.assertIn("+0h", row.get_text())
        self.assertIn(
            "The store says mean, over the interval before each step; this variable says instantaneous.",
            " ".join(row.get_text().split()),
        )
        self.assertEqual(len(panel.select("tbody tr")), 1)
        self.assertIsNotNone(panel.select_one('input[name="action"][value="fetch_now"]'))

    def test_the_newest_run_explains_itself_but_is_not_stuck(self):
        response = self.client.get(self.run_url(self.newer))

        self.assertContains(response, "Why this run is open")
        self.assertNotContains(response, ">Stuck<")

    def test_a_whole_run_has_no_panel_and_no_flag(self):
        Variable.objects.filter(pk=self.cloud.pk).update(time_statistic="mean", statistic_window="preceding_interval")
        self.harvest()

        self.assertTrue(self.record().is_complete)
        self.assertNotContains(self.client.get(self.run_url()), "Why this run is open")
        self.assertIsNone(self.stuck_chip(self.client.get(reverse("feed_list"))))

    def test_the_time_statistic_tab_says_what_the_store_declares(self):
        url = feed_settings.variable_url(self.feed, self.cloud, "time-statistic")

        self.assertContains(self.client.get(url), "The store declares this array as mean, over the interval")

        Variable.objects.filter(pk=self.cloud.pk).update(time_statistic="mean", statistic_window="preceding_interval")
        self.assertNotContains(self.client.get(url), "The store declares this array")


class FixedStatisticRunsAdminTests(StoreRunsMixin, TestCase):
    """A statistic mapped as a Fixed field is expected at its run's first step only,
    which it has none of: its runs never close, and the run page says why, sending
    the operator to its mapping, not its Time statistic."""

    arrays = {**StoreFeedMixin.arrays, CLOUD: (RUN_STEP_GRID, WHOLE_FIELD)}

    def setUp(self):
        from georiva.sources.tests.support import ensure_base_datafeed_viewset

        super().setUp()
        ensure_base_datafeed_viewset()
        self.cloud = self.map_variable(CLOUD, "total-cloud-cover", fixed_field=True)
        Variable.objects.filter(pk=self.cloud.pk).update(time_statistic="mean", statistic_window="preceding_interval")
        self.upstream.declare(CLOUD, Declared("mean", "preceding_interval"))
        for run in (self.run, self.run + hours(6)):
            self.hold_run("temperature_2m", run=run)
            self.hold(CLOUD, 3, 6, run=run)
        self.harvest()
        self.client.force_login(User.objects.create_superuser("op", "op@test.com", "pw"))
        dial_org(self.client, self.organisation.slug)

    def test_the_run_is_stuck(self):
        self.assertTrue(self.record().is_stuck)

    def test_the_run_page_says_it_is_mapped_fixed_and_links_to_its_mapping(self):
        response = self.client.get(reverse("run_ingestion_detail", args=[self.record().pk]))

        row = BeautifulSoup(response.content, "html.parser").select_one(".gr-run__why tbody tr")
        self.assertEqual(row.select_one("a")["href"], feed_settings.variable_url(self.feed, self.cloud, "mapping"))
        self.assertIn("mapped as a fixed field", " ".join(row.get_text().split()))
        self.assertNotIn("holds none of this array whole", row.get_text())

    def test_unticking_fixed_field_closes_it_at_the_next_harvest(self):
        self.feed.variable_mappings.filter(asset_key=CLOUD).update(fixed_field=False)

        self.harvest()

        self.assertTrue(self.record().is_complete)
