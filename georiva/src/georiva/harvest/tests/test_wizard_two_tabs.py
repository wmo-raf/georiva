"""
The Harvest Feed Wizard open in two tabs of one browser (#1077): a session holds
one wizard, so a page is saved only while the wizard still stands where that
page was opened, and a slow read never puts back a wizard that has moved on.

Driven through the wizard's own pages; the only fake is the Upstream.
"""

from unittest import mock

from django.test import TestCase
from django.urls import reverse

from georiva.harvest.models import HarvestFeed
from georiva.harvest.upstream import UpstreamCollection

from .test_harvest_wizard import WizardMixin, step
from .test_harvest_wizard_store import STATIC, StoreWizardMixin
from .test_settings_add_variables import StoreFeedMixin

CHIRPS, NDVI = "rainfall_chirps_monthly", "ndvi"


class TwoTabsMixin(WizardMixin):
    def setUp(self):
        super().setUp()
        self.upstream.collections = [*self.upstream.collections, UpstreamCollection(id=NDVI, title="NDVI")]

    def other_tab_opens(self, collection_id):
        """Another tab picks a collection of the catalog and looks at what was found."""
        self.upstream.collection_id = collection_id
        self.pick_collection(collection_id)
        self.client.get(step(3))

    def said(self, response):
        """What the page a refused form leads to says."""
        page = self.client.get(response.url, follow=True)
        return self.errors(page), page


class APageOfAnotherCollectionTests(TwoTabsMixin, TestCase):
    def test_step_5_never_saves_the_collection_another_tab_opened(self):
        self.reach_step(5)
        chirps = self.open_page(5)
        self.other_tab_opens(NDVI)
        self.choose_images(name_0="Greenness")

        refused = self.save(**chirps)

        self.assertFalse(HarvestFeed.objects.exists())
        said, page = self.said(refused)
        self.assertIn("Nothing was saved", said)
        self.assertIn("CHIRPS monthly rainfall", said)
        self.assertIn("NDVI", said)
        self.assertContains(page, step(2))
        self.assertTemplateUsed(page, "georivaharvest/wizard_step5_save.html")
        # The other tab's work is where it was, and can be saved.
        self.assertContains(page, "<strong>Greenness</strong>")
        self.save(feed_name="NDVI")
        self.assertEqual(HarvestFeed.objects.get().upstream_collection_id, NDVI)

    def test_step_4_never_names_the_images_of_the_collection_another_tab_opened(self):
        self.reach_step(4)
        chirps = self.open_page(4)
        self.other_tab_opens(NDVI)

        refused = self.choose_images(**chirps)

        self.assertRedirects(refused, step(4), fetch_redirect_response=False)
        said, page = self.said(refused)
        self.assertIn("Nothing was saved", said)
        self.assertEqual(page.context["rows"][0]["name"], "Monthly rainfall")
        self.assertRedirects(self.client.get(step(5)), step(4), msg_prefix="nothing was chosen for NDVI")

    def test_a_page_is_refused_while_the_other_collection_is_still_being_checked(self):
        self.reach_step(4)
        chirps = self.open_page(4)
        self.hold_surveys = True
        self.pick_collection(NDVI)

        said, page = self.said(self.choose_images(**chirps))

        self.assertIn("NDVI", said)
        self.assertTemplateUsed(page, "georivaharvest/wizard_step3_checking.html")

    def test_the_same_collection_of_another_catalog_is_another_collection(self):
        self.reach_step(5)
        first = self.open_page(5)
        self.give_address("https://another.example/stac")
        self.pick_collection()
        self.client.get(step(3))
        self.choose_images()

        self.save(**first)

        self.assertFalse(HarvestFeed.objects.exists())

    def test_what_another_tab_chose_to_show_is_not_saved_from_a_page_that_showed_something_else(self):
        self.reach_step(5)
        first = self.open_page(5)
        self.choose_images(name_0="Rain, renamed")

        refused = self.save(**first)

        self.assertFalse(HarvestFeed.objects.exists())
        said, page = self.said(refused)
        self.assertIn("changed", said)
        self.assertContains(page, "<strong>Rain, renamed</strong>")

    def test_the_same_choices_made_again_leave_an_open_page_good(self):
        self.reach_step(5)
        first = self.open_page(5)
        self.choose_images()

        self.save(**first)

        self.assertEqual(HarvestFeed.objects.get().upstream_collection_id, CHIRPS)

    def test_a_page_sent_after_the_wizard_was_finished_says_so(self):
        self.reach_step(5)
        first = self.open_page(5)
        self.save()

        said, page = self.said(self.save(**first))

        self.assertEqual(HarvestFeed.objects.count(), 1)
        self.assertIn("Nothing was saved", said)
        self.assertContains(page, reverse("feed_list"))

    def test_a_form_that_does_not_say_what_it_was_opened_on_is_not_saved(self):
        self.reach_step(5)

        self.save(wizard_page="")

        self.assertFalse(HarvestFeed.objects.exists())


class ASlowReadTests(StoreWizardMixin, TestCase):
    """A read of a store's fields may take a minute, and the operator may go on meanwhile."""

    def setUp(self):
        super().setUp()
        self.upstream.collections = [*self.upstream.collections, UpstreamCollection(id="other", title="Other")]
        self.reach_fields()

    def meanwhile(self, happens):
        """While the next read of the store runs, `happens`, once."""
        real = self.upstream.sample_store

        def slow(*args, **kwargs):
            with mock.patch.object(self.upstream, "sample_store", real):
                happens()
            return real(*args, **kwargs)

        return mock.patch.object(self.upstream, "sample_store", slow)

    def pick_other(self):
        self.hold_surveys = True
        self.pick_collection("other")

    def read(self, *indexes):
        ticks = {f"use_{index}": "on" for index in indexes}
        data = {**ticks, "allow_0": "on", "allow_store": "on", "want": [str(index) for index in indexes]}
        return self.post_page(4, data, url=reverse("harvest_wizard_step4_read"))

    def test_a_read_that_ends_after_another_collection_was_picked_leaves_it_picked(self):
        with self.meanwhile(self.pick_other):
            answer = self.read(0)

        self.assertEqual(answer.status_code, 409)
        self.assertIn("Other", answer.json()["error"])
        page = self.client.get(step(3))
        self.assertTemplateUsed(page, "georivaharvest/wizard_step3_checking.html")
        self.assertContains(page, "Other")

    def test_continue_that_ends_after_another_collection_was_picked_saves_nothing(self):
        with self.meanwhile(self.pick_other):
            refused = self.tick(0)

        page = self.client.get(refused.url, follow=True)
        self.assertTemplateUsed(page, "georivaharvest/wizard_step3_checking.html")
        self.assertIn("Nothing was saved", self.errors(page))
        self.assertNotIn("GeoRiva read one map", self.errors(page))

    def test_two_reads_at_once_keep_what_each_read(self):
        wind = next(row["index"] for row in self.client.get(step(4)).context["rows"] if row["path"] == "wind_u_10m")
        with self.meanwhile(lambda: self.read(wind)):
            self.read(0)
        asked = len(self.upstream.samples_asked)

        cards = self.read(0, wind).json()["cards"]

        self.assertEqual(set(cards), {"0", str(wind)})
        self.assertEqual(len(self.upstream.samples_asked), asked, "neither was read again")

    def test_what_was_chosen_meanwhile_for_the_same_collection_is_kept(self):
        self.tick(0)
        wind = next(row["index"] for row in self.client.get(step(4)).context["rows"] if row["path"] == "wind_u_10m")
        with self.meanwhile(self.choose_temperature):
            self.read(wind)

        self.assertContains(self.client.get(step(5)), "<strong>Temperature</strong>")


class ASlowReadOnAddFromTheCatalogTests(StoreFeedMixin, TestCase):
    def test_it_leaves_a_wizard_opened_meanwhile_as_it_is(self):
        shown = self.open_add()
        u = self.rows(shown)["wind_u_10m"]
        check = shown.redirect_chain[-1][0].split("check=")[1]
        real = self.upstream.sample_store

        def slow(*args, **kwargs):
            self.give_address(STATIC)
            return real(*args, **kwargs)

        with mock.patch.object(self.upstream, "sample_store", slow):
            read_url = reverse("harvest_add_variables_read", kwargs={"pk": self.feed.pk})
            answer = self.client.post(f"{read_url}?check={check}", {f"use_{u}": "on", "want": str(u)})

        self.assertIn(str(u), answer.json()["cards"])
        self.assertEqual(self.client.get(step(2)).status_code, 200)
        asked = len(self.upstream.samples_asked)
        self.client.post(f"{read_url}?check={check}", {f"use_{u}": "on", "want": str(u)})
        self.assertEqual(len(self.upstream.samples_asked), asked, "what was read is kept")
