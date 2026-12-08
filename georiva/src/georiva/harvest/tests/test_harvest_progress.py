"""
A harvest names its stages as it goes, so a running one says what it is doing
and a finished one how long each part took (ADR 0031 §10).
"""

from django.test import TestCase

from georiva.harvest.harvester import CHECKING, INDEXING, LISTING, RECORDING, REMOVING
from georiva.sources.models import FetchRun

from .support import HarvestFeedMixin, day, rain_href
from .test_store_harvest import StoreFeedMixin


def _by_name(run):
    return {phase["name"]: phase for phase in run.phases}


class HarvestStagesTests(HarvestFeedMixin, TestCase):
    def test_a_harvest_runs_through_its_stages_in_order(self):
        self.map_variable("rainfall")
        self.upstream.add_item(day(1), {"rainfall": rain_href(1)})

        self.harvest()

        run = FetchRun.objects.get()
        self.assertEqual([p["name"] for p in run.phases], [CHECKING, LISTING, INDEXING, REMOVING])
        self.assertEqual({p["status"] for p in run.phases}, {"done"})

    def test_indexing_counts_its_items_out_of_the_window_and_what_it_wrote(self):
        self.map_variable("rainfall")
        for n in (1, 2, 3):
            self.upstream.add_item(day(n), {"rainfall": rain_href(n)})

        self.harvest()

        indexing = _by_name(FetchRun.objects.get())[INDEXING]
        self.assertEqual((indexing["position"], indexing["total"]), (3, 3))
        self.assertEqual(indexing["counts"], {"indexed": 3, "updated": 0, "rejected": 0})

    def test_a_harvest_that_cannot_list_its_window_fails_in_listing(self):
        self.map_variable("rainfall")
        self.upstream.unreachable = "upstream catalog unreachable"

        self.harvest()

        phases = _by_name(FetchRun.objects.get())
        self.assertEqual(phases[CHECKING]["status"], "done")
        self.assertEqual(phases[LISTING]["status"], "failed")
        self.assertEqual((phases[INDEXING]["status"], phases[REMOVING]["status"]), ("pending", "pending"))


class StoreHarvestStagesTests(StoreFeedMixin, TestCase):
    def test_a_store_harvest_records_its_runs_last(self):
        self.hold("temperature_2m", 0, 3)

        self.harvest()

        run = FetchRun.objects.get()
        self.assertEqual([p["name"] for p in run.phases], [CHECKING, LISTING, INDEXING, REMOVING, RECORDING])
        self.assertEqual({p["status"] for p in run.phases}, {"done"})
