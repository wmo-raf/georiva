"""A process keeps the stores a session asks it to keep, for the next session (ADR 0046 §12, #984)."""

from datetime import timedelta
from unittest import mock

import numpy as np
from django.test import SimpleTestCase
from django.utils import timezone

from georiva.core import values
from georiva.core.values import store as store_module
from georiva.harvest import upstream
from georiva.harvest.testing import LocalStore, StoreArray

ARRAY = "temperature_2m"


class KeptStoresTests(SimpleTestCase):
    def setUp(self):
        store_module.KEPT.clear()
        self.addCleanup(store_module.KEPT.clear)
        self.edition = 0.0
        self.store = LocalStore(self, arrays=[StoreArray(ARRAY, values=self.written)])
        self.since = timezone.now() - timedelta(hours=1)
        patcher = mock.patch.object(upstream, "open_repository", wraps=upstream.open_repository)
        self.opened = patcher.start()
        self.addCleanup(patcher.stop)

    def written(self, run, step):
        return np.full((4, 8), self.edition, dtype="f4")

    def rewrite(self, edition):
        """The Upstream writes every field again, in a new commit."""
        self.edition = edition

        def build(store):
            import zarr

            zarr.open_array(store, path=ARRAY, mode="r+")[:] = edition

        self.store.commit(build)

    def read(self, *, since, places=None, step=0):
        with values.session(stores_opened_since=since) as s:
            return float(s.field(self.store.at(ARRAY, 0, step, places=places)).data[0, 0])

    def test_a_later_session_reads_the_store_an_earlier_one_opened(self):
        self.read(since=self.since)
        self.read(since=self.since, step=1)

        self.assertEqual(self.opened.call_count, 1)

    def test_a_session_that_does_not_ask_opens_its_own_and_leaves_none(self):
        self.read(since=self.since)
        self.read(since=None)
        self.assertEqual(self.opened.call_count, 2)

        store_module.KEPT.clear()
        self.read(since=None)
        self.read(since=self.since)
        self.assertEqual(self.opened.call_count, 4)

    def test_a_store_opened_before_the_time_asked_for_is_opened_again(self):
        self.assertEqual(self.read(since=self.since), 0.0)
        self.rewrite(7.0)

        self.assertEqual(self.read(since=self.since), 0.0)
        self.assertEqual(self.read(since=timezone.now()), 7.0)
        # The newer one took its place.
        self.assertEqual(self.read(since=self.since), 7.0)

    def test_a_store_is_not_kept_past_its_age(self):
        self.read(since=self.since)
        with mock.patch.object(store_module, "KEPT_FOR", timedelta(0)):
            self.read(since=self.since)

        self.assertEqual(self.opened.call_count, 2)

    def test_the_same_store_under_other_pins_is_another(self):
        self.read(since=self.since)
        self.read(since=self.since, places={"s3://bucket/": "us-west-2"})

        self.assertEqual(self.opened.call_count, 2)

    def test_the_least_recently_read_makes_room(self):
        first, second, third = ({f"s3://bucket-{n}/": "us-west-2"} for n in range(3))
        with mock.patch.object(store_module, "KEPT_STORES", 2):
            for places in (first, second, first, third):
                self.read(since=self.since, places=places)
            self.assertEqual(self.opened.call_count, 3)
            self.read(since=self.since, places=first)
            self.assertEqual(self.opened.call_count, 3)
            self.read(since=self.since, places=second)
            self.assertEqual(self.opened.call_count, 4)

    def test_a_store_that_fails_a_read_is_opened_again_by_the_next(self):
        self.read(since=self.since)
        with (
            mock.patch.object(store_module._OpenStore, "field", side_effect=OSError("gone")),
            self.assertRaises(OSError),
        ):
            self.read(since=self.since, step=1)
        self.read(since=self.since, step=1)

        self.assertEqual(self.opened.call_count, 2)

    def test_a_step_the_store_does_not_hold_lets_go_of_nothing(self):
        self.store.runs.append(self.store.runs[-1] + timedelta(days=1))
        self.read(since=self.since)
        with values.session(stores_opened_since=self.since) as s, self.assertRaises(values.StepNotHeld):
            s.field(self.store.at(ARRAY, 2, 0))
        self.read(since=self.since)

        self.assertEqual(self.opened.call_count, 1)
