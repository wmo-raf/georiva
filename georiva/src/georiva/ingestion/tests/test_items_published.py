"""Ingestion says which Items it published, so products reading them can run (ADR 0066 §8).

``items_published`` fires once per file and collection, after commit, with the
Items written. Ingestion does not know who listens.
"""

from unittest.mock import MagicMock

from django.test import TestCase

from georiva.ingestion.domain_signals import items_published
from georiva.ingestion.tests.test_file_events import KEY, TIMES, _process, _tree
from georiva.organisations.testing import make_organisation


class ItemsPublishedTests(TestCase):
    def setUp(self):
        _, self.collection = _tree(make_organisation("kenya"))
        self.receiver = MagicMock()
        items_published.connect(self.receiver, dispatch_uid="test_items_published")
        self.addCleanup(items_published.disconnect, dispatch_uid="test_items_published")

    def test_a_published_file_names_its_collection_and_items_once(self):
        with self.captureOnCommitCallbacks(execute=True):
            _process(KEY, TIMES)

        self.receiver.assert_called_once()
        kwargs = self.receiver.call_args.kwargs
        self.assertEqual(kwargs["collection"], self.collection)
        self.assertEqual(len(kwargs["items"]), len(TIMES))

    def test_a_file_that_published_nothing_says_nothing(self):
        with self.captureOnCommitCallbacks(execute=True):
            _process(KEY, TIMES, fail=True)

        self.receiver.assert_not_called()
