"""A fetched file that failed for good is asked of its source again, less and less often (#1074).

It stays in the sources bucket, where it used to count as held for ever: a truncated download,
or a file its provider corrected, never arrived.
"""

from datetime import datetime, timedelta
from unittest.mock import patch

from georiva.core.storage import BucketType, storage
from georiva.ingestion.models import FileIngestion
from georiva.ingestion.tests.test_whether_data_is_gone import OneFilePerVariableFixture, netcdf
from georiva.sources.models import DataFeedCollectionLink

MAX = FileIngestion.MAX_RETRIES


class AFailedFileFetchedAgainTests(OneFilePerVariableFixture):
    def setUp(self):
        super().setUp()
        self.ahead = timedelta(0)
        test = self

        class Clock(datetime):
            @classmethod
            def now(cls, tz=None):
                return datetime.now(tz) + test.ahead

        # What ``timezone.now`` reads: an event's time is its default, taken before a test could patch it.
        self.enterContext(patch("django.utils.timezone.datetime", Clock))
        self.good = netcdf("t", leads=[6])
        self.broken = self.good[:3000]
        self.assertEqual(self.fetch({"a": self.broken}), ["a"])
        self.fail_for_good()

    def fail_for_good(self):
        self.work()
        for _ in range(MAX):
            self.sweep()
        self.assertEqual((self.row().status, self.row().retry_count), ("failed", MAX))

    def pass_time(self, **delta):
        self.ahead += timedelta(**delta)

    def test_a_good_copy_arrives_a_day_after_the_failure(self):
        self.pass_time(hours=22)
        self.assertEqual(self.fetch({"a": self.good}), [])

        self.pass_time(hours=2)
        self.assertEqual(self.fetch({"a": self.good}), ["a"])
        self.work()

        self.assertEqual((self.row().status, self.served()), ("completed", {("t", 6): 6}))

    def test_one_that_keeps_failing_is_asked_for_after_twice_as_long_each_time(self):
        """A month of a feed that ticks every 12 hours: five downloads, not sixty."""
        fetched_on = []
        for half_day in range(1, 61):
            self.pass_time(hours=12)
            if self.fetch({"a": self.broken}):
                fetched_on.append(half_day / 2)
                self.fail_for_good()

        self.assertEqual(fetched_on, [1, 2, 4, 8, 16])

    def test_a_file_with_attempts_left_is_not_fetched_again(self):
        FileIngestion.objects.update(retry_count=MAX - 1)
        self.pass_time(days=5)

        self.assertEqual(self.fetch({"a": self.good}), [])

    def test_a_cancelled_file_stays_cancelled(self):
        FileIngestion.reset_for_reingest(BucketType.SOURCES, self.key("a"))
        FileIngestion.mark_cancelled(BucketType.SOURCES, self.key("a"), "nobody", waiting=True)
        self.pass_time(days=30)

        self.assertEqual(self.fetch({"a": self.good}), [])
        self.assertTrue(self.row().was_cancelled)

    def test_a_failure_after_a_success_long_ago_is_a_new_failure(self):
        """The wait grows with the failure, not with the age of the file."""
        self.pass_time(days=1)
        self.fetch({"a": self.good})
        self.work()
        self.assertEqual(self.row().status, "completed")
        self.pass_time(days=60)
        self.fetch({"a": self.broken})
        self.fail_for_good()

        self.pass_time(days=1)

        self.assertEqual(self.fetch({"a": self.good}), ["a"])

    def test_another_collection_of_the_feed_does_not_copy_the_broken_file(self):
        first, second = self.collection, self.make_sibling()
        for collection in (first, second):
            DataFeedCollectionLink.objects.get_or_create(data_feed=self.feed, collection=collection)
        self.collection = second

        self.assertEqual(self.fetch({"a": self.good}), ["a"])

        self.assertEqual(storage.sources.read_bytes(self.key("a").replace("/surface/", "/upper/")), self.good)

    def make_sibling(self):
        return type(self.collection).objects.create(catalog=self.catalog, name="Upper", slug="upper", is_forecast=True)
