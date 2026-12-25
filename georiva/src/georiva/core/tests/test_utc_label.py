"""Times in the admin's text name their zone, and are UTC's whatever zone they are held in (#1079)."""

from datetime import UTC, datetime, timedelta, timezone

from django.test import SimpleTestCase

from georiva.core.models import Item
from georiva.core.utils import utc_label
from georiva.events.models import EventsPurged
from georiva.ingestion.models import PushFeedOverdue
from georiva.processing.products.unit_list import _period_title
from georiva.processing.views import steps

IN_NAIROBI = datetime(2026, 3, 1, 9, 0, tzinfo=timezone(timedelta(hours=3)))
SAID = "2026-03-01 06:00 UTC"


class UtcLabelTests(SimpleTestCase):
    def test_a_time_is_converted_and_one_with_no_zone_is_utc_already(self):
        for moment in (IN_NAIROBI, IN_NAIROBI.astimezone(UTC), datetime(2026, 3, 1, 6, 0)):
            with self.subTest(moment=moment):
                self.assertEqual(utc_label(moment), SAID)

    def test_what_says_a_time_says_it_so(self):
        texts = {
            "item": Item(time=IN_NAIROBI).time_label,
            "purge": EventsPurged(cutoff=IN_NAIROBI, counts={}).summary(),
            "overdue": PushFeedOverdue(feed_name="Gauges", last_delivery_at=IN_NAIROBI).summary(),
            "hourly period": _period_title(IN_NAIROBI, "hourly"),
            "step's range": steps.text(["2026-03-01T09:00:00+03:00", "2026-03-02T00:00:00Z"], {}),
        }
        for name, text in texts.items():
            with self.subTest(name):
                self.assertIn(SAID, text)

    def test_a_range_of_days_is_written_in_days(self):
        self.assertEqual(steps.text(["2026-01-01T00:00:00Z", "2026-01-04"], {}), "2026-01-01 → 2026-01-04")
