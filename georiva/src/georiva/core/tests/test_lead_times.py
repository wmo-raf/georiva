"""A lead time said exactly, to people and to machines (#1079)."""

from datetime import timedelta

from django.test import SimpleTestCase

from georiva.core.lead_times import iso_duration, lead_label


class LeadTimeTests(SimpleTestCase):
    CASES = (
        (timedelta(0), "+0h", "PT0H"),
        (timedelta(hours=6), "+6h", "PT6H"),
        (timedelta(days=10), "+240h", "PT240H"),
        (timedelta(minutes=10), "+10min", "PT10M"),
        (timedelta(hours=1, minutes=30), "+1h30min", "PT1H30M"),
        (timedelta(minutes=2, seconds=30), "+2min30s", "PT2M30S"),
        # Valid before its run, as some reanalyses are stamped.
        (timedelta(hours=-1, minutes=-30), "-1h30min", "-PT1H30M"),
    )

    def test_a_lead_is_said_to_people(self):
        for lead, label, _iso in self.CASES:
            with self.subTest(lead):
                self.assertEqual(lead_label(lead), label)

    def test_a_lead_is_said_as_an_iso_8601_duration(self):
        for lead, _label, iso in self.CASES:
            with self.subTest(lead):
                self.assertEqual(iso_duration(lead), iso)
