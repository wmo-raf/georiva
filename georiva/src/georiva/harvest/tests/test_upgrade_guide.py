"""What docs/upgrade-public-page-corrections.md has an operator paste and run finds the areas harvested past the
poles by earlier releases, and cuts them (#1084). The snippets are the guide's, word for word."""

from io import StringIO
from pathlib import Path
from unittest import mock

from django.core.management import call_command
from django.test import TestCase

from georiva.core.models import Collection, Item

from .support import HarvestFeedMixin, day

FIND = """\
from collections import Counter
from django.db.models import Q
from georiva.core.models import Collection, Item
from georiva.harvest.upstream import stated_bbox, stated_geometry

past = Q(bounds__1__lt=-90) | Q(bounds__3__gt=90)
items = Item.objects.filter(harvested_by__isnull=False).order_by()
collections = Collection.objects.filter(harvested_by__isnull=False)
repairs = []
found = Counter()
for pk, slug, bounds in collections.filter(past).values_list("pk", "slug", "bounds"):
    repairs.append((Collection, pk, {"bounds": stated_bbox(bounds)}))
    found[slug, "its own area"] += 1

for pk, slug, bounds in items.filter(past, width__isnull=True).values_list("pk", "collection__slug", "bounds"):
    repairs.append((Item, pk, {"bounds": stated_bbox(bounds)}))
    found[slug, "areas of items"] += 1

outlined = items.filter(geometry__isnull=False).values_list("pk", "collection__slug", "geometry")
for pk, slug, geometry in outlined.iterator():
    if stated_geometry(geometry) != geometry:
        repairs.append((Item, pk, {"geometry": stated_geometry(geometry)}))
        found[slug, "geometries of items"] += 1

for (slug, what), count in found.items():
    print(slug, "|", what, "|", count)
"""

REPAIR = """\
for model, pk, cut in repairs:
    model.objects.filter(pk=pk).update(**cut)
"""

PAST = [-180.125, -90.125, 179.875, 90.125]
WITHIN = [-180.125, -90.0, 179.875, 90.0]
METRES = [200000.0, -600000.0, 700000.0, 500000.0]


def box(west, south, east, north):
    ring = [[west, south], [east, south], [east, north], [west, north], [west, south]]
    return {"type": "Polygon", "coordinates": [ring]}


class UpgradeGuideTests(HarvestFeedMixin, TestCase):
    def setUp(self):
        super().setUp()
        self.collection = self.feed.ensure_collection()

    def add_item(self, n, bounds, **fields):
        # As an earlier release stored it.
        fields = {"harvested_by": self.feed, "geometry": box(*bounds), **fields}
        return Item.objects.create(collection=self.collection, time=day(n), bounds=bounds, **fields)

    def paste(self, *snippets):
        """What pasting ``snippets`` in one shell prints, a line each."""
        shell = {}
        with mock.patch("builtins.print") as printed:
            for snippet in snippets:
                exec(snippet, shell)  # noqa: S102 -- as an operator pastes it
        return [" ".join(map(str, call.args)) for call in printed.call_args_list]

    def test_areas_past_the_poles_are_found_and_cut(self):
        item = self.add_item(1, PAST)
        self.add_item(2, [33.0, -5.0, 42.0, 5.0])
        Collection.objects.filter(pk=self.collection.pk).update(bounds=PAST)

        self.assertEqual(
            self.paste(FIND, REPAIR),
            [
                "chirps-daily | its own area | 1",
                "chirps-daily | areas of items | 1",
                "chirps-daily | geometries of items | 1",
            ],
        )

        call_command("recalculate_extents", stdout=StringIO())
        item.refresh_from_db()
        self.collection.refresh_from_db()
        self.assertEqual((item.bounds, item.geometry), (WITHIN, box(*WITHIN)))
        self.assertEqual(self.collection.bounds, WITHIN)
        self.assertEqual(self.paste(FIND), [])

    def test_an_area_in_no_degrees_is_emptied(self):
        item = self.add_item(1, METRES)
        Collection.objects.filter(pk=self.collection.pk).update(bounds=METRES)

        self.paste(FIND, REPAIR)

        item.refresh_from_db()
        self.collection.refresh_from_db()
        self.assertEqual((item.bounds, item.geometry, self.collection.bounds), (None, None, None))
        self.assertEqual(self.paste(FIND), [])

    def test_the_recorded_area_of_a_raster_ingested_here_is_left_alone(self):
        # It may be the only record of where the cells are.
        self.add_item(1, PAST, harvested_by=None, geometry=None)
        filled = self.add_item(2, PAST, width=1440, height=721)

        self.assertEqual(self.paste(FIND, REPAIR), ["chirps-daily | geometries of items | 1"])

        filled.refresh_from_db()
        self.assertEqual((filled.bounds, filled.geometry), (PAST, box(*WITHIN)))

    def test_the_guide_gives_these_snippets(self):
        guide = Path(__file__).resolve().parents[5] / "docs" / "upgrade-public-page-corrections.md"
        if not guide.exists():
            self.skipTest("only the code is mounted here, not the docs")
        for snippet in (FIND, REPAIR):
            self.assertIn(f"```python\n{snippet}```", guide.read_text())
