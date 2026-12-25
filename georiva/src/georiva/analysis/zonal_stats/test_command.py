"""``compute_boundary_stats`` saves each asset as it goes, and an end day is the whole of that day (#1082)."""

import threading
from datetime import UTC, datetime, timedelta
from io import StringIO
from pathlib import Path
from unittest import mock

from django.core.management import CommandError, call_command
from django.db import IntegrityError, connection
from django.test import TestCase, TransactionTestCase

from georiva.analysis.zonal_stats import service, tasks
from georiva.analysis.zonal_stats.models import BoundaryZonalStats
from georiva.core.models import Asset, Item, Unit
from georiva.organisations.models import Organisation
from georiva.organisations.testing import make_org_tree, make_organisation

from .test_on_view import band, computing_on_view, forget_locks, load_boundary

COMMAND = "compute_boundary_stats"

#: The snippet docs/upgrade-statistics-and-stac-corrections.md has pasted to find missing statistics: word for word.
FIND_THE_GAPS = """\
from georiva.analysis.zonal_stats.tasks import _missing_a_level, loaded_levels
from georiva.core.models import Asset, Collection

for c in Collection.objects.filter(is_active=True).exclude(boundary_stats_timing="off"):
    found, levels = {}, loaded_levels(c)
    if levels:
        files = Asset.objects.filter(item__collection=c, format=Asset.Format.COG, variable__has_area_map=True)
        for variable, time in _missing_a_level(files, levels).values_list("variable__slug", "item__time"):
            found.setdefault(variable, []).append(time)
    for variable, times in sorted(found.items()):
        name = f"{c.catalog.organisation.slug}/{c.catalog.slug}/{c.slug}"
        print(len(times), name, variable, min(times), "to", max(times), "|", c.get_boundary_stats_timing_display())
"""


def add_steps(tree, times):
    """A COG of the tree's variable at each of ``times``, each with an Item of its own."""
    return [
        Asset.objects.create(
            item=Item.objects.create(collection=tree["collection"], time=time, bounds=[-20, -20, 20, 20]),
            variable=tree["variable"],
            format=Asset.Format.COG,
            href=f"{time:%Y%m%d%H%M%S}.tif",
        )
        for time in times
    ]


def named(tree):
    catalog, collection = tree["catalog"], tree["collection"]
    return f"{catalog.organisation.slug}/{catalog.slug}/{collection.slug}"


class SavedAsItGoesTests(TransactionTestCase):
    """Foreign keys are checked at COMMIT, and another connection sees only what is committed: real transactions."""

    def _fixture_teardown(self):
        # No flush: it would take the migrations' data with it. The test removes what it made.
        pass

    def setUp(self):
        patcher = mock.patch("georiva.core.storage.asset_deletion.dispatch")
        patcher.start()
        self.addCleanup(patcher.stop)
        service._shapes_held.clear()
        self.addCleanup(service._shapes_held.clear)
        forget_locks()
        self.addCleanup(forget_locks)
        # Committed for good, so every later run of this kept database would find it.
        unit, made = Unit.objects.get_or_create(name="Celsius", defaults={"symbol": "C"})
        if made:
            self.addCleanup(Unit.objects.filter(pk=unit.pk).delete)
        self.tree = make_org_tree(Organisation.objects.get(site__is_default_site=True), slug="command-1082")
        self.addCleanup(self.tree["catalog"].delete)
        self.addCleanup(lambda: Item.objects.filter(collection=self.tree["collection"]).delete())
        self.addCleanup(load_boundary().delete)
        first = computing_on_view(self.tree)
        start = first.item.time
        self.assets = [first, *add_steps(self.tree, [start + timedelta(days=day) for day in (1, 2)])]

    def run_command(self, *, while_reading, during):
        """Run the command, calling ``during`` on another connection while it reads ``while_reading``."""
        failures = []

        def elsewhere():
            try:
                during()
            except Exception as exc:
                failures.append(exc)
            finally:
                connection.close()

        def read_band(asset):
            if asset.pk == while_reading.pk:
                other = threading.Thread(target=elsewhere)
                other.start()
                other.join(10)
                if other.is_alive():  # noted, not raised: the command reports any error of an asset and goes on
                    failures.append("the other connection waits for the command")
            return band()

        said = StringIO()
        with mock.patch.object(service, "read_band", side_effect=read_band):
            call_command(COMMAND, "--sync", collection=named(self.tree), stdout=said)
        self.assertEqual(failures, [])
        return said.getvalue()

    def with_rows(self):
        return set(
            BoundaryZonalStats.objects.filter(item__collection=self.tree["collection"]).values_list(
                "item_id", flat=True
            )
        )

    def test_an_item_deleted_after_its_rows_were_written_loses_no_other_assets_rows(self):
        first, second, third = self.assets

        self.run_command(while_reading=third, during=lambda: Item.objects.filter(pk=first.item_id).delete())

        self.assertEqual(self.with_rows(), {second.item_id, third.item_id})

    def test_an_item_deleted_while_its_asset_is_read_is_skipped_and_said_so(self):
        first, second, third = self.assets

        said = self.run_command(while_reading=second, during=lambda: Item.objects.filter(pk=second.item_id).delete())

        self.assertEqual(self.with_rows(), {first.item_id, third.item_id})
        self.assertIn("[2/3] skipped", said)
        self.assertNotIn("FAILED", said)

    def test_what_is_computed_is_there_for_others_at_once(self):
        first, _, third = self.assets
        seen = []

        self.run_command(while_reading=third, during=lambda: seen.append(service.has_current_stats(first, [1])))

        self.assertEqual(seen, [True])

    def test_an_integrity_error_with_the_item_still_there_is_a_failure(self):
        with mock.patch.object(service, "persist_stats", side_effect=IntegrityError("something else")):
            said = self.run_command(while_reading=self.assets[0], during=lambda: None)

        self.assertEqual(said.count("FAILED"), 3)


class TimeRangeTests(TestCase):
    """Which valid times ``--time-start`` and ``--time-end`` take."""

    def setUp(self):
        self.addCleanup(load_boundary().delete)
        self.tree = make_org_tree(make_organisation("kenya"))
        computing_on_view(self.tree)
        Item.objects.filter(collection=self.tree["collection"]).delete()
        day = datetime(2024, 12, 31, tzinfo=UTC)
        self.times = [
            day - timedelta(hours=1),
            day,
            day + timedelta(hours=1),
            day + timedelta(hours=23, minutes=59, seconds=59),
            day + timedelta(days=1),
        ]
        self.assets = add_steps(self.tree, self.times)

    def taken(self, **options):
        with mock.patch.object(tasks.compute_boundary_zonal_stats, "delay") as delay:
            call_command(COMMAND, collection=named(self.tree), stdout=StringIO(), **options)
        pks = [asset.pk for asset in self.assets]
        return [pks.index(call.args[0]) for call in delay.call_args_list]

    def test_an_end_day_is_the_whole_of_that_day(self):
        self.assertEqual(self.taken(time_end="2024-12-31"), [0, 1, 2, 3])

    def test_one_day_is_asked_for_by_starting_and_ending_with_it(self):
        self.assertEqual(self.taken(time_start="2024-12-31", time_end="2024-12-31"), [1, 2, 3])

    def test_an_end_with_a_time_is_kept_midnight_too(self):
        for typed in ("2024-12-31T00:00", "2024-12-31 00:00", "2024-12-31T00:00:00Z", "2024-12-31T03:00+03:00"):
            with self.subTest(typed):
                self.assertEqual(self.taken(time_end=typed), [0, 1])

    def test_an_end_that_is_no_date_is_refused(self):
        with self.assertRaisesMessage(CommandError, "Invalid date format: '2024-13-31'"):
            self.taken(time_end="2024-13-31")


class GuideTests(TestCase):
    """What the upgrade guide has an operator paste to find missing statistics, and run to compute them."""

    def setUp(self):
        self.addCleanup(load_boundary().delete)
        service._shapes_held.clear()
        self.addCleanup(service._shapes_held.clear)
        self.tree = make_org_tree(make_organisation("kenya"))
        computing_on_view(self.tree)
        Item.objects.filter(collection=self.tree["collection"]).delete()
        self.times = [datetime(2024, 12, day, tzinfo=UTC) for day in (29, 30, 31)]
        add_steps(self.tree, self.times)

    def gaps(self):
        with mock.patch("builtins.print") as printed:
            exec(FIND_THE_GAPS, {})  # noqa: S102 -- as an operator pastes it
        return [call.args for call in printed.call_args_list]

    def compute(self, **options):
        with mock.patch.object(service, "read_band", side_effect=lambda asset: band()):
            call_command(COMMAND, "--sync", collection=named(self.tree), stdout=StringIO(), **options)

    def test_the_gaps_are_found_and_the_command_closes_them(self):
        variable, timing = self.tree["variable"].slug, "When someone views it"
        self.compute(time_end="2024-12-29")

        first, last = self.times[1:]
        self.assertEqual(self.gaps(), [(2, named(self.tree), variable, first, "to", last, "|", timing)])

        self.compute()
        self.assertEqual(self.gaps(), [])

    def test_the_guide_gives_that_snippet(self):
        guide = Path(__file__).resolve().parents[5] / "docs" / "upgrade-statistics-and-stac-corrections.md"
        if not guide.exists():
            self.skipTest("only the code is mounted here, not the docs")
        self.assertIn(f"```python\n{FIND_THE_GAPS}```", guide.read_text())
