"""An admin's override of a Timeseries store's spatial tile (#915, ADR 0058): pure arithmetic.

The override replaces the tile only — the chunk's time extent (one run, or one
calendar period) is never the admin's — so it works on any chunk shape whose
last two terms are the tile.
"""

from django.test import SimpleTestCase

from georiva.timeseries_store.layout import ChunkOverrideInvalid, PeriodLayout, check_tile, period_layout, retiled

MB = 1024 * 1024


class RetiledTests(SimpleTestCase):
    def test_the_tile_is_replaced_and_the_time_extent_kept(self):
        self.assertEqual(retiled((1, 76, 128, 128), (64, 32), height=224, width=274), (1, 76, 64, 32))

    def test_any_chunk_whose_last_two_terms_are_the_tile(self):
        # A period store's chunk: (steps in the period, tile height, tile width).
        self.assertEqual(retiled((720, 40, 40), (20, 10), height=100, width=100), (720, 20, 10))

    def test_no_override_gives_back_the_automatic_tile_for_the_time_extent(self):
        self.assertEqual(retiled((1, 76, 64, 32), None, height=224, width=274), (1, 76, 128, 128))

    def test_the_tile_is_clipped_to_the_grid(self):
        self.assertEqual(retiled((1, 3, 4, 4), (16, 8), height=10, width=6), (1, 3, 10, 6))


class CheckTileTests(SimpleTestCase):
    def test_a_tile_inside_the_grid_near_the_target_is_accepted_without_warning(self):
        # 76 steps × 128 × 128 × 4 bytes ≈ 4.75 MB.
        self.assertEqual(check_tile((128, 128), time_extent=76, height=224, width=274), [])

    def test_a_tile_must_be_positive(self):
        for tile in ((0, 10), (10, 0), (-1, 10)):
            with self.subTest(tile=tile), self.assertRaisesMessage(ChunkOverrideInvalid, "at least one cell"):
                check_tile(tile, time_extent=76, height=224, width=274)

    def test_a_tile_may_be_no_larger_than_the_grid(self):
        with self.assertRaisesMessage(ChunkOverrideInvalid, "larger than the grid (224 × 274)"):
            check_tile((225, 10), time_extent=76, height=224, width=274)
        with self.assertRaisesMessage(ChunkOverrideInvalid, "larger than the grid (224 × 274)"):
            check_tile((10, 275), time_extent=76, height=224, width=274)

    def test_a_tile_on_a_grid_not_yet_known_is_checked_for_size_only(self):
        self.assertEqual(check_tile((128, 128), time_extent=76, height=None, width=None), [])

    def test_a_chunk_far_below_the_target_is_warned_about(self):
        warnings = check_tile((16, 16), time_extent=76, height=224, width=274)  # about 0.07 MB

        self.assertEqual(len(warnings), 1)
        self.assertIn("0.07 MB", warnings[0])
        self.assertIn("4–8 MB", warnings[0])

    def test_a_chunk_far_above_the_target_is_warned_about(self):
        warnings = check_tile((224, 274), time_extent=241, height=224, width=274)  # about 56 MB

        self.assertEqual(len(warnings), 1)
        self.assertIn("56.43 MB", warnings[0])

    def test_without_a_time_extent_there_is_nothing_to_weigh(self):
        self.assertEqual(check_tile((1, 1), time_extent=None, height=224, width=274), [])


class PeriodOverrideTests(SimpleTestCase):
    """A Collection without runs may name its period and tile; its cadence bounds the period."""

    def test_a_named_period_replaces_the_one_the_cadence_would_choose(self):
        self.assertEqual(
            period_layout(time_resolution="hourly", height=1000, width=1000, period="day"),
            PeriodLayout("day", 24, (24, 256, 256)),
        )

    def test_a_tile_replaces_the_automatic_one_and_the_slots_are_kept(self):
        self.assertEqual(
            period_layout(time_resolution="hourly", height=1000, width=1000, tile=(100, 50)),
            PeriodLayout("month", 744, (744, 100, 50)),
        )

    def test_a_period_the_cadence_cannot_be_stored_by_is_refused(self):
        with self.assertRaisesMessage(ChunkOverrideInvalid, "choose year, or leave it blank"):
            period_layout(time_resolution="monthly", height=10, width=10, period="day")
