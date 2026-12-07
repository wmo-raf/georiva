"""How a forecast Timeseries store's chunk is shaped (ADR 0058): one run's
steps whole, and a spatial tile that brings the chunk to about 4–8 MB."""

from django.test import SimpleTestCase

from georiva.timeseries_store.layout import chunk_shape

MB = 1024 * 1024


def chunk_bytes(shape) -> int:
    runs, steps, height, width = shape
    return runs * steps * height * width * 4


class ForecastChunkShapeTests(SimpleTestCase):
    def test_the_kmsa_surface_grid_gives_one_run_of_76_steps_over_a_128_square_tile(self):
        shape = chunk_shape(steps=76, height=224, width=274)

        self.assertEqual(shape, (1, 76, 128, 128))
        self.assertAlmostEqual(chunk_bytes(shape) / MB, 4.75, places=2)

    def test_a_chunk_holds_one_run_and_all_its_steps(self):
        for steps in (1, 24, 76, 241):
            with self.subTest(steps=steps):
                runs, chunk_steps, _, _ = chunk_shape(steps=steps, height=1000, width=1000)
                self.assertEqual((runs, chunk_steps), (1, steps))

    def test_the_chunk_is_never_more_than_8_mb_on_a_large_grid(self):
        for steps in (1, 24, 76, 241):
            with self.subTest(steps=steps):
                self.assertLessEqual(chunk_bytes(chunk_shape(steps=steps, height=2000, width=4000)), 8 * MB)

    def test_on_a_large_grid_the_chunk_is_at_least_2_mb(self):
        # The tile doubles until one more doubling would pass 8 MB: never under a quarter of that.
        for steps in (1, 24, 76, 241):
            with self.subTest(steps=steps):
                self.assertGreater(chunk_bytes(chunk_shape(steps=steps, height=2000, width=4000)), 2 * MB)

    def test_a_grid_smaller_than_the_tile_is_one_tile(self):
        self.assertEqual(chunk_shape(steps=76, height=10, width=12), (1, 76, 10, 12))

    def test_a_run_too_long_for_any_tile_still_gets_one_cell(self):
        self.assertEqual(chunk_shape(steps=10_000_000, height=100, width=100), (1, 10_000_000, 1, 1))
