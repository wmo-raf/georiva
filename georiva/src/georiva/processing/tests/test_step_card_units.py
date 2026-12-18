"""A step's unit, shown read-only on a Steps card: nothing for a quantity with no unit."""

from django.test import SimpleTestCase

from georiva.processing.views.steps import step_cards


def _graph(units):
    return {
        "process_graph": {
            "load": {
                "process_id": "load_collection",
                "arguments": {"id": "spi-fit", "units": units},
                "result": True,
            }
        }
    }


class StepCardUnitTests(SimpleTestCase):
    def _read_in(self, units):
        (card,) = step_cards(_graph(units), {})
        return [argument.value for argument in card.arguments if argument.name == "Read in"]

    def test_a_unit_is_shown(self):
        self.assertEqual(self._read_in("mm"), ["mm"])

    def test_a_quantity_with_no_unit_shows_no_read_in_line(self):
        self.assertEqual(self._read_in("dimensionless"), [])
        self.assertEqual(self._read_in("1"), [])
