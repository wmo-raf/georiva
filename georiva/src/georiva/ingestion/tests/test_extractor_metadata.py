from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

from django.test import SimpleTestCase

from georiva.ingestion.extractor import VariableExtractor


def _block(block_type, name):
    return SimpleNamespace(block_type=block_type, value={"source_name": name})


class GetMetadataSourceTests(SimpleTestCase):
    def _metadata_names(self, blocks):
        plugin = MagicMock()
        plugin.get_metadata_for_variable.return_value = {
            "width": 2,
            "height": 2,
            "bounds": (0.0, 0.0, 2.0, 2.0),
            "crs": "EPSG:4326",
        }
        variable = SimpleNamespace(slug="v", sources=blocks)
        VariableExtractor(plugin).get_metadata(variable, Path("f.grib2"))
        return [call.kwargs["variable_name"] for call in plugin.get_metadata_for_variable.call_args_list]

    def test_primary_is_used_when_present(self):
        self.assertEqual(self._metadata_names([_block("primary", "2t")]), ["2t"])

    def test_a_vector_variable_is_on_the_grid_of_both_its_components(self):
        blocks = [_block("u_component", "10u"), _block("v_component", "10v")]
        self.assertEqual(self._metadata_names(blocks), ["10u", "10v"])
