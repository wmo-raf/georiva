"""The libraries products are built on import where the workers run (ADR 0066 §2).

``openeo-processes-dask`` is installed without its ``[implementations]`` extra:
only its process descriptions (``specs``) are used, and its implementation
modules do not import without the extra (see ``processing/workflows/processes.py``).
"""

import importlib

from django.test import SimpleTestCase


class WorkflowDependenciesTests(SimpleTestCase):
    def test_the_workflow_libraries_import(self):
        for module in (
            "openeo_pg_parser_networkx",
            "openeo_processes_dask.specs",
            "xclim.compute",
            "earthkit.transforms",
            "shapely",
            "skimage.measure",
        ):
            with self.subTest(module=module):
                importlib.import_module(module)
