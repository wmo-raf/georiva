"""The processes a workflow may call: ``@process``, the registry and its catalogue (ADR 0066 §2, §3, §5)."""

from django.test import SimpleTestCase, override_settings

from georiva.processing.workflows.processes import (
    Group,
    ProcessRefused,
    ProcessRegistry,
    process,
    process_registry,
)


@process(label="Scale values", group=Group.ARITHMETIC, palette=True, units="same", version="2")
def scale(data, factor: float = 1.0, labels: list | None = None):
    """Multiply every value by a factor.

    Each cell is multiplied; the unit is kept.
    """
    return data * factor


class ProcessDecoratorTests(SimpleTestCase):
    def test_its_openeo_description_is_built_from_the_function(self):
        spec = scale.process_entry.spec

        self.assertEqual(spec["id"], "scale")
        self.assertEqual(spec["summary"], "Multiply every value by a factor.")
        self.assertEqual(spec["description"], "Each cell is multiplied; the unit is kept.")
        parameters = {p["name"]: p for p in spec["parameters"]}
        self.assertEqual(list(parameters), ["data", "factor", "labels"])
        self.assertNotIn("optional", parameters["data"])
        self.assertEqual(parameters["data"]["schema"], {"type": "object", "subtype": "datacube"})
        self.assertEqual(parameters["factor"]["schema"], {"type": "number"})
        self.assertEqual((parameters["factor"]["optional"], parameters["factor"]["default"]), (True, 1.0))
        self.assertEqual(parameters["labels"]["schema"], [{"type": "array"}, {"type": "null"}])
        self.assertEqual(spec["returns"]["schema"], {"type": "object", "subtype": "datacube"})

    def test_it_carries_georivas_own_metadata(self):
        entry = scale.process_entry

        self.assertEqual(
            (entry.label, entry.group, entry.palette, entry.accepts, entry.produces, entry.units, entry.version),
            ("Scale values", Group.ARITHMETIC, True, "raster", "raster", "same", "2"),
        )

    def test_the_function_itself_still_runs(self):
        self.assertEqual(scale(3, factor=2), 6)

    def test_a_process_that_declares_a_side_effect_is_refused(self):
        with self.assertRaisesMessage(ProcessRefused, "side effect"):

            @process(label="Post the result", group=Group.AREAS, effects=("network",))
            def post_result(data):
                """Send the result somewhere."""

    def test_run_udf_is_never_registered(self):
        with self.assertRaisesMessage(ProcessRefused, "run_udf"):

            @process(id="run_udf", label="Run code", group=Group.ARITHMETIC)
            def run_udf(data, udf: str):
                """Run user code."""

    def test_an_unknown_unit_rule_is_refused(self):
        with self.assertRaises(ProcessRefused):

            @process(label="Odd", group=Group.ARITHMETIC, units="whatever")
            def odd(data):
                """Odd."""


class RegistryTests(SimpleTestCase):
    def test_a_registered_process_is_found_by_id(self):
        registry = ProcessRegistry()
        registry.register(scale)

        self.assertIs(registry.get("scale"), scale.process_entry)

    def test_an_id_cannot_be_taken_twice(self):
        registry = ProcessRegistry()
        registry.register(scale)

        @process(id="scale", label="Another", group=Group.ARITHMETIC)
        def another(data):
            """Another."""

        with self.assertRaises(ProcessRefused):
            registry.register(another)

    def test_cores_library_is_in_the_catalogue_grouped_and_labelled(self):
        ids = [entry.id for entry in process_registry.catalogue()]

        for expected in ("load_collection", "reduce_dimension", "mean", "sum", "min", "max"):
            self.assertIn(expected, ids)
        self.assertNotIn("run_udf", ids)
        groups = [entry.group for entry in process_registry.catalogue()]
        self.assertEqual(groups, sorted(groups, key=list(Group).index), "the catalogue is ordered by group")

    def test_a_standard_process_is_described_by_openeo(self):
        mean = process_registry.get("mean")

        self.assertEqual(mean.spec["id"], "mean")
        self.assertIn("ignore_nodata", [p["name"] for p in mean.spec["parameters"]])

    def test_load_collection_takes_the_unit_it_reads_in(self):
        load = process_registry.get("load_collection")

        self.assertIn("units", [p["name"] for p in load.spec["parameters"]])
        self.assertEqual(load.group, Group.LOAD)


class PluginProcessesTests(SimpleTestCase):
    """A plugin registers processes by publishing a ``processes`` module; nothing else."""

    PLUGIN = "georiva.processing.tests.plugin_with_processes"

    def test_a_plugins_processes_module_is_discovered(self):
        with override_settings(GEORIVA_PLUGIN_NAMES=[self.PLUGIN]):
            registry = ProcessRegistry()

            entry = registry.get("halve")

        self.assertEqual(entry.label, "Halve values")

    def test_a_plugin_without_one_contributes_nothing(self):
        with override_settings(GEORIVA_PLUGIN_NAMES=["georiva.processing.tests"]):
            registry = ProcessRegistry()

            self.assertIsNone(registry.get("halve"))
            self.assertIsNotNone(registry.get("mean"))

    def test_a_plugin_whose_module_is_refused_costs_only_its_own_processes(self):
        with (
            override_settings(GEORIVA_PLUGIN_NAMES=["georiva.processing.tests.plugin_with_effects", self.PLUGIN]),
            self.assertLogs("georiva.processing.workflows.processes", "ERROR"),
        ):
            registry = ProcessRegistry()

            self.assertIsNotNone(registry.get("halve"))


class PlainSummaryTests(SimpleTestCase):
    """A process's summary, shown on the palette and step cards, is plain words, a whole sentence."""

    def test_every_palette_summary_is_plain_and_whole(self):
        from georiva.processing.workflows import step_list

        for entry in step_list.palette():
            with self.subTest(entry.key):
                self.assertNotIn("``", entry.summary)
                self.assertNotIn(":func:", entry.summary)

    def test_no_palette_summary_names_a_parameter_by_its_code_name(self):
        """ "size consecutive steps", "each of levels": a summary says what a parameter is, in words."""
        import re

        from georiva.processing.workflows import step_list

        for entry in step_list.palette():
            process = entry.entry if hasattr(entry, "entry") else entry
            raw = process.spec.get("summary", "")
            with self.subTest(process.id):
                named = {p["name"] for p in process.parameters} & set(re.findall(r"``(\w+)``", raw))
                self.assertFalse(named, raw)

    def test_the_spi_fit_method_is_said_in_words(self):
        from georiva.processing.workflows.processes import process_registry

        fit = process_registry.get("spi_fit")
        self.assertEqual(fit.choice_label("method", "ML"), "Maximum likelihood")
        self.assertEqual(fit.choice_label("method", "APP"), "Thom's approximation (quicker)")

    def test_a_summary_running_over_lines_is_its_whole_first_paragraph(self):
        from georiva.processing.workflows.processes import process_registry

        self.assertEqual(
            process_registry.get("spi_fit").summary,
            "The distribution of each place's totals in one calendar slot, over a calibration period: what SPI "
            "compares each new total with.",
        )
        self.assertTrue(process_registry.get("spi").summary.endswith("of a normal distribution."))
