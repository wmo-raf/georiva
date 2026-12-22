"""Every name an installed plugin imports from core still exists (#934).

A plugin's import inside a function fails only when that function runs, which may
be on a page nobody opened. This reads the plugin's source instead, so a name core
renamed or removed is reported by file and line whether or not the plugin has a
test that reaches it.

Core's own CI runs with no plugin installed, so the sweep finds nothing there; the
Plugins workflow (``.github/workflows/plugins.yml``) runs it with each known
plugin. An import a plugin guards with ``except ImportError`` is its way of
supporting two cores, and is left alone.
"""

import ast
import importlib
import importlib.util
from pathlib import Path

from django.conf import settings
from django.test import SimpleTestCase

_IMPORT_ERRORS = {"ImportError", "ModuleNotFoundError", "Exception", "BaseException"}


def _is_guarded(node):
    """Whether a ``try`` handles the import failing."""
    return any(
        handler.type is None
        or any(isinstance(name, ast.Name) and name.id in _IMPORT_ERRORS for name in ast.walk(handler.type))
        for handler in node.handlers
    )


def _imports(node):
    """The import statements under ``node``, less those a ``try`` guards."""
    for child in ast.iter_child_nodes(node):
        if isinstance(child, ast.Import | ast.ImportFrom):
            yield child
        elif isinstance(child, ast.Try) and _is_guarded(child):
            for part in (*child.handlers, *child.orelse, *child.finalbody):
                yield from _imports(part)
        else:
            yield from _imports(child)


def _is_core(module):
    return module.split(".")[0] == "georiva"


def _exists(module, name=None):
    """Whether ``module`` can be imported and, when asked, holds ``name``."""
    try:
        loaded = importlib.import_module(module)
    except ModuleNotFoundError as exc:
        if exc.name and _is_core(exc.name):
            return False
        raise
    if name is None or name == "*" or hasattr(loaded, name):
        return True
    return hasattr(loaded, "__path__") and importlib.util.find_spec(f"{module}.{name}") is not None


def missing_core_names(source):
    """``(line, dotted name)`` for each name ``source`` imports from core that core does not have."""
    missing = []
    for node in _imports(ast.parse(source)):
        if isinstance(node, ast.Import):
            wanted = [(alias.name, None) for alias in node.names]
        elif node.level == 0:
            wanted = [(node.module, alias.name) for alias in node.names]
        else:
            continue  # relative: the plugin's own
        for module, name in wanted:
            if _is_core(module) and not _exists(module, name):
                missing.append((node.lineno, f"{module}.{name}" if name else module))
    return missing


class PluginCoreImportsTests(SimpleTestCase):
    def test_every_name_a_plugin_imports_from_core_exists(self):
        for plugin in settings.GEORIVA_PLUGIN_NAMES:
            root = Path(importlib.import_module(plugin).__file__).parent
            for path in sorted(root.rglob("*.py")):
                with self.subTest(plugin=plugin, file=str(path.relative_to(root))):
                    self.assertEqual(missing_core_names(path.read_text(encoding="utf-8")), [])


class MissingCoreNamesTests(SimpleTestCase):
    def test_names_that_exist_are_not_reported(self):
        source = (
            "import georiva.core.models\n"
            "from georiva.core import values\n"  # a submodule, not an attribute
            "from georiva.core.models import Collection, Item\n"
        )
        self.assertEqual(missing_core_names(source), [])

    def test_a_removed_name_or_module_is_reported_with_its_line(self):
        source = (
            "from georiva.core.models import Collection, Gone\n"
            "from georiva.core.gone import anything\n"
            "import georiva.gone\n"
        )
        self.assertEqual(
            missing_core_names(source),
            [(1, "georiva.core.models.Gone"), (2, "georiva.core.gone.anything"), (3, "georiva.gone")],
        )

    def test_an_import_inside_a_function_is_seen(self):
        source = "def view():\n    from georiva.core.models import Gone\n"
        self.assertEqual(missing_core_names(source), [(2, "georiva.core.models.Gone")])

    def test_an_import_guarded_for_an_older_core_is_left_alone(self):
        source = (
            "try:\n"
            "    from georiva.core.models import Gone\n"
            "except ImportError:\n"
            "    from georiva.core.models import AlsoGone\n"
        )
        self.assertEqual(missing_core_names(source), [(4, "georiva.core.models.AlsoGone")])

    def test_a_catch_all_guards_an_import_too(self):
        for handler in ("except Exception:", "except:"):
            with self.subTest(handler=handler):
                source = f"try:\n    from georiva.core.models import Gone\n{handler}\n    pass\n"
                self.assertEqual(missing_core_names(source), [])

    def test_a_try_that_does_not_handle_the_import_guards_nothing(self):
        source = "try:\n    from georiva.core.models import Gone\nexcept ValueError:\n    pass\n"
        self.assertEqual(missing_core_names(source), [(2, "georiva.core.models.Gone")])

    def test_other_packages_and_the_plugins_own_modules_are_not_core(self):
        source = "import georiva_source_x.gone\nfrom .gone import a\nfrom nowhere import b\n"
        self.assertEqual(missing_core_names(source), [])
