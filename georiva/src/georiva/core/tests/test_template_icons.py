"""Every icon a template names is one the admin has: a missing one draws an empty space and raises nothing."""

import re
from pathlib import Path

from django.test import SimpleTestCase
from wagtail.admin.icons import get_icons

import georiva

NAMED = re.compile(r"""{%\s*icon\s+name=["']([\w-]+)["']""")


class TemplateIconTests(SimpleTestCase):
    def test_every_icon_named_in_a_template_exists(self):
        root = Path(georiva.__path__[0])
        sprite = get_icons()
        templates = list(root.glob("**/templates/**/*.html"))
        self.assertTrue(templates)

        missing = {
            f"{template.relative_to(root)}: {name}"
            for template in templates
            for name in NAMED.findall(template.read_text())
            if f'id="icon-{name}"' not in sprite
        }

        self.assertEqual(missing, set())
