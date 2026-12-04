"""The public site's colour tokens switch with the visitor's theme (#890).

Bulma follows ``prefers-color-scheme`` on its own. If a content token has no
dark value, the page half-switches: Bulma's inputs and labels go dark while
the surface they sit on stays white, and text becomes unreadable. So every
"light surface" and "text on light" token in ``georiva.css`` must have a dark
value, and the light island (the overlays on a light basemap,
``.gr-map-canvas--light > *``) must put back exactly the ``:root`` values.
"""

import re
from pathlib import Path

from django.test import SimpleTestCase

CSS = Path(__file__).resolve().parents[2] / "config" / "static" / "css" / "georiva.css"

# The tokens that sit on, or are, the content surface. The dark-surface tokens
# (--gr-dark*, --gr-dark-text-*) are dark in both schemes and are not here.
SWITCHING = re.compile(r"--gr-(?:light(?:-[\w-]+)?|text-\d)$")
DECLARATION = re.compile(r"(--[\w-]+)\s*:\s*([^;]+);")


def _block(css, opener):
    """The body of the first ``{ … }`` block whose header starts at ``opener``."""
    start = css.index(opener)
    depth, i = 0, css.index("{", start)
    body_start = i + 1
    while True:
        if css[i] == "{":
            depth += 1
        elif css[i] == "}":
            depth -= 1
            if depth == 0:
                return css[body_start:i]
        i += 1


def _switching_tokens(block):
    return {name: value.strip() for name, value in DECLARATION.findall(block) if SWITCHING.match(name)}


class PublicThemeTokensTests(SimpleTestCase):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        css = re.sub(r"/\*.*?\*/", "", CSS.read_text(), flags=re.S)
        cls.light = _switching_tokens(_block(css, ":root"))
        cls.dark = _switching_tokens(_block(_block(css, "@media (prefers-color-scheme: dark)"), ":root"))
        cls.island = _switching_tokens(_block(css, ".gr-map-canvas--light > *"))

    def test_the_light_tokens_are_found(self):
        # A guard on the guard: a renamed token group would pass the rest vacuously.
        self.assertIn("--gr-light", self.light)
        self.assertIn("--gr-text-1", self.light)

    def test_every_content_token_has_a_dark_value(self):
        self.assertEqual(set(self.light), set(self.dark))

    def test_dark_values_differ_from_light(self):
        same = {name for name in self.light if self.light[name] == self.dark.get(name)}
        self.assertEqual(same, set())

    def test_the_light_island_restores_the_root_values(self):
        self.assertEqual(self.island, self.light)
