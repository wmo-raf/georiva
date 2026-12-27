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
# The public site's own stylesheets, which `georiva.css` gives their tokens.
SRC = CSS.parents[3]
PUBLIC_CSS = [*sorted(CSS.parent.glob("georiva*.css")), *sorted(SRC.glob("pages/*/static/css/georiva-*.css"))]
FONT_SIZE = re.compile(r"font-size:\s*([\d.]+)(rem|px|em)\b")
RULE = re.compile(r"([^{};]+)\{([^{}]*)\}")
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


class PublicTextSizeTests(SimpleTestCase):
    """No text is under 12px on a phone (#1110): a size below that is written
    ``max(0.65rem, var(--gr-font-min))``, whose minimum is nothing on a wide page."""

    def test_the_stylesheets_are_found(self):
        self.assertIn("georiva-map.css", {path.name for path in PUBLIC_CSS})
        self.assertIn("georiva-home.css", {path.name for path in PUBLIC_CSS})

    def test_text_smaller_than_12px_has_the_phone_minimum(self):
        for path in PUBLIC_CSS:
            css = re.sub(r"/\*.*?\*/", "", path.read_text(), flags=re.S)
            # An `em` is of its parent's size, which may itself be the minimum.
            least = {"rem": 0.75, "px": 12, "em": 1}
            small = [m[0] for m in FONT_SIZE.finditer(css) if float(m[1]) < least[m[2]]]
            with self.subTest(path.name):
                self.assertEqual(small, [])

    def test_what_is_typed_in_or_chosen_from_has_the_input_minimum(self):
        found = []
        for path in PUBLIC_CSS:
            for selector, body in RULE.findall(re.sub(r"/\*.*?\*/", "", path.read_text(), flags=re.S)):
                if re.search(r"(input|-select)$", selector.strip()) and "font-size" in body:
                    found.append(selector.strip())
                    with self.subTest(selector.strip()):
                        self.assertIn("var(--gr-input-font-min)", body)
        self.assertIn(".gr-date-picker-select", found)

    def test_the_minimum_is_12px_and_an_input_16px_on_a_narrow_page_only(self):
        css = re.sub(r"/\*.*?\*/", "", CSS.read_text(), flags=re.S)
        wide = dict(DECLARATION.findall(_block(css, ":root")))
        narrow = dict(DECLARATION.findall(_block(_block(css, "@media (max-width: 768px)"), ":root")))
        self.assertEqual((wide["--gr-font-min"], wide["--gr-input-font-min"]), ("0px", "0px"))
        self.assertEqual((narrow["--gr-font-min"], narrow["--gr-input-font-min"]), ("0.75rem", "1rem"))
