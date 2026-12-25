"""What the style name ``default`` means (ADR 0023, #1080).

A WMTS client sends ``STYLE=default`` for the default style, and a style may
itself have the slug ``default`` without being the default one. The name means
that style where the variable has it, and the default style where it does not.
Titiler reads the answer from Redis, or from tile-config when Redis has none.
"""

import json

from django.test import TestCase
from django.urls import reverse
from django_redis import get_redis_connection

from georiva.core.machine_plane.palette_cache import variable_cache_key, warm_variable
from georiva.core.models import Variable, VariableStyle
from georiva.organisations.testing import make_org_tree, make_organisation

RED, BLUE = [255, 0, 0, 255], [0, 0, 255, 255]


class DefaultStyleNameTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        cls.variable = make_org_tree(make_organisation("kenya"))["variable"]

    def setUp(self):
        self.redis = get_redis_connection("default")
        self._clear()
        self.addCleanup(self._clear)

    def _clear(self):
        if keys := list(self.redis.scan_iter(match="georiva:palette:*")):
            self.redis.delete(*keys)

    def style(self, slug, colour, is_default=False):
        with self.captureOnCommitCallbacks(execute=True):
            return VariableStyle.objects.create(
                variable=self.variable,
                name=slug,
                slug=slug,
                is_default=is_default,
                stops=[{"value": 0.0, "color": colour}, {"value": 50.0, "color": colour}],
            )

    def ask(self, style):
        collection = self.variable.collection
        address = ["kenya", collection.catalog.slug, collection.slug, self.variable.slug]
        return self.client.get(reverse("tile_config", args=address), {"style": style}, HTTP_HOST="georiva:8000")

    def cached(self):
        """The config Titiler reads from Redis for ``style=default``."""
        raw = self.redis.get(f"{variable_cache_key(self.variable)}:default")
        self.assertIsNotNone(raw, "no config is kept under the name")
        return json.loads(raw)

    def asked(self):
        """The config Titiler is given for ``style=default`` when Redis has none."""
        response = self.ask("default")
        self.assertEqual(response.status_code, 200)
        return response.json()

    def assert_named_default_is(self, colour):
        self.assertEqual(self.cached()["colormap"]["0"], colour)
        self.assertEqual(self.asked()["colormap"]["0"], colour)

    def test_it_is_the_style_of_that_name_though_another_is_the_default(self):
        self.style("default", "#ff0000")
        self.style("official", "#0000ff", is_default=True)

        self.assert_named_default_is(RED)

    def test_it_is_the_default_style_when_none_has_that_name(self):
        self.style("analyst", "#ff0000")
        self.style("official", "#0000ff", is_default=True)

        self.assert_named_default_is(BLUE)

    def test_it_is_the_default_style_again_once_the_style_of_that_name_is_deleted(self):
        named = self.style("default", "#ff0000")
        self.style("official", "#0000ff", is_default=True)

        with self.captureOnCommitCallbacks(execute=True):
            named.delete()

        self.assert_named_default_is(BLUE)

    def test_a_variable_without_styles_answers_to_it(self):
        """The capabilities list the name for it."""
        warm_variable(self.variable.pk)

        self.assertNotIn("colormap", self.cached())
        self.assertNotIn("colormap", self.asked())

    def test_any_other_unknown_name_stays_unknown(self):
        self.style("official", "#0000ff", is_default=True)

        response = self.ask("nonesuch")

        self.assertEqual(response.status_code, 404)

    def test_the_variable_going_takes_the_name_with_it(self):
        self.style("official", "#0000ff", is_default=True)

        with self.captureOnCommitCallbacks(execute=True):
            Variable.objects.get(pk=self.variable.pk).delete()

        self.assertEqual(list(self.redis.scan_iter(match="georiva:palette:*")), [])
