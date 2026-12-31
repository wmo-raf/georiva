"""Fields shown only for what another field holds (``core.conditional_fields``)."""

import json

from django import forms
from django.contrib.auth import get_user_model
from django.template import Context, Template
from django.test import SimpleTestCase, TestCase
from django.urls import reverse
from django.utils.html import escape

from georiva.core.conditional_fields import TICKED, UNTICKED, ConditionalFieldsMixin
from georiva.core.unit_utils import unit_kinds
from georiva.organisations.testing import dial_org


class LunchForm(ConditionalFieldsMixin, forms.Form):
    dish = forms.ChoiceField(choices=[("soup", "Soup"), ("bread", "Bread"), ("fruit", "Fruit")])
    guests = forms.BooleanField(required=False)
    slices = forms.IntegerField(min_value=1)
    seats = forms.IntegerField(required=False, min_value=2)
    alone = forms.CharField(required=False)

    conditions = {
        "slices": {"dish": ["bread"]},
        "seats": {"dish": ["bread", "soup"], "guests": TICKED},
        "alone": {"guests": UNTICKED},
    }


class ConditionalFieldsTests(SimpleTestCase):
    def render(self, form, name):
        source = "{% load conditional_tags %}{% conditionalfield field %}"
        return Template(source).render(Context({"field": form[name]}))

    def test_a_fault_in_a_field_that_does_not_apply_is_left_out(self):
        form = LunchForm({"dish": "fruit", "slices": "many", "seats": "1"})

        self.assertTrue(form.is_valid(), form.errors)
        self.assertNotIn("slices", form.cleaned_data)

    def test_a_fault_in_one_that_applies_is_said(self):
        form = LunchForm({"dish": "bread", "guests": "on", "slices": "", "seats": "1"})

        self.assertEqual(set(form.errors), {"slices", "seats"})

    def test_every_other_field_must_hold_one_of_its_values(self):
        self.assertFalse(LunchForm({"dish": "bread", "slices": "1"}).applies("seats"))
        self.assertTrue(LunchForm({"dish": "soup", "guests": "on"}).applies("seats"))
        self.assertFalse(LunchForm({"dish": "fruit", "guests": "on"}).applies("seats"))

    def test_a_box_left_unticked_is_followed_too(self):
        self.assertTrue(LunchForm({"dish": "soup"}).applies("alone"))
        self.assertFalse(LunchForm({"dish": "soup", "guests": "on"}).applies("alone"))

    def test_a_form_not_posted_goes_by_what_it_was_opened_with(self):
        self.assertTrue(LunchForm(initial={"dish": "bread"}).applies("slices"))
        self.assertFalse(LunchForm(initial={"dish": "soup"}).applies("slices"))

    def test_the_page_is_given_the_same_rule_by_the_name_the_form_posts(self):
        html = self.render(LunchForm(prefix="row-0"), "seats")

        self.assertIn('data-w-rules-target="show"', html)
        self.assertIn(escape(json.dumps({"row-0-dish": ["bread", "soup"], "row-0-guests": ["on"]})), html)

    def test_no_field_is_sent_hidden_to_someone_who_may_change_it(self):
        """Without JavaScript nothing would show it again."""
        self.assertNotIn(" hidden", self.render(LunchForm(initial={"dish": "fruit"}), "slices"))

    def test_a_reader_is_shown_only_what_applies(self):
        """w-rules cannot read a disabled field, so the server settles it."""
        form = LunchForm(initial={"dish": "fruit"})
        for field in form.fields.values():
            field.disabled = True

        html = self.render(form, "slices")

        self.assertIn(" hidden", html)
        self.assertNotIn("data-w-rules", html)
        self.assertNotIn(" hidden", self.render(form, "alone"))

    def test_a_field_with_nothing_to_follow_always_shows(self):
        form = LunchForm({"slices": "0"})
        del form.fields["dish"]

        self.assertNotIn("data-w-rules", self.render(form, "slices"))
        self.assertIn("slices", form.errors)

    def test_a_form_without_conditions_is_drawn_as_ever(self):
        class Plain(forms.Form):
            name = forms.CharField()

        self.assertNotIn("data-w-rules", self.render(Plain(), "name"))


class UnitKindTests(SimpleTestCase):
    def test_units_shown_as_each_other_are_of_a_kind(self):
        kinds = unit_kinds(("K", "degC", "m/s", "km/h", "mm", "kg m-2", "dBZ", "Pa"))

        self.assertEqual(kinds["K"], kinds["degC"])
        self.assertEqual(kinds["m/s"], kinds["km/h"])
        # For water only, which the form asks beside it.
        self.assertEqual(kinds["mm"], kinds["kg m-2"])
        self.assertEqual(len(set(kinds.values())), 5)


class PortalAppRowTests(TestCase):
    """GeoRiva Settings' Apps rows: a hidden app has no description or icon to restate."""

    def test_they_follow_their_own_rows_box(self):
        dial_org(self.client)
        self.client.force_login(get_user_model().objects.create_superuser("m", "m@x.com", "pw"))
        response = self.client.get(reverse("wagtailsettings:edit", args=["home", "georivasettings"]), follow=True)

        rule = escape(json.dumps({"app_entries-__prefix__-hidden": []}))
        self.assertContains(response, f'data-w-rules="{rule}"', count=2)
