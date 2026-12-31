"""A key a form asks for is never sent back to the page (``core.secret_fields``)."""

from django import forms
from django.test import SimpleTestCase

from georiva.core.secret_fields import SecretFieldsMixin


class KeyForm(SecretFieldsMixin, forms.Form):
    name = forms.CharField()
    key = forms.CharField(widget=forms.PasswordInput(render_value=True), help_text="From your account.")


class SecretFieldsTests(SimpleTestCase):
    def test_a_saved_key_is_not_on_the_page(self):
        html = KeyForm(initial={"name": "Rain", "key": "s3cret"}).as_p()

        self.assertIn("Rain", html)
        self.assertNotIn("s3cret", html)
        self.assertIn("From your account. One is saved: leave this empty to keep it.", html)

    def test_a_typed_key_is_not_sent_back_either_and_the_page_says_to_type_it_again(self):
        html = KeyForm({"name": "", "key": "n3w"}, initial={"key": "s3cret"}).as_p()

        self.assertNotIn("n3w", html)
        self.assertNotIn("s3cret", html)
        self.assertIn("type it again", html)

    def test_left_empty_it_keeps_the_saved_key(self):
        for typed in ("", "  "):
            form = KeyForm({"name": "Rain", "key": typed}, initial={"key": "s3cret"})
            self.assertTrue(form.is_valid(), form.errors)
            self.assertEqual(form.cleaned_data["key"], "s3cret")

    def test_a_typed_key_replaces_it(self):
        form = KeyForm({"name": "Rain", "key": "n3w"}, initial={"key": "s3cret"})
        self.assertTrue(form.is_valid())
        self.assertEqual(form.cleaned_data["key"], "n3w")

    def test_with_none_saved_it_is_still_required(self):
        self.assertIn("key", KeyForm({"name": "Rain", "key": ""}).errors)
        self.assertNotIn("One is saved", KeyForm().as_p())
