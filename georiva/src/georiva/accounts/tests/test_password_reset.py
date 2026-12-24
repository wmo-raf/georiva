"""The password reset email leads back to the site the user asked on (#1085)."""

import logging

from django.contrib.auth import get_user_model
from django.core import mail
from django.test import TestCase, override_settings
from django.urls import reverse

from georiva.organisations.testing import make_organisation, org_host


class PasswordResetEmailTests(TestCase):
    def setUp(self):
        get_user_model().objects.create_user("amina", "amina@example.org", "a-long-pass-phrase")
        make_organisation("kenya")

    def link(self, host):
        self.client.post(reverse("wagtailadmin_password_reset"), {"email": "amina@example.org"}, headers={"host": host})
        (message,) = mail.outbox
        return next(line for line in message.body.splitlines() if "://" in line)

    @override_settings(WAGTAILADMIN_BASE_URL="http://testserver")
    def test_the_link_is_on_the_host_it_was_asked_on(self):
        link = self.link(org_host("kenya"))

        self.assertTrue(link.startswith("http://kenya.testserver/admin/password_reset/confirm/"), link)
        self.assertEqual(self.client.get(link, headers={"host": org_host("kenya")}, follow=True).status_code, 200)

    @override_settings(WAGTAILADMIN_BASE_URL="https://testserver")
    def test_it_is_https_where_the_site_is(self):
        """TLS ends in front of the stack, so the request itself is plain HTTP."""
        self.assertTrue(self.link(org_host("kenya")).startswith("https://kenya.testserver/admin/"))


@override_settings(ADMINS=["ops@example.org"], DEBUG=False)
class MailedErrorsTests(TestCase):
    def test_a_failing_page_mails_the_admins(self):
        logging.getLogger("django.request").error("Internal Server Error: /", extra={"status_code": 500})
        self.assertEqual([m.to for m in mail.outbox], [["ops@example.org"]])

    def test_a_strangers_wrong_hostname_does_not(self):
        """Scanners send these all day."""
        with override_settings(ALLOWED_HOSTS=["testserver"]):
            self.client.get("/", headers={"host": "scanner.example"})
        self.assertEqual(mail.outbox, [])
