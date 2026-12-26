"""One account per email, wherever an account is made or its email changed (ADR 0057 §4, #1083)."""

from django.contrib.auth import get_user_model
from django.test import TestCase, override_settings
from django.urls import reverse

from georiva.organisations.provisioning import provision_organisation
from georiva.organisations.tests.factories import PASSWORD, add_member, make_user

HOST = {"host": "kenya.georiva.test"}
PASSPHRASE = "a-long-enough-passphrase"


@override_settings(GEORIVA_BASE_DOMAIN="georiva.test", ALLOWED_HOSTS=["*"])
class OneAccountPerEmailTests(TestCase):
    def setUp(self):
        self.kenya = provision_organisation(name="Kenya Met", slug="kenya")
        self.jane = make_user("jane")
        self.root = make_user("root", superuser=True)
        self.juma = make_user("juma")
        add_member(self.juma, self.kenya)

    def login(self, user):
        self.client.login(username=user.username, password=PASSWORD)

    def holders(self, email="jane@example.test"):
        return list(get_user_model().objects.filter(email__iexact=email).values_list("username", flat=True))

    def save_own_account(self, email, first_name="Juma"):
        """The Account page, as a member saves it."""
        self.login(self.juma)
        page = self.client.get(reverse("wagtailadmin_account"), headers=HOST)
        data = {}
        for panels in page.context["panels_by_tab"].values():
            for panel in panels:
                form = panel.get_form()
                data.update({form.add_prefix(n): form[n].value() for n in form.fields if form[n].value() is not None})
        data.update({"name_email-email": email, "name_email-first_name": first_name, "name_email-last_name": "Otieno"})
        data.pop("avatar-avatar", None)
        response = self.client.post(reverse("wagtailadmin_account"), data, headers=HOST)
        self.juma.refresh_from_db()
        return response

    def edit_user(self, user, **changes):
        """Wagtail's own Users page, as the instance admin saves it."""
        self.login(self.root)
        data = {"username": user.username, "email": user.email, "first_name": "A", "last_name": "B", "is_active": "on"}
        response = self.client.post(
            reverse("wagtailusers_users:edit", args=[user.pk]), {**data, **changes}, headers=HOST
        )
        user.refresh_from_db()
        return response

    def test_a_member_cannot_take_anothers_email_on_the_account_page(self):
        response = self.save_own_account("JANE@example.test")

        self.assertContains(response, "This email cannot be used")
        self.assertEqual(self.holders(), ["jane"])

    def test_a_member_can_change_to_an_email_nobody_has(self):
        self.save_own_account("juma.otieno@example.test")

        self.assertEqual(self.juma.email, "juma.otieno@example.test")

    def test_a_member_can_change_the_case_of_their_own_email(self):
        self.save_own_account("Juma@example.test")

        self.assertEqual(self.juma.email, "Juma@example.test")

    def test_the_users_page_refuses_a_new_account_with_an_email_in_use(self):
        self.login(self.root)

        response = self.client.post(
            reverse("wagtailusers_users:add"),
            {
                "username": "jane2",
                "email": "Jane@example.test",
                "first_name": "Jane",
                "last_name": "Doe",
                "password1": PASSPHRASE,
                "password2": PASSPHRASE,
            },
            headers=HOST,
        )

        self.assertContains(response, "This email cannot be used")
        self.assertEqual(self.holders(), ["jane"])

    def test_the_users_page_refuses_changing_to_an_email_in_use(self):
        response = self.edit_user(self.juma, email="jane@example.test")

        self.assertContains(response, "This email cannot be used")
        self.assertEqual(self.holders(), ["jane"])

    def test_djangos_own_admin_refuses_it_too(self):
        self.login(self.root)

        self.client.post(
            reverse("admin:auth_user_change", args=[self.juma.pk]),
            {
                "username": "juma",
                "email": "jane@example.test",
                "is_active": "on",
                "date_joined_0": "2026-01-01",
                "date_joined_1": "00:00:00",
            },
            headers=HOST,
        )

        self.assertEqual(self.holders(), ["jane"])

    def test_an_account_already_sharing_its_email_can_still_be_edited(self):
        # Stored before this rule: other changes must not wait for the repair.
        get_user_model().objects.filter(pk=self.juma.pk).update(email="jane@example.test")

        self.save_own_account("jane@example.test", first_name="Jumah")

        self.assertEqual(self.juma.first_name, "Jumah")
