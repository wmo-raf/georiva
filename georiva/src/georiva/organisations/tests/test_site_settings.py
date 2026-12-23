"""A site's settings are changed from that site's own organisation, and no other.

A site setting is addressed by its Site's pk, and the Site is the organisation.
"""

from django.contrib.auth.models import Permission
from django.test import TestCase, override_settings
from django.urls import reverse
from wagtail.contrib.settings.models import BaseSiteSetting
from wagtail.contrib.settings.registry import registry

from georiva.organisations.models import OrganisationMembership
from georiva.organisations.provisioning import provision_organisation
from georiva.pages.home.models import GeoRivaSettings

from .factories import PASSWORD, add_member, make_user


def edit_url(organisation, model=GeoRivaSettings):
    return reverse("wagtailsettings:edit", args=[model._meta.app_label, model._meta.model_name, organisation.site_id])


@override_settings(GEORIVA_BASE_DOMAIN="georiva.test", ALLOWED_HOSTS=["*"])
class SiteSettingsScopingTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        cls.kenya = provision_organisation(name="Kenya Met", slug="kenya")
        cls.uganda = provision_organisation(name="Uganda Met", slug="uganda")

    def setUp(self):
        self.user = self.make_operator()
        self.client.login(username=self.user.username, password=PASSWORD)
        self.client.defaults["HTTP_HOST"] = "kenya.georiva.test"

    def make_operator(self):
        """Kenya's admin, granted the one permission that lets them brand its portal."""
        user = make_user("dan")
        add_member(user, self.kenya, role=OrganisationMembership.Role.ADMIN)
        user.user_permissions.add(
            Permission.objects.get(codename="access_admin"), Permission.objects.get(codename="change_georivasettings")
        )
        return user

    def form(self, site_name):
        return {
            "site_name": site_name,
            "accent_color": "#00c9b1",
            "map_viewer_url": "/map/",
            "stac_browser_url": "/stac-browser/",
            "app_entries-TOTAL_FORMS": 0,
            "app_entries-INITIAL_FORMS": 0,
        }

    def test_this_organisations_settings_are_saved(self):
        self.assertEqual(self.client.get(edit_url(self.kenya)).status_code, 200)
        self.assertRedirects(self.client.post(edit_url(self.kenya), self.form("Kenya Portal")), edit_url(self.kenya))
        self.assertEqual(GeoRivaSettings.objects.get(site=self.kenya.site).site_name, "Kenya Portal")

    def test_another_organisations_settings_are_not_found(self):
        self.assertEqual(self.client.get(edit_url(self.uganda)).status_code, 404)
        self.assertEqual(self.client.post(edit_url(self.uganda), self.form("Renamed")).status_code, 404)
        self.assertFalse(GeoRivaSettings.objects.filter(site_name="Renamed").exists())

    def test_no_site_setting_opens_for_another_organisation(self):
        """Every one registered, a plugin's or a third party's included."""
        models = [model for model in registry if issubclass(model, BaseSiteSetting)]
        self.assertIn(GeoRivaSettings, models)
        for model in models:
            for name in ("edit", "preview_on_edit"):
                with self.subTest(model=model._meta.label, view=name):
                    url = reverse(
                        f"wagtailsettings:{name}",
                        args=[model._meta.app_label, model._meta.model_name, self.uganda.site_id],
                    )
                    self.assertEqual(self.client.get(url).status_code, 404)

    def test_the_settings_page_offers_no_other_organisations_site(self):
        response = self.client.get(edit_url(self.kenya))
        self.assertNotContains(response, edit_url(self.uganda))
        self.assertNotContains(response, "uganda.georiva.test")

    def test_the_menu_entry_opens_this_organisations_settings(self):
        response = self.client.get(reverse("wagtailsettings:edit", args=["home", "georivasettings"]))
        self.assertRedirects(response, edit_url(self.kenya))


class InstanceAdminSiteSettingsScopingTests(SiteSettingsScopingTests):
    def make_operator(self):
        return make_user("root", superuser=True)
