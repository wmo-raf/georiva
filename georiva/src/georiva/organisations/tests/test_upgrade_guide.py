"""What docs/upgrade-access-and-address-corrections.md has an operator paste and run finds the rows earlier
releases stored wrongly, and repairs them (#1083). The snippets are the guide's, word for word."""

from io import StringIO
from pathlib import Path
from unittest import mock

from django.contrib.auth import get_user_model
from django.core.management import call_command
from django.test import TestCase, override_settings
from wagtail.models import Site

from georiva.accounts.emails import find_account
from georiva.core.groups import DATA_MANAGERS_GROUP
from georiva.core.models import Catalog
from georiva.downloads.models import AccessGroup, AccessGroupMembership, DownloadGrant
from georiva.organisations.models import Organisation
from georiva.organisations.provisioning import provision_organisation

from .factories import add_member, make_user

FIND_HOSTNAMES = """\
from georiva.organisations.models import Organisation
from georiva.organisations.provisioning import resolve_base_domain

base = resolve_base_domain()
for o in Organisation.objects.select_related("site"):
    expected = base if o.site.is_default_site else f"{o.slug}.{base}"
    if o.site.hostname != expected or o.slug == "s3":
        print(o.slug, "is on", o.site.hostname, "| expected", expected)
"""

MOVE_S3 = """\
from georiva.organisations.models import Organisation

site = Organisation.objects.get(slug="s3").site
site.hostname = "s3-met.georiva.example.org"
site.full_clean()
site.save()
"""

FIND_SHARED_EMAILS = """\
from django.contrib.auth import get_user_model
from django.db.models import Count
from django.db.models.functions import Lower

accounts = get_user_model().objects.filter(is_active=True).exclude(email="")
shared = accounts.values(address=Lower("email")).annotate(n=Count("pk")).filter(n__gt=1)
for address in shared.values_list("address", flat=True):
    for user in accounts.filter(email__iexact=address).order_by("pk"):
        member_of = list(user.organisation_memberships.values_list("organisation__slug", flat=True))
        granted_by = list(user.download_grants.values_list("organisation__slug", flat=True))
        in_groups = list(user.access_groups.values_list("name", flat=True))
        print(address, "|", user.username, "| member of", member_of, "| grants", granted_by, "| groups", in_groups)
"""

FIND_SHUT_OUT = """\
from georiva.core.groups import DATA_MANAGERS_GROUP
from georiva.organisations.models import OrganisationMembership

members = OrganisationMembership.objects.exclude(user__is_superuser=True)
shut_out = list(members.exclude(user__groups__name=DATA_MANAGERS_GROUP))
for m in shut_out:
    print(m.user.username, "in", m.organisation.slug)
"""

LET_IN = """\
for m in shut_out:
    m.save()
"""

FIND_MEMBERS_WITH_ACCESS = """\
from django.db.models import F
from georiva.downloads.models import AccessGroupMembership, DownloadGrant

for g in DownloadGrant.objects.filter(user__organisation_memberships__organisation=F("organisation")):
    print(g.organisation.slug, "|", g.user.email, "| grant on", g.node)
for m in AccessGroupMembership.objects.filter(user__organisation_memberships__organisation=F("group__organisation")):
    print(m.group.organisation.slug, "|", m.user.email, "| in the group", m.group.name)
"""

SNIPPETS = (FIND_HOSTNAMES, MOVE_S3, FIND_SHARED_EMAILS, FIND_SHUT_OUT, LET_IN, FIND_MEMBERS_WITH_ACCESS)


@override_settings(GEORIVA_BASE_DOMAIN="georiva.example.org", ALLOWED_HOSTS=["*"])
class UpgradeGuideTests(TestCase):
    def setUp(self):
        # The suite's own organisation is on the default Site: put it where the central one belongs.
        Site.objects.filter(is_default_site=True).update(hostname="georiva.example.org")
        self.kenya = provision_organisation(name="Kenya Met", slug="kenya")

    def paste(self, *snippets):
        """What pasting ``snippets`` in one shell prints, a line each."""
        shell = {}
        with mock.patch("builtins.print") as printed:
            for snippet in snippets:
                exec(snippet, shell)  # noqa: S102 -- as an operator pastes it
        return [" ".join(map(str, call.args)) for call in printed.call_args_list]

    def store_hostname(self, organisation, hostname):
        # Past every check, as an earlier release stored it.
        Site.objects.filter(pk=organisation.site_id).update(hostname=hostname)

    def test_hostnames_moved_twice_are_found_and_moved_back(self):
        central = Organisation.objects.get(site__is_default_site=True)
        self.store_hostname(central, "georiva.georiva.example.org")
        self.store_hostname(self.kenya, "kenya.georiva.georiva.example.org")

        found = self.paste(FIND_HOSTNAMES)
        self.assertIn("kenya is on kenya.georiva.georiva.example.org | expected kenya.georiva.example.org", found)
        self.assertEqual(len(found), 2)

        call_command("sync_site_domains", old_domain="georiva.georiva.example.org", stdout=StringIO())
        self.assertEqual(self.paste(FIND_HOSTNAMES), [])

    def test_hostnames_with_capitals_are_found_and_lowercased(self):
        self.store_hostname(self.kenya, "kenya.GeoRiva.example.org")

        self.assertEqual(
            self.paste(FIND_HOSTNAMES),
            ["kenya is on kenya.GeoRiva.example.org | expected kenya.georiva.example.org"],
        )

        call_command("sync_site_domains", old_domain="georiva.example.org", stdout=StringIO())
        self.assertEqual(self.paste(FIND_HOSTNAMES), [])

    def test_an_organisation_named_s3_is_found_and_given_another_hostname(self):
        met = provision_organisation(name="S3 Met", slug="s3-made-before")
        Organisation.objects.filter(pk=met.pk).update(slug="s3")
        self.store_hostname(met, "s3.georiva.example.org")

        self.assertEqual(
            self.paste(FIND_HOSTNAMES), ["s3 is on s3.georiva.example.org | expected s3.georiva.example.org"]
        )

        self.paste(MOVE_S3)
        met.site.refresh_from_db()
        self.assertEqual(met.site.hostname, "s3-met.georiva.example.org")

    def test_accounts_sharing_an_email_are_found_until_one_is_deactivated(self):
        jane = make_user("jane")
        add_member(jane, self.kenya)
        make_user("jane2")
        get_user_model().objects.filter(username="jane2").update(email="JANE@example.test")
        make_user("juma")

        self.assertEqual(
            self.paste(FIND_SHARED_EMAILS),
            [
                "jane@example.test | jane | member of ['kenya'] | grants [] | groups []",
                "jane@example.test | jane2 | member of [] | grants [] | groups []",
            ],
        )
        self.assertIsNone(find_account("jane@example.test"))

        get_user_model().objects.filter(username="jane2").update(is_active=False)
        self.assertEqual(self.paste(FIND_SHARED_EMAILS), [])
        self.assertEqual(find_account("jane@example.test"), jane)

    def test_members_who_cannot_enter_the_admin_are_found_and_let_in(self):
        juma = make_user("juma")
        add_member(juma, self.kenya)
        self.assertEqual(self.paste(FIND_SHUT_OUT), [])
        juma.groups.clear()

        self.assertEqual(self.paste(FIND_SHUT_OUT, LET_IN), ["juma in kenya"])

        self.assertTrue(juma.groups.filter(name=DATA_MANAGERS_GROUP).exists())
        self.assertEqual(self.paste(FIND_SHUT_OUT), [])

    def test_members_still_holding_grants_or_groups_are_found(self):
        catalog = Catalog.objects.create(organisation=self.kenya, name="Models", slug="models", file_format="grib")
        group = AccessGroup.objects.create(organisation=self.kenya, name="Researchers")
        for name in ("hired", "outsider"):
            user = make_user(name)
            DownloadGrant.objects.create(user=user, catalog=catalog)
            AccessGroupMembership.objects.create(user=user, group=group)
        add_member(get_user_model().objects.get(username="hired"), self.kenya)

        self.assertEqual(
            self.paste(FIND_MEMBERS_WITH_ACCESS),
            [
                f"kenya | hired@example.test | grant on {catalog}",
                "kenya | hired@example.test | in the group Researchers",
            ],
        )

    def test_the_guide_gives_these_snippets(self):
        guide = Path(__file__).resolve().parents[5] / "docs" / "upgrade-access-and-address-corrections.md"
        if not guide.exists():
            self.skipTest("only the code is mounted here, not the docs")
        for snippet in SNIPPETS:
            self.assertIn(f"```python\n{snippet}```", guide.read_text())
