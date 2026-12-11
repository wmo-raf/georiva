"""The Failures page: the organisation's failed and refused events of the last days, reached from the
home page's Feed health panel (ADR 0030, ADR 0064)."""

import uuid

from django.contrib.auth.models import Group, Permission
from django.db import connection
from django.test import TestCase, override_settings
from django.urls import reverse

from georiva.events.failures import failures_url
from georiva.events.models import EventIndex
from georiva.events.testing import event_context
from georiva.ingestion.models import FileIngestion
from georiva.organisations.models import OrganisationMembership
from georiva.organisations.provisioning import provision_organisation
from georiva.organisations.tests.factories import PASSWORD, add_member, make_user
from georiva.processing.models import DerivationRun
from georiva.sources.models import DataFeed, FetchRun


def _fail_a_file(org, path, outcome="failed", error="could not read band 1"):
    with event_context(organisation_id=org.pk if org else None):
        FileIngestion.register("sources", path)
        FileIngestion.mark_failed("sources", path, error, outcome=outcome)


@override_settings(GEORIVA_BASE_DOMAIN="georiva.test", ALLOWED_HOSTS=["*"])
class FailuresTestCase(TestCase):
    @classmethod
    def setUpTestData(cls):
        from georiva.core.models import Catalog

        cls.kenya = provision_organisation(name="Kenya Met", slug="kenya")
        cls.uganda = provision_organisation(name="Uganda Met", slug="uganda")
        _fail_a_file(cls.kenya, "kenya/chirps/rainfall/bad.tif")
        _fail_a_file(cls.uganda, "uganda/chirps/rainfall/theirs.tif")
        # unattributed refusal
        _fail_a_file(None, "atlantis/x/y/z.tif", outcome="refused", error="Unknown organisation")
        catalog = Catalog.objects.create(organisation=cls.kenya, name="C", slug="chirps", file_format="geotiff")
        cls.feed = DataFeed.objects.create(name="CHIRPS", catalog=catalog)
        with event_context(organisation_id=cls.kenya.pk):
            FetchRun.objects.create(data_feed=cls.feed).mark_failed("source down")
            DerivationRun.acquire(
                recipe_type="promotion", recipe_version="1", unit_key={}, unit_hash="a" * 64
            ).mark_failed("boom")
            # A success is not a failure.
            FileIngestion.register("sources", "kenya/chirps/rainfall/good.tif")
            FileIngestion.acquire("sources", "kenya/chirps/rainfall/good.tif", "w")
            FileIngestion.mark_completed("sources", "kenya/chirps/rainfall/good.tif")

    def setUp(self):
        user = make_user("amina")
        add_member(user, self.kenya, role=OrganisationMembership.Role.ADMIN)
        group = Group.objects.create(name="everything")
        group.permissions.add(*Permission.objects.all())
        user.groups.add(group)
        self.client.login(username="amina", password=PASSWORD)
        self.client.defaults["HTTP_HOST"] = "kenya.georiva.test"

    def _request(self):
        return self.client.get(reverse("wagtailadmin_home")).wsgi_request


class FailureGroupKeyTests(FailuresTestCase):
    """``record()`` writes each event's failure group key onto its index row."""

    def _key(self, event_type):
        return EventIndex.objects.get(
            event_type=event_type, organisation=self.kenya, outcome_class="failed"
        ).failure_group_key

    def test_a_file_failure_rolls_up_under_its_collection(self):
        self.assertEqual(self._key("georivaingestion.fileingestionfinished"), "collection:chirps/rainfall")

    def test_a_fetch_failure_rolls_up_under_its_feed(self):
        self.assertEqual(self._key("georivasources.fetchrunfinished"), f"feed:{self.feed.pk}")

    def test_a_derivation_failure_without_a_product_rolls_up_under_its_recipe(self):
        self.assertEqual(self._key("georivaprocessing.derivationattemptfinished"), "recipe:promotion")

    def test_successes_carry_a_key_too(self):
        completed = EventIndex.objects.get(
            event_type="georivaingestion.fileingestionfinished", organisation=self.kenya, outcome_class="ok"
        )
        self.assertEqual(completed.failure_group_key, "collection:chirps/rainfall")


class FailuresPageTests(FailuresTestCase):
    def test_it_adds_no_menu_entry(self):
        from wagtail.admin.menu import admin_menu

        urls = [item.url for item in admin_menu.registered_menu_items if getattr(item, "url", None)]
        self.assertFalse([url for url in urls if "/events/failures" in url], urls)

    def test_it_lists_every_failure_of_this_organisation(self):
        page = self.client.get(reverse("events_failures"))

        self.assertEqual(page.status_code, 200)
        self.assertEqual(
            sorted(row.type_label for row in page.context["rows"]),
            ["Derivation attempt", "Fetch finished", "File ingestion finished"],
        )
        self.assertContains(page, "bad.tif")
        self.assertNotContains(page, "theirs.tif")
        self.assertNotContains(page, "atlantis")

    def test_it_filters_to_one_group(self):
        _fail_a_file(self.kenya, "kenya/chirps/rainfall/more.tif")
        _fail_a_file(self.kenya, "kenya/chirps/tmax/elsewhere.tif")

        page = self.client.get(failures_url("georivaingestion.fileingestionfinished", "collection:chirps/rainfall"))

        self.assertEqual(len(page.context["rows"]), 2)
        self.assertContains(page, "more.tif")
        self.assertNotContains(page, "elsewhere.tif")
        self.assertEqual(page.context["group_label"], "chirps/rainfall")

    def test_it_pages_through_long_lists(self):
        for i in range(60):
            _fail_a_file(self.kenya, f"kenya/chirps/rainfall/{i}.tif")

        first = self.client.get(reverse("events_failures"))
        second = self.client.get(reverse("events_failures") + "?page=2")

        self.assertEqual(len(first.context["rows"]), 50)
        self.assertEqual(len(second.context["rows"]), 13)


class BackfillTests(FailuresTestCase):
    """Migration 0004 fills the key on failures recorded before the column existed."""

    def test_past_failures_get_their_key_and_successes_are_left_alone(self):
        import importlib

        from django.apps import apps

        from georiva.sources.models import FetchRunFinished

        backfill = importlib.import_module("georiva.events.migrations.0004_eventindex_failure_group_key").backfill

        def unkeyed(outcome, outcome_class):
            event = FetchRunFinished.objects.create(
                organisation=self.kenya,
                correlation_id=uuid.uuid4(),
                actor="system:test",
                data_feed=self.feed,
                feed_name="CHIRPS",
                catalog_slug="chirps",
                outcome=outcome,
            )
            EventIndex.objects.create(
                event_id=event.pk,
                event_type="georivasources.fetchrunfinished",
                correlation_id=event.correlation_id,
                occurred_at=event.occurred_at,
                organisation=self.kenya,
                outcome_class=outcome_class,
            )
            return event.pk

        failed, completed = unkeyed("failed", "failed"), unkeyed("completed", "ok")
        with connection.schema_editor() as editor:
            backfill(apps, editor)

        self.assertEqual(EventIndex.objects.get(pk=failed).failure_group_key, f"feed:{self.feed.pk}")
        self.assertEqual(EventIndex.objects.get(pk=completed).failure_group_key, "")
        page = self.client.get(failures_url("georivasources.fetchrunfinished", f"feed:{self.feed.pk}"))
        self.assertEqual(len(page.context["rows"]), 2)
