"""Who may set up, change, run and delete a feed (``core/feed_permissions.py``).

Every feed address is driven over HTTP, as the person would reach it. The sweep takes its addresses
from the routes the admin registers, so a feed route added later is asked about on the day it is added.
"""

from unittest import mock

from django.contrib.auth import get_user_model
from django.contrib.auth.models import Group, Permission
from django.contrib.contenttypes.models import ContentType
from django.db import transaction
from django.test import TestCase
from django.urls import get_resolver, reverse
from django.utils import timezone

from georiva.core.models import Catalog, Collection, Unit, Variable
from georiva.core.testing import sign_in_member
from georiva.harvest.models import HarvestFeed
from georiva.ingestion.models import Delivery, FileIngestion, FileIngestionJob, PushFeed, PushSender, RunIngestion
from georiva.organisations.testing import dial_org, join_org, make_organisation
from georiva.organisations.tests.urlsweep import flatten_url_patterns
from georiva.sources.collection_definitions import CollectionDefinition, CollectionVariable, SourceKey
from georiva.sources.models import DataFeed, DataFeedCollectionLink, FetchRun

#: Asks for JSON, so a refusal is a plain 403 rather than the admin's redirect home.
AS_SCRIPT = {"HTTP_X_REQUESTED_WITH": "XMLHttpRequest"}

FEED_ROUTES = ("admin/data-feeds/", "admin/push-feeds/", "admin/harvest-feeds/", "admin/feeds/", "admin/ingestion/")

#: The feed routes that take no permission of a member, each because a POST to it changes nothing.
CHANGE_NOTHING = {
    "feed_list",
    "feed_list_results",
    "data_feed_add_select",
    "setup_wizard_select",
    "wizard_done",
    "data_feed_settings_collections",
    "data_feed_collections",
    "data_feed_fetch_run_history",
    "data_feed_fetch_run_progress",
    "definition_collection_edit",
    "feed_derived_products",
    "push_feed_derived_products",
    "push_feed_page",
    "push_feed_senders",
    "push_feed_collections",
    "push_feed_settings_collections",
    "push_feed_convert_range",
    "georiva_push_download",
    "harvest_settings_upstream",
    "harvest_settings_variables",
    "run_ingestion_history",
    "file_ingestion_detail",
    "file_ingestion_history",
    "ingestion_activity_feed",
    # Each opens its object's first tab; the tab is asked about by its own address.
    "feed_settings",
    "feed_settings_catalog",
    "feed_settings_collection",
    "feed_settings_variable",
}


def _variable(key):
    return CollectionVariable(key=key, name=key.title(), source_units="mm", source_variable=SourceKey(key))


DEFINITION = CollectionDefinition(
    key="rain", name="Rain", time_resolution="daily", variables=[_variable("precip"), _variable("snow")]
)
CATALOG = {"name": "Rain", "slug": "rain", "description": "", "file_format": "netcdf"}


class FeedsBase(TestCase):
    def setUp(self):
        from georiva.sources.tests.support import ensure_base_datafeed_viewset

        ensure_base_datafeed_viewset()
        dial_org(self.client)
        # What a source plugin declares: one collection, and what its wizard proposes for its catalog.
        for name, declared in (("get_collection_definitions", [DEFINITION]), ("get_catalog_defaults", CATALOG)):
            patched = mock.patch.object(DataFeed, name, return_value=declared)
            patched.start()
            self.addCleanup(patched.stop)
        self.unit = Unit.objects.get_or_create(symbol="mm", defaults={"name": "Millimetre"})[0]

        self.pull = DataFeed.objects.create(name="IFS", catalog=self.catalog("ifs"))
        self.rain = self.collection(self.pull.catalog, "rain")
        self.precip = self.variable(self.rain, "precip")
        self.link = DataFeedCollectionLink.objects.create(
            data_feed=self.pull, collection=self.rain, definition_key="rain"
        )
        self.run = FetchRun.objects.create(data_feed=self.pull, status=FetchRun.Status.RUNNING)

        self.harvest = HarvestFeed.objects.create(
            name="Upstream",
            catalog=self.catalog("upstream"),
            upstream_url="https://stac.upstream.example/catalog.json",
            upstream_collection_id="rain",
        )

        self.push = PushFeed.objects.create(catalog=self.catalog("wrf"), name="WRF", valid_time_format="CONTENT")
        self.surface = self.collection(self.push.catalog, "surface")
        self.t2m = self.variable(self.surface, "t2m")
        self.sender = PushSender.objects.create(push_feed=self.push, label="HPC", access_key="grv-hpc")
        self.delivery = Delivery.receive(push_feed=self.push, filename="a.nc", file_path="test-org/wrf/a.nc")
        self.delivery.mark_rejected("not written by a sender of this feed")
        self.model_run = RunIngestion.objects.create(collection=self.surface, reference_time=timezone.now())
        self.file = FileIngestion.objects.create(bucket="incoming", file_path="test-org/wrf/a.nc")
        self.job = FileIngestionJob.objects.create(
            content_type=ContentType.objects.get_for_model(FileIngestionJob),
            bucket="incoming",
            file_path="test-org/wrf/a.nc",
        )

    def catalog(self, slug):
        return Catalog.objects.create(
            organisation=make_organisation(), name=slug.upper(), slug=slug, file_format="netcdf"
        )

    def collection(self, catalog, slug):
        return Collection.objects.create(catalog=catalog, name=slug.title(), slug=slug)

    def variable(self, collection, slug):
        return Variable.objects.create(
            collection=collection, slug=slug, name=slug.title(), unit=self.unit, source_unit=self.unit
        )

    def sign_in_with(self, *codenames):
        """A member who may enter the admin and holds exactly these permissions."""
        user = sign_in_member(self.client)
        found = Permission.objects.filter(content_type__app_label__startswith="georiva", codename__in=codenames)
        self.assertEqual({permission.codename for permission in found}, set(codenames))
        user.user_permissions.add(*found)
        return user

    def sign_in_data_manager(self):
        """What every member is, by joining."""
        user = get_user_model().objects.create_user("dm", "dm@x.com", "pw")
        join_org(user)
        self.assertEqual(list(user.groups.all()), [Group.objects.get(name="Data Managers")])
        self.client.force_login(user)
        return user

    def refused(self, url, data=None, method="post"):
        return getattr(self.client, method)(url, data or {}, **AS_SCRIPT).status_code == 403


class EveryFeedRouteTests(FeedsBase):
    def kwargs_for(self, route, names):
        """The kwargs naming this fixture's objects in ``route``."""
        push = route.startswith("admin/push-feeds/")
        feed = self.push if push else self.harvest if route.startswith("admin/harvest-feeds/") else self.pull
        known = {
            "pk": feed.pk,
            "feed_pk": feed.pk,
            "kind": "pull",
            "run_pk": self.run.pk,
            "link_pk": self.link.pk,
            "definition_key": "rain",
            "model_name": "HarvestFeed",
            "sender_pk": self.sender.pk,
            "delivery_pk": self.delivery.pk,
            "run_ingestion_id": self.model_run.pk,
            "file_ingestion_id": self.file.pk,
            "job_id": self.job.pk,
            "collection_pk": self.rain.pk,
            "variable_pk": self.precip.pk,
            "tab": "describe",
        }
        missing = set(names) - set(known)
        self.assertFalse(missing, f"{route}: say here which object {missing} names")
        return {name: known[name] for name in names}

    def test_a_member_without_the_permission_is_refused_every_route_that_changes_something(self):
        self.sign_in_with()
        # A route that breaks on an empty POST has taken it.
        self.client.raise_request_exception = False
        seen, accepted = set(), []
        for pattern, prefix in flatten_url_patterns(get_resolver().url_patterns):
            route = prefix + str(pattern.pattern)
            if not route.startswith(FEED_ROUTES) or not pattern.name:
                continue
            seen.add(pattern.name)
            if pattern.name in CHANGE_NOTHING:
                continue
            url = reverse(pattern.name, kwargs=self.kwargs_for(route, pattern.pattern.converters))
            # Whatever one route did is undone before the next is asked.
            with transaction.atomic():
                refused = self.refused(url)
                transaction.set_rollback(True)
            if not refused:
                accepted.append(f"{pattern.name} ({route})")
        self.assertFalse(
            accepted,
            "Taken from a member holding no permission. Ask core/feed_permissions.py in the view, or, if a "
            "POST changes nothing, add it to CHANGE_NOTHING",
        )
        self.assertGreater(len(seen), 60)
        self.assertFalse(CHANGE_NOTHING - seen, "No longer routes")


class DeletingTests(FeedsBase):
    def test_removing_a_feeds_collection_needs_permission_to_delete_collections(self):
        url = reverse("definition_collection_remove", args=[self.pull.pk, self.link.pk])
        self.sign_in_data_manager()
        for method in ("get", "post"):
            self.assertTrue(self.refused(url, method=method))
        self.assertTrue(Collection.objects.filter(pk=self.rain.pk).exists())

    def test_whoever_may_delete_collections_removes_one(self):
        self.sign_in_with("delete_collection")
        self.client.post(reverse("definition_collection_remove", args=[self.pull.pk, self.link.pk]))
        self.assertFalse(Collection.objects.filter(pk=self.rain.pk).exists())

    def test_variables_are_added_but_not_removed_without_permission_to_delete_collections(self):
        url = reverse("definition_collection_vars_edit", args=[self.pull.pk, self.link.pk])
        self.sign_in_data_manager()
        self.assertContains(self.client.get(url), "needs permission to delete collections")

        self.client.post(url, {"variables": ["snow"], "confirmed": "1"})

        self.assertEqual(set(self.rain.variables.values_list("slug", flat=True)), {"precip", "snow"})

    def test_whoever_may_delete_collections_removes_a_variable(self):
        url = reverse("definition_collection_vars_edit", args=[self.pull.pk, self.link.pk])
        self.sign_in_with("change_datafeed", "delete_collection")
        self.client.post(url, {"variables": ["snow"], "confirmed": "1"})
        self.assertEqual(set(self.rain.variables.values_list("slug", flat=True)), {"snow"})

    def test_deleting_a_push_feed_needs_its_delete_permission(self):
        url = reverse("push_feed_delete", args=[self.push.pk])
        self.sign_in_data_manager()
        for method in ("get", "post"):
            self.assertTrue(self.refused(url, method=method))
        self.assertTrue(PushFeed.objects.filter(pk=self.push.pk, senders=self.sender).exists())

    def test_whoever_may_delete_push_feeds_deletes_one(self):
        self.sign_in_with("delete_pushfeed")
        with mock.patch("georiva.ingestion.machine_senders.revoke_all"):
            self.client.post(reverse("push_feed_delete", args=[self.push.pk]))
        self.assertFalse(PushFeed.objects.filter(pk=self.push.pk).exists())


class DataManagersRunFeedsTests(FeedsBase):
    """Every member sets feeds up, changes their settings and runs them."""

    def setUp(self):
        super().setUp()
        self.sign_in_data_manager()

    def test_every_setup_wizard_opens(self):
        for name, kwargs in (
            ("upload_wizard_step1", {}),
            ("harvest_wizard_step1", {}),
            ("wizard_step1_catalog", {"model_name": "HarvestFeed"}),
        ):
            with self.subTest(name):
                self.assertEqual(self.client.get(reverse(name, kwargs=kwargs)).status_code, 200)

    def test_add_data_offers_every_way_in(self):
        response = self.client.get(reverse("add_data"))
        for name in ("data_feed_add_select", "upload_wizard_step1", "harvest_wizard_step1"):
            self.assertContains(response, reverse(name))

    def test_run_now_starts_a_run(self):
        with mock.patch.object(DataFeed, "run_now") as run_now:
            self.client.post(reverse("data_feed_detail", args=[self.pull.pk]), {"action": "fetch_now"})
        run_now.assert_called_once()

    def test_a_feeds_settings_are_saved(self):
        self.client.post(reverse("push_feed_edit", args=[self.push.pk]), self.push_settings("Renamed"))
        self.push.refresh_from_db()
        self.assertEqual(self.push.name, "Renamed")

    def test_files_are_uploaded_and_a_rejected_one_retried(self):
        self.assertEqual(self.client.get(reverse("push_feed_upload", args=[self.push.pk])).status_code, 200)
        with mock.patch("georiva.ingestion.quarantine.retry") as retry:
            self.client.post(reverse("delivery_retry", args=[self.push.pk, self.delivery.pk]))
        retry.assert_called_once()

    def test_a_model_run_is_closed(self):
        self.client.post(reverse("run_ingestion_detail", args=[self.model_run.pk]), {"action": "close"})
        self.model_run.refresh_from_db()
        self.assertFalse(self.model_run.is_open)

    def push_settings(self, name):
        return {"name": name, "files_per_run": 1, "reference_time_source": self.push.reference_time_source}


class OnlyWhatOneMayDoIsOfferedTests(FeedsBase):
    def links(self, url, **kwargs):
        response = self.client.get(url)
        self.assertEqual(response.status_code, 200, url)
        return response.content.decode()

    def test_a_data_manager_is_offered_running_and_adding_but_no_deleting(self):
        self.sign_in_data_manager()
        listing = self.links(reverse("feed_list"))
        self.assertIn(reverse("push_feed_upload", args=[self.push.pk]), listing)
        self.assertNotIn(reverse("push_feed_delete", args=[self.push.pk]), listing)
        self.assertNotIn(reverse("data_feed_delete", args=[self.pull.pk]), listing)
        cards = self.links(reverse("data_feed_settings_collections", args=[self.pull.pk]))
        self.assertIn(reverse("definition_collection_vars_edit", args=[self.pull.pk, self.link.pk]), cards)
        self.assertNotIn(reverse("definition_collection_remove", args=[self.pull.pk, self.link.pk]), cards)

    def test_a_member_who_may_only_look_is_offered_nothing_to_change(self):
        self.sign_in_with()
        pull, push, harvest = self.pull.pk, self.push.pk, self.harvest.pk
        for page, absent in (
            (reverse("feed_list"), [reverse("add_data"), reverse("push_feed_upload", args=[push])]),
            (
                reverse("data_feed_detail", args=[pull]),
                [
                    "fetch_now",
                    "check_new_files",
                    reverse("data_feed_fetch_run_cancel", args=[pull, self.run.pk]),
                ],
            ),
            (reverse("data_feed_ingestions", args=[pull]), ["ingest_now", "check_unprocessed"]),
            (
                reverse("data_feed_fetch_run_detail", args=[pull, self.run.pk]),
                [
                    reverse("data_feed_fetch_run_recover", args=[pull, self.run.pk]),
                    reverse("data_feed_fetch_run_cancel", args=[pull, self.run.pk]),
                ],
            ),
            (
                reverse("data_feed_fetch_run_progress", args=[pull, self.run.pk]),
                [reverse("data_feed_fetch_run_cancel", args=[pull, self.run.pk])],
            ),
            (reverse("run_ingestion_detail", args=[self.model_run.pk]), ["Close this run"]),
            (
                reverse("push_feed_page", args=[push]),
                [
                    reverse("push_feed_upload", args=[push]),
                    reverse("delivery_retry", args=[push, self.delivery.pk]),
                ],
            ),
            (
                reverse("push_feed_settings_collections", args=[push]),
                [reverse("push_feed_add_sample", args=[push]), reverse("push_feed_add_derived", args=[push])],
            ),
            (
                reverse("harvest_settings_upstream", args=[harvest]),
                [reverse("harvest_recheck_upstream", args=[harvest])],
            ),
            (reverse("harvest_settings_variables", args=[harvest]), [reverse("harvest_add_variables", args=[harvest])]),
        ):
            content = self.links(page)
            for address in absent:
                with self.subTest(page=page, address=address):
                    self.assertNotIn(address, content)

    def test_a_feeds_own_settings_are_shown_read_only(self):
        self.sign_in_with()
        for url in (
            reverse("push_feed_edit", args=[self.push.pk]),
            reverse("push_feed_file_format", args=[self.push.pk]),
            reverse("data_feed_edit", args=[self.pull.pk]),
            reverse("data_feed_edit", args=[self.harvest.pk]),
        ):
            with self.subTest(url):
                self.assertContains(self.client.get(url), "You can read these settings but not change them.")

    def test_what_a_harvest_reads_a_variable_from_is_the_feeds_to_change(self):
        collection = self.collection(self.harvest.catalog, "tides")
        DataFeedCollectionLink.objects.create(data_feed=self.harvest, collection=collection, definition_key="harvest")
        variable = self.variable(collection, "tide")
        url = reverse(
            "feed_settings_variable_tab",
            kwargs={
                "kind": "pull",
                "feed_pk": self.harvest.pk,
                "collection_pk": collection.pk,
                "variable_pk": variable.pk,
                "tab": "mapping",
            },
        )
        self.sign_in_with("change_collection")
        self.assertContains(self.client.get(url), "You can read these settings but not change them.")
        self.assertTrue(self.refused(url))


class WhichPermissionTests(FeedsBase):
    def test_a_permission_on_every_pull_feed_covers_each_kind(self):
        self.sign_in_with("change_datafeed")
        self.assertFalse(self.refused(reverse("harvest_recheck_upstream", args=[self.harvest.pk]), method="get"))

    def test_a_permission_on_one_kind_does_not_cover_the_others(self):
        self.sign_in_with("change_harvestfeed")
        self.assertTrue(self.refused(reverse("data_feed_detail", args=[self.pull.pk])))
        with mock.patch.object(HarvestFeed, "run_now"):
            self.assertFalse(self.refused(reverse("data_feed_detail", args=[self.harvest.pk]), {"action": "fetch_now"}))

    def test_the_feed_permissions_can_be_given_in_a_groups_form(self):
        from wagtail import hooks

        offered = {permission.codename for hook in hooks.get_hooks("register_permissions") for permission in hook()}
        self.assertLessEqual(
            {"add_datafeed", "change_datafeed", "add_pushfeed", "change_pushfeed", "delete_pushfeed"}, offered
        )
