"""An admin deletes items so their origin can bring them back (ADR 0053).

What a delete sets in motion that a plain ORM delete does not, and which
retention and retraction must therefore never trigger:

- the model runs it reached are dropped (no item left) or reopened (items left);
- a derived item it deleted is recomputed;
- the source files it emptied are marked for re-ingest;
- it is audited.

And the admin surface: a confirmation page that says all of this before
anything is deleted, a whole run handed to a task, and the snippet's own
delete sent here.
"""

from datetime import UTC, datetime, timedelta
from unittest import mock

from django.contrib.auth import get_user_model
from django.contrib.auth.models import Group
from django.test import TestCase
from django.urls import reverse
from django.utils import timezone
from wagtail.models import ModelLogEntry

from georiva.core import item_deletion
from georiva.core.models import Asset, Item
from georiva.events.testing import event_context
from georiva.ingestion.models import FileIngestion, RunIngestion
from georiva.organisations.testing import dial_org, join_org, make_org_tree, make_organisation
from georiva.processing.models import DerivationRun, DerivedProduct

User = get_user_model()

RUN = datetime(2026, 3, 1, 0, 0, tzinfo=UTC)
RECOMPUTE = "georiva.processing.tasks.run_unit_task"


class _Fixture(TestCase):
    def setUp(self):
        # Freeing the deleted assets' objects is ADR 0032's, tested there.
        patcher = mock.patch("georiva.core.tasks.delete_asset_objects.delay")
        patcher.start()
        self.addCleanup(patcher.stop)
        tree = make_org_tree(make_organisation())
        self.collection = tree["collection"]
        self.variable = tree["variable"]
        tree["item"].delete()

    def item(self, hours, *, reference_time=RUN, source_file="", remote=False, **fields):
        item = Item.objects.create(
            collection=self.collection,
            time=(reference_time or RUN) + timedelta(hours=hours),
            reference_time=reference_time,
            source_file=source_file,
            **fields,
        )
        href = f"https://upstream.example/{hours}.tif" if remote else f"org/forecast/{hours}.tif"
        Asset.objects.create(item=item, variable=self.variable, href=href)
        return item

    def closed_run(self, reference_time=RUN, *, last_file_at=None):
        run = RunIngestion.objects.create(
            collection=self.collection,
            reference_time=reference_time,
            last_file_at=last_file_at,
        )
        with event_context():
            run.close(RunIngestion.Closer.QUIET_PERIOD)
        run.refresh_from_db()
        return run

    def delete(self, items, user=None):
        with mock.patch(RECOMPUTE) as task, self.captureOnCommitCallbacks(execute=True), event_context():
            count = item_deletion.delete(self.collection, items, user=user)
        self.recompute = task.delay
        return count

    def items(self, *items):
        return item_deletion.items_of(self.collection, item_ids=[i.pk for i in items])


class RunsTests(_Fixture):
    def test_a_closed_run_with_items_left_reopens_at_the_next_revision(self):
        first, _second = self.item(0), self.item(6)
        run = self.closed_run(last_file_at=timezone.now() - timedelta(days=1))

        self.delete(self.items(first))

        run.refresh_from_db()
        self.assertEqual(run.status, RunIngestion.Status.OPEN)
        self.assertEqual(run.revision, 1)
        self.assertEqual(run.closed_by, "")

    def test_a_reopened_run_restarts_its_quiet_clock(self):
        # Otherwise the quiet-period closer closes it again at its next tick.
        first, _second = self.item(0), self.item(6)
        run = self.closed_run(last_file_at=timezone.now() - timedelta(days=1))

        self.delete(self.items(first))

        run.refresh_from_db()
        self.assertGreater(run.last_file_at, timezone.now() - timedelta(minutes=1))

    def test_a_store_run_keeps_its_quiet_clock_empty(self):
        first, _second = self.item(0), self.item(6)
        run = self.closed_run(last_file_at=None)

        self.delete(self.items(first))

        run.refresh_from_db()
        self.assertEqual(run.status, RunIngestion.Status.OPEN)
        self.assertIsNone(run.last_file_at)

    def test_a_run_with_no_item_left_loses_its_row(self):
        first, second = self.item(0), self.item(6)
        self.closed_run()

        self.delete(self.items(first, second))

        self.assertFalse(RunIngestion.objects.filter(collection=self.collection).exists())

    def test_another_runs_record_is_untouched(self):
        mine = self.item(0)
        self.item(6, reference_time=RUN + timedelta(hours=12))
        other = self.closed_run(RUN + timedelta(hours=12))

        self.delete(self.items(mine))

        other.refresh_from_db()
        self.assertEqual(other.status, RunIngestion.Status.CLOSED)

    def test_a_plain_delete_reopens_nothing(self):
        # Retention prunes items through the ORM; it must not reopen the runs it prunes.
        first, _second = self.item(0), self.item(6)
        run = self.closed_run()

        Item.objects.filter(pk=first.pk).delete()

        run.refresh_from_db()
        self.assertEqual(run.status, RunIngestion.Status.CLOSED)


class DerivedItemTests(_Fixture):
    def derived(self):
        item = self.item(0)
        run = DerivationRun.objects.create(
            engine_type="climatology",
            digest="1",
            unit_key={"slot": 7},
            unit_hash="u",
            status=DerivationRun.Status.COMPLETED,
            produced_item=item,
        )
        return item, run

    def test_a_deleted_derived_item_is_recomputed_once_the_delete_commits(self):
        item, _run = self.derived()

        self.delete(self.items(item))

        self.recompute.assert_called_once_with(engine_type="climatology", unit={"slot": 7}, reason="item_deleted")

    def test_a_plain_delete_recomputes_nothing(self):
        # Retraction deletes a produced item; re-running its unit would undo it.
        item, _run = self.derived()

        with mock.patch(RECOMPUTE) as task, self.captureOnCommitCallbacks(execute=True):
            Item.objects.filter(pk=item.pk).delete()

        task.delay.assert_not_called()

    def test_an_ingested_item_recomputes_nothing(self):
        self.delete(self.items(self.item(0)))

        self.recompute.assert_not_called()


class SourceFileTests(_Fixture):
    def test_the_source_file_of_a_deleted_item_is_marked_for_re_ingest(self):
        # Another item of the file is left, so `lost_its_data` alone would not bring it back.
        first = self.item(0, source_file="sources:org/forecast/run.grib2")
        self.item(6, source_file="sources:org/forecast/run.grib2")
        log = FileIngestion.objects.create(
            bucket="sources", file_path="org/forecast/run.grib2", status=FileIngestion.Status.COMPLETED
        )

        self.delete(self.items(first))

        log.refresh_from_db()
        self.assertTrue(log.force_reingest)

    def test_other_files_are_not_marked(self):
        first = self.item(0, source_file="sources:org/forecast/a.grib2")
        other = FileIngestion.objects.create(
            bucket="sources", file_path="org/forecast/b.grib2", status=FileIngestion.Status.COMPLETED
        )

        self.delete(self.items(first))

        other.refresh_from_db()
        self.assertFalse(other.force_reingest)


class AuditTests(_Fixture):
    def setUp(self):
        super().setUp()
        self.user = User.objects.create_superuser("auditor", "a@x.com", "pw")

    def test_one_item_is_logged_as_its_own_delete(self):
        item = self.item(0)

        self.delete(self.items(item), user=self.user)

        entry = ModelLogEntry.objects.get(action="wagtail.delete")
        self.assertEqual(entry.object_id, str(item.pk))
        self.assertEqual(entry.user, self.user)

    def test_several_items_are_one_entry_on_the_collection(self):
        self.delete(self.items(self.item(0), self.item(6)), user=self.user)

        entry = ModelLogEntry.objects.get(action=item_deletion.ITEMS_DELETED_ACTION)
        self.assertEqual(entry.object_id, str(self.collection.pk))
        self.assertEqual(entry.data["count"], 2)
        self.assertEqual(entry.data["reference_times"], [RUN.isoformat()])
        self.assertIn("Deleted 2 items", entry.message)


class PlanTests(_Fixture):
    def test_it_says_how_each_item_comes_back(self):
        items = [
            self.item(0, source_file="sources:org/forecast/a.grib2"),
            self.item(1, source_file="incoming:org/forecast/b.tif"),
            self.item(2, harvested_by_id=99),
            self.item(3),
        ]

        plan = item_deletion.plan(self.collection, self.items(*items))

        self.assertEqual(
            plan.origin_rows,
            [(item_deletion.HARVESTED, 1), (item_deletion.SOURCES, 1), (item_deletion.UPLOADED, 1), ("other", 1)],
        )

    def test_it_counts_files_freed_apart_from_remote_assets(self):
        plan = item_deletion.plan(self.collection, self.items(self.item(0), self.item(1, remote=True)))

        self.assertEqual((plan.asset_count, plan.local_asset_count, plan.remote_asset_count), (2, 1, 1))

    def test_it_names_runs_dropped_and_reopened(self):
        later = RUN + timedelta(hours=12)
        whole, partial = self.item(0), self.item(0, reference_time=later)
        self.item(6, reference_time=later)
        self.closed_run(RUN)
        self.closed_run(later)

        plan = item_deletion.plan(self.collection, self.items(whole, partial))

        self.assertEqual(plan.runs_dropped, [RUN])
        self.assertEqual(plan.runs_reopened, [later])

    def test_it_deletes_nothing(self):
        item = self.item(0)

        item_deletion.plan(self.collection, self.items(item))

        self.assertTrue(Item.objects.filter(pk=item.pk).exists())


class RunTaskTests(_Fixture):
    def test_it_deletes_every_item_of_the_run_and_only_that_run(self):
        self.item(0), self.item(6)
        kept = self.item(0, reference_time=RUN + timedelta(hours=12))

        from georiva.core.tasks import delete_run_items

        with mock.patch(RECOMPUTE), event_context():
            count = delete_run_items.run(self.collection.pk, RUN.isoformat())

        self.assertEqual(count, 2)
        self.assertEqual(list(Item.objects.filter(collection=self.collection)), [kept])


class ConfirmationPageTests(_Fixture):
    def setUp(self):
        super().setUp()
        self.user = User.objects.create_superuser("deleter", "d@x.com", "pw")
        dial_org(self.client)
        self.client.force_login(self.user)
        self.url = reverse("collection_items_delete", args=[self.collection.pk])

    def test_get_shows_what_will_happen_and_deletes_nothing(self):
        item = self.item(0, source_file="sources:org/forecast/a.grib2")

        response = self.client.get(self.url, {"id": item.pk})

        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "Ingested again from its source file at the next Sweep.")
        self.assertTrue(Item.objects.filter(pk=item.pk).exists())

    def test_a_variable_filter_is_said_not_to_narrow_the_delete(self):
        item = self.item(0)

        response = self.client.get(self.url, {"id": item.pk, "var": self.variable.slug})

        self.assertContains(response, "This deletes whole items")

    def test_post_deletes_the_selected_items(self):
        first, second = self.item(0), self.item(6)

        with mock.patch(RECOMPUTE), self.captureOnCommitCallbacks(execute=True):
            response = self.client.post(self.url, {"id": [first.pk]})

        self.assertRedirects(
            response, reverse("collection_items_list", args=[self.collection.pk]), fetch_redirect_response=False
        )
        self.assertEqual(list(Item.objects.filter(collection=self.collection)), [second])

    def test_post_of_a_run_hands_it_to_the_task(self):
        self.item(0)

        with mock.patch("georiva.core.tasks.delete_run_items.delay") as delay:
            self.client.post(self.url, {"run": RUN.isoformat()})

        delay.assert_called_once_with(self.collection.pk, RUN.isoformat(), self.user.pk)
        self.assertTrue(Item.objects.filter(collection=self.collection).exists())

    def test_nothing_selected_goes_back_to_the_items_page(self):
        response = self.client.get(self.url)

        self.assertRedirects(
            response, reverse("collection_items_list", args=[self.collection.pk]), fetch_redirect_response=False
        )

    def test_another_organisations_items_are_not_found(self):
        theirs = make_org_tree(make_organisation("other"))

        response = self.client.post(
            reverse("collection_items_delete", args=[theirs["collection"].pk]), {"id": theirs["item"].pk}
        )

        self.assertEqual(response.status_code, 404)
        self.assertTrue(Item.objects.filter(pk=theirs["item"].pk).exists())

    def test_an_item_of_another_collection_is_not_deleted_through_this_one(self):
        elsewhere = make_org_tree(make_organisation(), slug="elsewhere")["item"]

        with mock.patch(RECOMPUTE):
            self.client.post(self.url, {"id": elsewhere.pk})

        self.assertTrue(Item.objects.filter(pk=elsewhere.pk).exists())

    def test_a_user_without_the_delete_permission_is_refused(self):
        item = self.item(0)
        user = User.objects.create_user("dm-del", "dm@x.com", "pw")
        join_org(user)
        user.groups.add(Group.objects.get(name="Data Managers"))
        self.client.force_login(user)

        response = self.client.post(self.url, {"id": item.pk})

        # Wagtail's admin answers a PermissionDenied with a redirect home and a message.
        self.assertRedirects(response, reverse("wagtailadmin_home"), fetch_redirect_response=False)
        self.assertTrue(Item.objects.filter(pk=item.pk).exists())


class ItemsPageTests(_Fixture):
    def setUp(self):
        super().setUp()
        dial_org(self.client)

    def test_it_offers_deleting_an_item_and_its_run(self):
        self.client.force_login(User.objects.create_superuser("root", "r@x.com", "pw"))
        item = self.item(0)

        response = self.client.get(reverse("collection_items_list", args=[self.collection.pk]))

        self.assertContains(response, f"?id={item.pk}")
        self.assertContains(response, "Delete the 2026-03-01 00:00 UTC run")
        self.assertContains(response, "Delete selected")

    def test_the_delete_page_names_the_products_that_run_again(self):
        self.client.force_login(User.objects.create_superuser("root", "r@x.com", "pw"))
        product = DerivedProduct.objects.create(
            organisation=self.collection.catalog.organisation, name="Daily rain", slug="daily-rain", graph={}
        )
        for lead, label in ((0, product.engine_type), (6, "climatology"), (12, "product:999999")):
            DerivationRun.objects.create(
                engine_type=label,
                digest="1",
                unit_key={"slot": lead},
                unit_hash=f"u{lead}",
                status=DerivationRun.Status.COMPLETED,
                produced_item=self.item(lead),
            )

        response = self.client.get(
            reverse("collection_items_delete", args=[self.collection.pk]), {"run": "2026-03-01T00:00:00+00:00"}
        )

        self.assertEqual(response.context["recomputed"], [("Daily rain", 1), ("climatology", 1), ("product:999999", 1)])

    def test_the_delete_page_of_a_run_names_the_collection(self):
        self.client.force_login(User.objects.create_superuser("root", "r@x.com", "pw"))
        self.item(0)

        response = self.client.get(
            reverse("collection_items_delete", args=[self.collection.pk]), {"run": "2026-03-01T00:00:00+00:00"}
        )

        self.assertContains(response, f"1 item of <strong>{self.collection.name}</strong>?")

    def test_a_user_who_may_not_delete_is_offered_nothing(self):
        user = User.objects.create_user("dm-page", "dmp@x.com", "pw")
        join_org(user)
        user.groups.add(Group.objects.get(name="Data Managers"))
        self.client.force_login(user)
        self.item(0)

        response = self.client.get(reverse("collection_items_list", args=[self.collection.pk]))

        self.assertNotContains(response, "Delete selected")


class SnippetDeleteTests(_Fixture):
    def setUp(self):
        super().setUp()
        dial_org(self.client)
        self.client.force_login(User.objects.create_superuser("snip", "s@x.com", "pw"))

    def test_the_snippet_delete_sends_people_to_the_confirmation_page(self):
        item = self.item(0)

        response = self.client.post(reverse("wagtailsnippets_georivacore_item:delete", args=[item.pk]))

        self.assertEqual(response.status_code, 302)
        self.assertIn(reverse("collection_items_delete", args=[self.collection.pk]), response["Location"])
        self.assertTrue(Item.objects.filter(pk=item.pk).exists())

    def test_the_snippet_bulk_delete_deletes_nothing(self):
        item = self.item(0)

        response = self.client.post(
            reverse("wagtail_bulk_action", args=["georivacore", "item", "delete"]) + f"?id={item.pk}"
        )

        self.assertEqual(response.status_code, 302)
        self.assertTrue(Item.objects.filter(pk=item.pk).exists())
