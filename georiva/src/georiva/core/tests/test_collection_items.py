from datetime import UTC, datetime, timedelta

from django.contrib.auth import get_user_model
from django.test import TestCase
from django.urls import reverse

from georiva.core.models import Asset, Catalog, Collection, Item
from georiva.ingestion.models import FileIngestion
from georiva.organisations.testing import dial_org, make_org_tree, make_organisation

User = get_user_model()


def _setup():
    catalog = Catalog.objects.create(
        organisation=make_organisation(), name="Models", slug="models", file_format="grib2"
    )
    collection = Collection.objects.create(catalog=catalog, name="Surface", slug="surface")
    return catalog, collection


def _make_item(collection, source_file, t=None):
    if t is None:
        t = datetime(2024, 1, 1, tzinfo=UTC)
    return Item.objects.create(collection=collection, time=t, source_file=source_file)


def _make_fi(bucket, file_path, status, error=""):
    return FileIngestion.objects.create(
        bucket=bucket,
        file_path=file_path,
        status=status,
        error=error,
    )


class CollectionItemsIngestionBadgeTests(TestCase):
    def setUp(self):
        self.user = User.objects.create_superuser("admin_ci", "ci@test.com", "pw")
        dial_org(self.client)
        self.client.force_login(self.user)
        self.catalog, self.collection = _setup()
        self.url = reverse("collection_items_list", args=[self.collection.pk])

    def test_completed_ingestion_shows_completed_badge(self):
        _make_item(self.collection, "mybucket:models/surface/file.grib")
        _make_fi("mybucket", "models/surface/file.grib", FileIngestion.Status.COMPLETED)

        response = self.client.get(self.url)

        self.assertEqual(response.status_code, 200)
        self.assertContains(response, 'class="w-status w-status--primary ci-log-tag"')

    def test_failed_ingestion_shows_failed_badge_with_error(self):
        _make_item(self.collection, "mybucket:models/surface/failed.grib")
        _make_fi(
            "mybucket",
            "models/surface/failed.grib",
            FileIngestion.Status.FAILED,
            error="Decoding error",
        )

        response = self.client.get(self.url)

        self.assertEqual(response.status_code, 200)
        # Wagtail's styleguide has no critical tag: a failure is the outline
        # tag, its error on hover.
        self.assertContains(response, 'class="w-status ci-log-tag"')
        self.assertNotContains(response, "w-status--primary ci-log-tag")
        self.assertContains(response, 'title="Decoding error"')

    def test_item_with_no_ingestion_shows_dash(self):
        _make_item(self.collection, "")

        response = self.client.get(self.url)

        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "w-text-text-meta")

    def test_multiple_items_from_same_source_file_all_show_status(self):
        _make_item(self.collection, "mybucket:models/surface/multi.grib", t=datetime(2024, 1, 1, tzinfo=UTC))
        _make_item(self.collection, "mybucket:models/surface/multi.grib", t=datetime(2024, 1, 2, tzinfo=UTC))
        _make_fi("mybucket", "models/surface/multi.grib", FileIngestion.Status.COMPLETED)

        response = self.client.get(self.url)

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.content.decode().count('class="w-status w-status--primary ci-log-tag"'), 2)


class CollectionItemsRunColumnTests(TestCase):
    """Items that share a valid time are told apart by their run, whatever the
    collection's forecast flag says: the data's own answer decides (#685)."""

    def setUp(self):
        dial_org(self.client)
        self.client.force_login(User.objects.create_superuser("admin_runs", "runs@test.com", "pw"))
        self.catalog, self.collection = _setup()
        self.url = reverse("collection_items_list", args=[self.collection.pk])

    def test_a_collection_with_runs_shows_each_items_run(self):
        valid = datetime(2026, 12, 2, tzinfo=UTC)
        for run in (datetime(2026, 12, 1, 12, tzinfo=UTC), datetime(2026, 12, 1, 18, tzinfo=UTC)):
            Item.objects.create(collection=self.collection, time=valid, reference_time=run)

        response = self.client.get(self.url)

        self.assertContains(response, "Reference time")
        self.assertContains(response, "2026-12-01 12:00")
        self.assertContains(response, "2026-12-01 18:00")

    def test_a_collection_without_runs_has_no_run_column(self):
        _make_item(self.collection, "")

        self.assertNotContains(self.client.get(self.url), "Reference time")


class CollectionItemsOrderTests(TestCase):
    """With runs the list leads with the run: newest run first, each run's valid
    times read forward, items of no run after every run, newest first."""

    RUN_A = datetime(2026, 12, 1, 0, tzinfo=UTC)
    RUN_B = datetime(2026, 12, 1, 12, tzinfo=UTC)

    def setUp(self):
        dial_org(self.client)
        self.client.force_login(User.objects.create_superuser("admin_order", "order@test.com", "pw"))
        tree = make_org_tree(make_organisation())
        self.collection, self.variable = tree["collection"], tree["variable"]
        tree["item"].delete()
        self.url = reverse("collection_items_list", args=[self.collection.pk])

    def item(self, time, reference_time=None):
        item = Item.objects.create(collection=self.collection, time=time, reference_time=reference_time)
        Asset.objects.create(item=item, variable=self.variable, href=f"org/{item.pk}.tif")
        return item

    def listed(self, **params):
        return list(self.client.get(self.url, params).context["page_obj"].object_list)

    def test_runs_newest_first_lead_times_forward_runless_items_last(self):
        a0 = self.item(self.RUN_A, self.RUN_A)
        a6 = self.item(self.RUN_A + timedelta(hours=6), self.RUN_A)
        b6 = self.item(self.RUN_B + timedelta(hours=6), self.RUN_B)
        b0 = self.item(self.RUN_B, self.RUN_B)
        older = self.item(datetime(2026, 11, 1, tzinfo=UTC))
        newer = self.item(datetime(2026, 11, 2, tzinfo=UTC))

        expected = [b0, b6, a0, a6, newer, older]
        self.assertEqual(self.listed(), expected)
        # The variable tab narrows with a DISTINCT, which must keep the same order.
        self.assertEqual(self.listed(var=self.variable.slug), expected)

    def test_reference_time_is_the_first_column_when_there_are_runs(self):
        self.item(self.RUN_A, self.RUN_A)

        html = self.client.get(self.url).content.decode()

        self.assertLess(html.index("Reference time"), html.index("Valid time"))

    def test_the_lead_time_sits_with_the_valid_time(self):
        self.item(self.RUN_A + timedelta(hours=6), self.RUN_A)

        html = self.client.get(self.url).content.decode()

        lead = html.index("(+6h)")
        cell = html[html.rindex("<td", 0, lead) : lead]
        self.assertIn("2026-12-01 06:00", cell)
        self.assertNotIn("2026-12-01 00:00", cell)

    def test_the_lead_time_is_exact(self):
        for minutes in (0, 30, 90):
            self.item(self.RUN_A + timedelta(minutes=minutes), self.RUN_A)

        response = self.client.get(self.url)

        for said in ("(+0h)", "(+30min)", "(+1h30min)"):
            self.assertContains(response, said)

    def test_without_runs_valid_times_read_newest_first(self):
        older = self.item(datetime(2026, 11, 1, tzinfo=UTC))
        newer = self.item(datetime(2026, 11, 2, tzinfo=UTC))

        self.assertEqual(self.listed(), [newer, older])
