"""A subject's full history, paged by cursor (ADR 0030).

The panel on a subject's page shows its latest events and, when it has more,
links to a page beside it. That page asks every event table for the next events
before (or after) the last one shown, so a page costs the same however deep it
is and an event arriving meanwhile shifts nothing. Events at the same instant
are still each shown once.
"""

from datetime import UTC, datetime, timedelta

from django.contrib.auth import get_user_model
from django.test import RequestFactory, TestCase
from django.urls import reverse

from georiva.core.models import ProductPublished
from georiva.events.history import build_history, history_page_of
from georiva.events.recording import record
from georiva.events.testing import event_context
from georiva.ingestion.models import RunIngestion, RunIngestionClosed
from georiva.organisations.testing import dial_org, make_org_tree, make_organisation, org_host

User = get_user_model()

T0 = datetime(2026, 11, 1, tzinfo=UTC)


class _Fixture(TestCase):
    def setUp(self):
        self.organisation = make_organisation()
        self.collection = make_org_tree(self.organisation)["collection"]
        self.request = RequestFactory().get("/", HTTP_HOST=org_host())
        self.request.user = User.objects.create_superuser("hist", "h@x.com", "pw")
        # What OrganisationMiddleware sets from the host.
        self.request.active_org = self.organisation

    def published(self, minutes, **fields):
        with event_context(organisation_id=self.organisation.pk):
            event = record(
                ProductPublished,
                collection=self.collection,
                collection_slug=self.collection.slug,
                catalog_slug=self.collection.catalog.slug,
                visibility="public",
                item_count=1,
                occurred_at=T0 + timedelta(minutes=minutes),
            )
        return event

    def sources(self):
        return [
            (ProductPublished, {"collection": self.collection}),
            (RunIngestionClosed, {"run__collection": self.collection}),
        ]

    def page(self, **kwargs):
        return history_page_of(self.request, self.sources(), **kwargs)


class PagingTests(_Fixture):
    def test_the_first_page_is_the_newest_with_a_way_to_older(self):
        events = [self.published(m) for m in range(7)]

        page = self.page(size=3)

        self.assertEqual([row.event for row in page.rows], events[:3:-1][:3])
        self.assertIsNone(page.newer)
        self.assertIsNotNone(page.older)

    def test_older_then_newer_returns_to_the_same_rows(self):
        [self.published(m) for m in range(7)]
        first = self.page(size=3)

        second = self.page(size=3, before=first.older)
        back = self.page(size=3, after=second.newer)

        self.assertEqual([r.event for r in back.rows], [r.event for r in first.rows])
        self.assertIsNone(back.newer)

    def test_the_last_page_has_no_older(self):
        [self.published(m) for m in range(4)]
        first = self.page(size=3)

        last = self.page(size=3, before=first.older)

        self.assertEqual(len(last.rows), 1)
        self.assertIsNone(last.older)
        self.assertIsNotNone(last.newer)

    def test_events_at_one_instant_are_each_shown_once(self):
        events = {self.published(0) for _ in range(5)}

        seen, cursor = [], None
        while True:
            page = self.page(size=2, before=cursor)
            seen += [row.event for row in page.rows]
            if page.older is None:
                break
            cursor = page.older

        self.assertEqual(len(seen), 5)
        self.assertEqual(set(seen), events)

    def test_tables_merge_newest_first(self):
        self.published(0)
        run = RunIngestion.objects.create(collection=self.collection, reference_time=T0)
        with event_context(organisation_id=self.organisation.pk):
            record(
                RunIngestionClosed,
                run=run,
                collection_slug=self.collection.slug,
                catalog_slug=self.collection.catalog.slug,
                reference_time=T0,
                revision=0,
                closer=RunIngestion.Closer.MANUAL,
                occurred_at=T0 + timedelta(minutes=1),
            )
        self.published(2)

        page = self.page(size=10)

        labels = [row.type_label for row in page.rows]
        self.assertEqual(labels, ["Product published", "Run closed", "Product published"])

    def test_a_garbled_cursor_is_the_newest_page(self):
        events = [self.published(m) for m in range(2)]

        page = self.page(size=10, before="not-a-cursor")

        self.assertEqual([row.event for row in page.rows], events[::-1])


class PanelTests(_Fixture):
    def test_the_panel_links_to_all_history_only_when_there_is_more(self):
        [self.published(m) for m in range(3)]

        short = build_history(self.request, self.sources(), limit=3, all_url="/all/")
        self.published(3)
        long = build_history(self.request, self.sources(), limit=3, all_url="/all/")

        self.assertIsNone(short.all_url)
        self.assertEqual(long.all_url, "/all/")
        self.assertEqual(len(long.rows), 3)


class CollectionHistoryPageTests(_Fixture):
    def setUp(self):
        super().setUp()
        dial_org(self.client)
        self.client.force_login(self.request.user)
        self.url = reverse("collection_history", args=[self.collection.pk])

    def test_it_lists_the_collections_events_under_its_breadcrumbs(self):
        self.published(0)

        response = self.client.get(self.url)

        self.assertEqual(response.status_code, 200)
        self.assertEqual(len(response.context["page"].rows), 1)
        crumbs = response.context["breadcrumbs_items"]
        self.assertEqual(crumbs[-2]["url"], reverse("collection_items_list", args=[self.collection.pk]))
        self.assertEqual(crumbs[-1]["label"], "History")

    def test_newer_back_to_the_newest_page_drops_the_cursor(self):
        [self.published(m) for m in range(3)]
        newest = self.page(size=1)

        response = self.client.get(self.url, {"after": newest.older})

        self.assertRedirects(response, self.url, fetch_redirect_response=False)

    def test_the_items_page_links_here_once_there_are_more_than_ten(self):
        [self.published(m) for m in range(11)]

        response = self.client.get(reverse("collection_items_list", args=[self.collection.pk]))

        self.assertContains(response, self.url)
        self.assertEqual(len(response.context["history"].rows), 10)

    def test_another_organisations_collection_is_not_found(self):
        theirs = make_org_tree(make_organisation("other"))["collection"]

        response = self.client.get(reverse("collection_history", args=[theirs.pk]))

        self.assertEqual(response.status_code, 404)


class EverySubjectHasAHistoryPageTests(TestCase):
    """The other five subjects' pages each have a full history beside them."""

    def setUp(self):
        dial_org(self.client)
        self.client.force_login(User.objects.create_superuser("hist5", "h5@x.com", "pw"))
        self.collection = make_org_tree(make_organisation())["collection"]

    def assertOk(self, url):
        response = self.client.get(url)
        self.assertEqual(response.status_code, 200, url)
        self.assertEqual(response.context["breadcrumbs_items"][-1]["label"], "History")

    def test_run_ingestion(self):
        run = RunIngestion.objects.create(collection=self.collection, reference_time=T0)
        self.assertOk(reverse("run_ingestion_history", args=[run.pk]))

    def test_file_ingestion(self):
        from georiva.ingestion.models import FileIngestion

        slug = self.collection.catalog.organisation.slug
        log = FileIngestion.objects.create(bucket="incoming", file_path=f"{slug}/a.tif")
        self.assertOk(reverse("file_ingestion_history", args=[log.pk]))

    def test_derived_product_and_its_run(self):
        from georiva.processing.models import DerivationRun
        from georiva.sources.derivation_invocation import product_origin
        from georiva.sources.models import DataFeed, DerivedProduct

        feed = DataFeed.objects.create(name="Rain", catalog=self.collection.catalog)
        product = DerivedProduct.objects.create(data_feed=feed, definition_key="anomaly", recipe_type="climatology")
        run = DerivationRun.objects.create(
            recipe_type="climatology", recipe_version="1", unit_key={}, unit_hash="u", origin=product_origin(product)
        )

        self.assertOk(reverse("derived_product_history", kwargs={"product_pk": product.pk}))
        self.assertOk(reverse("derived_product_run_history", kwargs={"product_pk": product.pk, "run_pk": run.pk}))

    def test_fetch_run(self):
        from georiva.sources.models import DataFeed, FetchRun

        feed = DataFeed.objects.create(name="Rain", catalog=self.collection.catalog)
        run = FetchRun.objects.create(data_feed=feed, status=FetchRun.Status.COMPLETED)

        self.assertOk(reverse("data_feed_fetch_run_history", kwargs={"feed_pk": feed.pk, "run_pk": run.pk}))
