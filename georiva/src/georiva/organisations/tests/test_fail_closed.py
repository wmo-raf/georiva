"""Proof, rather than assertion, that the admin is closed to the wrong organisation.

Per-view tests can only cover the views somebody remembered to write a test for.
These walk the admin as it is actually registered — every URL Wagtail exposes for
an org-owned model, with another organisation's primary keys substituted in — so
a view added later without scoping fails here rather than in production.

The fixture is two complete organisations with colliding slugs. That collision is
deliberate: per-org slug uniqueness (#267) makes it legal, and it is the case
where an unscoped lookup does not merely leak but answers with the wrong
institution's data.
"""

import re

from django.apps import apps
from django.contrib.auth.models import Group, Permission
from django.contrib.contenttypes.models import ContentType
from django.db import models
from django.test import TestCase, override_settings
from django.urls import get_resolver, reverse

from georiva.core.models import Asset, Catalog, Collection, Item, Unit, Variable
from georiva.downloads.models import AccessGroup
from georiva.events.testing import event_context
from georiva.ingestion.models import (
    FileIngestion,
    FileIngestionJob,
    PushFeed,
    RunIngestion,
    UploadSession,
)
from georiva.organisations import access, ownership
from georiva.organisations.access import LOOKUP_ATTR
from georiva.organisations.models import OrganisationMembership
from georiva.organisations.provisioning import provision_organisation
from georiva.processing.models import DerivationRun, DerivedProduct
from georiva.sources.models import (
    DataFeed,
    DataFeedCollectionLink,
    FetchRun,
)
from georiva.sources.tests.support import ensure_base_datafeed_viewset

from .factories import PASSWORD, add_member, make_user
from .urlsweep import flatten_url_patterns, route_of

# The colliding slug both organisations use.
SHARED_SLUG = "forecast"

#: The models that reach no organisation the dispatcher can find, each for a
#: reason that is not "nobody got round to it". Pinned so that adding one is a
#: decision made in this file rather than a declaration nobody reviewed.
#:
#: * the ingestion pair records a *file*, keyed by its storage path, and is
#:   written before anything has decided which collection — and therefore which
#:   organisation — it belongs to. Its owner is the leading segment of that path,
#:   which is a string rather than a relation;
#: * a loader job and a derivation run are pipeline bookkeeping whose one link
#:   upward is nullable, so scoping on it would hide the runs that have not
#:   produced anything yet. They are reached only through a parent the request
#:   has already scoped;
#: * an API key belongs to a *person*, who may be a member of several
#:   institutions, and is nobody's tenant data;
#: * the assets bucket policy's state is one row for the instance, holding every
#:   organisation's denied prefixes. ``downloads.applied_policy`` narrows it.
NOT_ORM_SCOPABLE_MODELS = {
    "georivaingestion.FileIngestion",
    "georivaingestion.FileIngestionJob",
    "georivaingestion.LoaderJob",
    "georivaprocessing.DerivationRun",
    "accounts.ApiKey",
    "georivadownloads.AssetsPolicyState",
}

#: Admin URLs the listing sweep must not simply GET:
#: - failwhale is Wagtail's deliberate-500 page, where raising is the point;
#: - the SSE feed never closes, so a test client GET would hang forever. Its
#:   org filtering is covered directly in ingestion's SSE tests instead;
#: - logout ends the session, and every listing after it would be a redirect to
#:   the sign-in page, which the sweep has nothing to say about.
_SWEEP_EXEMPT_LISTINGS = frozenset(
    {
        "admin/failwhale/",
        "admin/api/ingestion/events/",
        "admin/logout/",
    }
)


#: URL ids by which one admin view serves many models: the app label, the model.
#: Such a route is dialled once per model, so its ids are not looked up by name.
_APP_LABEL_IDS = frozenset({"app_label", "app_name", "content_type_app_name"})
_MODEL_NAME_IDS = frozenset({"model_name", "content_type_model_name"})

#: What names the other organisation in a rendered page: its rows' names, and the
#: key its files are stored under, which is all a file's record has to say whose it is.
_UGANDAN = (b"Uganda Forecast", b"uganda/x/y/z.tif")


class Undeclared(models.Model):
    """A model nobody has ruled on, standing in for the one somebody forgets.

    Unmanaged and never queried — the point is what the scoping helpers do when
    handed a model that declares nothing, which they decide before touching the
    database.
    """

    class Meta:
        managed = False
        app_label = "organisations"


def build_org_page(organisation, *, name):
    """A page in the organisation's portal, named after it like everything else.

    Pages are org-owned through the Site → root-page link rather than an FK, so
    the sweeps reach them the same way they reach everything else: by putting
    this page's id into every admin URL that names a page.
    """
    from georiva.pages.home.models import HomePage

    page = HomePage(title=name, slug=SHARED_SLUG, hero_heading=name)
    organisation.site.root_page.add_child(instance=page)
    return page


def build_org_tree(organisation, *, name):
    """One organisation's whole data tree, down to an asset and a push feed."""
    catalog = Catalog.objects.create(
        organisation=organisation,
        name=name,
        slug=SHARED_SLUG,
        file_format=Catalog.FileFormat.GEOTIFF,
    )
    collection = Collection.objects.create(catalog=catalog, name=name, slug=SHARED_SLUG)
    unit, _ = Unit.objects.get_or_create(name="Celsius", symbol="C")
    variable = Variable.objects.create(
        collection=collection,
        name=name,
        slug=SHARED_SLUG,
        source_unit=unit,
        unit=unit,
        value_min=0,
        value_max=1,
    )
    item = Item.objects.create(collection=collection, time="2026-01-01T00:00:00Z")
    asset = Asset.objects.create(item=item, variable=variable, href="x.tif")
    feed = DataFeed.objects.create(name=name, catalog=catalog)
    link = DataFeedCollectionLink.objects.create(data_feed=feed, collection=collection, definition_key=SHARED_SLUG)
    product = DerivedProduct.objects.create(
        organisation=organisation,
        name=name,
        slug=SHARED_SLUG,
        graph={},
        output_catalog=catalog,
        output_variable=SHARED_SLUG,
    )
    run = FetchRun.objects.create(data_feed=feed)
    # A catalog has one feed, so the push feed fronts a catalog of its own.
    push_catalog = Catalog.objects.create(
        organisation=organisation,
        name=name,
        slug=f"{SHARED_SLUG}-push",
        file_format=Catalog.FileFormat.GEOTIFF,
    )
    push_feed = PushFeed.objects.create(
        catalog=push_catalog, name=name, valid_time_format=PushFeed.ValidTimeFormat.YYYYMMDD
    )
    session = UploadSession.objects.create(push_feed=push_feed)
    file_path = f"{organisation.slug}/x/y/z.tif"
    file_ingestion = FileIngestion.objects.create(bucket="sources", file_path=file_path)
    file_ingestion_job = FileIngestionJob.objects.create(
        content_type=ContentType.objects.get_for_model(FileIngestionJob),
        user=make_user(f"{organisation.slug}-worker"),
        bucket="sources",
        file_path=file_path,
    )
    model_run = RunIngestion.objects.create(collection=collection, reference_time="2026-01-01T00:00:00Z")
    with event_context(organisation_id=organisation.pk):
        model_run.close(RunIngestion.Closer.MANUAL)
        attempt = DerivationRun.acquire(
            engine_type=product.engine_type, digest="1", unit_key={}, unit_hash=organisation.slug.ljust(64, "0")
        ).mark_failed("x")
    # An Access group, named after the organisation like everything else, so the
    # sweeps reach the Download access page's group views.
    access_group = AccessGroup.objects.create(organisation=organisation, name=name)
    access_group.members.add(make_user(f"{organisation.slug}-group-member"))
    return {
        "catalog": catalog,
        "collection": collection,
        "access_group": access_group,
        "variable": variable,
        "item": item,
        "asset": asset,
        "feed": feed,
        "link": link,
        "product": product,
        "run": run,
        "push_feed": push_feed,
        "session": session,
        "model_run": model_run,
        "attempt": attempt,
        "file_ingestion": file_ingestion,
        "file_ingestion_job": file_ingestion_job,
        "page": build_org_page(organisation, name=name),
    }


@override_settings(GEORIVA_BASE_DOMAIN="georiva.test", ALLOWED_HOSTS=["*"])
class CrossOrgAdminTests(TestCase):
    """One organisation's member, dialling their own host, chasing the other's pks."""

    @classmethod
    def setUpTestData(cls):
        # The feed listing resolves edit/delete URLs through the viewset registry,
        # which production fills per plugin child model.
        ensure_base_datafeed_viewset()
        cls.kenya = provision_organisation(name="Kenya Met", slug="kenya")
        cls.uganda = provision_organisation(name="Uganda Met", slug="uganda")
        cls.kenya_tree = build_org_tree(cls.kenya, name="Kenya Forecast")
        cls.uganda_tree = build_org_tree(cls.uganda, name="Uganda Forecast")

    def setUp(self):
        self.user = make_user("amina")
        add_member(self.user, self.kenya, role=OrganisationMembership.Role.ADMIN)
        # Everything an operator can normally do, so nothing below is refused for
        # want of a capability — leaving tenancy as the only thing under test.
        everything = Group.objects.create(name="everything")
        everything.permissions.add(*Permission.objects.all())
        self.user.groups.add(everything)
        self.client.login(username="amina", password=PASSWORD)
        self.client.defaults["HTTP_HOST"] = "kenya.georiva.test"

    # -- listings ----------------------------------------------------------

    def test_catalog_index_shows_only_this_organisations_catalogs(self):
        response = self.client.get(reverse("catalog:index"))
        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "Kenya Forecast")
        self.assertNotContains(response, "Uganda Forecast")

    def test_data_feed_listing_shows_only_this_organisations_feeds(self):
        response = self.client.get(reverse("feed_list"))
        self.assertEqual(response.status_code, 200)
        self.assertNotContains(response, "Uganda Forecast")

    def test_admin_search_does_not_reach_across_organisations(self):
        response = self.client.get(reverse("catalog:index_results"), {"q": "Forecast"})
        self.assertEqual(response.status_code, 200)
        self.assertNotContains(response, "Uganda Forecast")

    # -- choosers ----------------------------------------------------------

    def test_chooser_list_offers_only_this_organisations_catalogs(self):
        response = self.client.get(reverse("catalog_chooser:choose"))
        self.assertEqual(response.status_code, 200)
        self.assertNotContains(response, "Uganda Forecast")

    def test_chooser_pk_endpoint_refuses_another_organisations_catalog(self):
        url = reverse("catalog_chooser:chosen", args=[self.uganda_tree["catalog"].pk])
        self.assertEqual(self.client.get(url).status_code, 404)

    def test_chooser_pk_endpoint_still_serves_this_organisations_catalog(self):
        url = reverse("catalog_chooser:chosen", args=[self.kenya_tree["catalog"].pk])
        self.assertEqual(self.client.get(url).status_code, 200)

    def test_chooser_multiple_endpoint_drops_another_organisations_catalog(self):
        response = self.client.get(
            reverse("catalog_chooser:chosen_multiple"),
            {"id": [self.kenya_tree["catalog"].pk, self.uganda_tree["catalog"].pk]},
        )
        self.assertEqual(response.status_code, 200)
        self.assertNotContains(response, "Uganda Forecast")

    # -- object views ------------------------------------------------------

    def test_another_organisations_catalog_settings_are_not_found(self):
        url = reverse("catalog_settings", args=[self.uganda_tree["catalog"].pk, "describe"])
        self.assertEqual(self.client.get(url).status_code, 404)

    def test_deleting_another_organisations_catalog_is_not_found(self):
        url = reverse("catalog:delete", args=[self.uganda_tree["catalog"].pk])
        self.assertEqual(self.client.post(url).status_code, 404)
        self.assertTrue(Catalog.objects.filter(pk=self.uganda_tree["catalog"].pk).exists())

    def test_another_organisations_collection_items_are_not_found(self):
        url = reverse("collection_items_list", args=[self.uganda_tree["collection"].pk])
        self.assertEqual(self.client.get(url).status_code, 404)

    def test_another_organisations_data_feed_is_not_found(self):
        url = reverse("data_feed_detail", args=[self.uganda_tree["feed"].pk])
        self.assertEqual(self.client.get(url).status_code, 404)

    def test_another_organisations_push_feed_is_not_found(self):
        for name in ("push_feed_page", "push_feed_upload", "push_feed_senders", "push_feed_edit", "push_feed_delete"):
            with self.subTest(view=name):
                url = reverse(name, args=[self.uganda_tree["push_feed"].pk])
                self.assertEqual(self.client.get(url).status_code, 404)

    def test_another_organisations_item_preview_is_not_found(self):
        url = reverse("item_preview", args=[self.uganda_tree["item"].pk])
        self.assertEqual(self.client.get(url).status_code, 404)

    def test_the_same_views_serve_this_organisations_rows(self):
        # The mirror of every test above: scoping that 404s everything would pass
        # them all and break the admin.
        for name, args in [
            ("catalog_settings", [self.kenya_tree["catalog"].pk, "describe"]),
            ("collection_items_list", [self.kenya_tree["collection"].pk]),
            ("data_feed_detail", [self.kenya_tree["feed"].pk]),
            ("push_feed_page", [self.kenya_tree["push_feed"].pk]),
            ("push_feed_upload", [self.kenya_tree["push_feed"].pk]),
            ("push_feed_senders", [self.kenya_tree["push_feed"].pk]),
            ("item_preview", [self.kenya_tree["item"].pk]),
        ]:
            with self.subTest(view=name):
                self.assertEqual(self.client.get(reverse(name, args=args)).status_code, 200)

    # -- writes ------------------------------------------------------------

    def test_a_posted_foreign_catalog_id_moves_nothing(self):
        """A hand-crafted POST: no Settings tab takes a Collection's catalog (ADR 0059)."""
        collection = self.kenya_tree["collection"]

        self.client.post(
            reverse("collection_settings", args=[collection.pk, "describe"]),
            {"catalog": self.uganda_tree["catalog"].pk, "name": "Smuggled", "sort_order": 0},
        )

        collection.refresh_from_db()
        self.assertEqual(collection.name, "Smuggled")
        self.assertEqual(collection.catalog, self.kenya_tree["catalog"])

    # -- membership --------------------------------------------------------

    def test_a_revoked_membership_fails_closed_on_the_next_request(self):
        self.assertEqual(self.client.get(reverse("catalog:index")).status_code, 200)
        OrganisationMembership.objects.filter(user=self.user, organisation=self.kenya).delete()
        self.assertEqual(self.client.get(reverse("catalog:index")).status_code, 403)

    def test_a_member_of_another_organisation_cannot_enter_this_admin(self):
        self.client.defaults["HTTP_HOST"] = "uganda.georiva.test"
        self.assertEqual(self.client.get(reverse("catalog:index")).status_code, 403)


@override_settings(GEORIVA_BASE_DOMAIN="georiva.test", ALLOWED_HOSTS=["*"])
class AdminUrlSweepTests(TestCase):
    """Every registered admin URL taking a pk, dialled with a foreign one.

    Deliberately generated rather than listed: the point is to catch the view
    nobody thought to write a test for.
    """

    @classmethod
    def setUpTestData(cls):
        cls.kenya = provision_organisation(name="Kenya Met", slug="kenya")
        cls.uganda = provision_organisation(name="Uganda Met", slug="uganda")
        build_org_tree(cls.kenya, name="Kenya Forecast")
        cls.uganda_tree = build_org_tree(cls.uganda, name="Uganda Forecast")

    def setUp(self):
        self.make_operator()
        self.client.login(username="amina", password=PASSWORD)
        self.client.defaults["HTTP_HOST"] = "kenya.georiva.test"

    def make_operator(self):
        self.user = make_user("amina")
        add_member(self.user, self.kenya, role=OrganisationMembership.Role.ADMIN)
        everything = Group.objects.create(name="everything")
        everything.permissions.add(*Permission.objects.all())
        self.user.groups.add(everything)

    def _foreign_pks(self):
        """Uganda's primary keys, keyed by the URL id names that name them."""
        tree = self.uganda_tree
        return {
            # Before "user", "page" and the rest: the group views name it outright.
            "access_group": tree["access_group"].pk,
            # The Download access page's people: someone only the other organisation looks after.
            "user_pk": tree["access_group"].members.get().pk,
            "catalog": tree["catalog"].pk,
            "collection": tree["collection"].pk,
            "collection_pk": tree["collection"].pk,
            "item": tree["item"].pk,
            "item_pk": tree["item"].pk,
            "item_id": tree["item"].pk,
            "feed": tree["feed"].pk,
            "feed_pk": tree["feed"].pk,
            "product": tree["product"].pk,
            "product_pk": tree["product"].pk,
            "link": tree["link"].pk,
            "link_pk": tree["link"].pk,
            "run_ingestion_id": tree["model_run"].pk,
            "correlation_id": tree["attempt"].correlation_id,
            "event_id": tree["attempt"].pk,
            "file_ingestion_id": tree["file_ingestion"].pk,
            "job_id": tree["file_ingestion_job"].pk,
            # As a generic view's URL spells them: the model's name, run together.
            "fileingestionjob": tree["file_ingestion_job"].pk,
            "fileingestion": tree["file_ingestion"].pk,
            "runingestion": tree["model_run"].pk,
            "run": tree["run"].pk,
            "run_pk": tree["run"].pk,
            "session": tree["session"].pk,
            "session_id": tree["session"].pk,
            # "var" is a substring of "variable_pk"; both passes below walk this
            # dict in order, so the specific names precede the vague.
            "variable": tree["variable"].pk,
            "variable_pk": tree["variable"].pk,
            # Matches page_id, parent_page_id and page_to_move_id by substring;
            # destination_id names a page without saying so, so it is listed too.
            "page": tree["page"].pk,
            "destination_id": tree["page"].pk,
        }

    def _resolve_id(self, name, prefix, pks):
        """The foreign pk a URL id refers to, by its own name or its URL's subject.

        Both halves matter: `<int:pk>` says nothing on its own and has to be read
        from the path it sits in, while `<int:product_pk>` names its model even on
        a path about feeds.
        """
        if name in pks:
            return pks[name]
        for key, pk in pks.items():
            if key in name:
                return pk
        for key, pk in pks.items():
            if key in prefix:
                return pk
        return None

    def _foreign_admin_urls(self):
        """Every registered admin URL, with Uganda's pks in place of its ids.

        Multi-id routes included — feeds' products, links and runs all sit on
        two-id paths, and those are precisely the nested views a per-view test is
        most likely to miss.
        """
        pks = self._foreign_pks()
        urls = []
        for pattern, prefix in flatten_url_patterns(get_resolver().url_patterns):
            route = route_of(pattern.pattern)
            if not prefix.startswith("admin/"):
                continue
            names = re.findall(r"<(?:[a-z]+:)?(\w+)>", route)
            if not names or _MODEL_NAME_IDS & set(names):
                continue
            resolved = [self._resolve_id(name, prefix + route, pks) for name in names]
            if any(pk is None for pk in resolved):
                continue
            url = prefix + route
            for pk in resolved:
                url = re.sub(r"<[^>]+>", str(pk), url, count=1)
            urls.append("/" + url)
        return urls

    def _foreign_site_settings(self):
        """Uganda's site pk under every registered site setting, which is addressed by it."""
        from wagtail.contrib.settings.models import BaseSiteSetting
        from wagtail.contrib.settings.registry import registry

        return {model._meta: self.uganda.site_id for model in registry if issubclass(model, BaseSiteSetting)}

    def _model_named_urls(self):
        """Every admin route that takes its model from the path, once per model of Uganda's.

        ``(url, names_a_row)``: whether the URL carries one of Uganda's pks, in its
        path or its query string, or only asks for whatever the model has.
        """
        from wagtail.admin.views.bulk_action.registry import bulk_action_registry

        rows = {}
        for value in self.uganda_tree.values():
            rows.setdefault(type(value)._meta, value.pk)
        # A page is addressed by its own type and by the base type alike.
        rows[apps.get_model("wagtailcore", "page")._meta] = self.uganda_tree["page"].pk
        rows |= self._foreign_site_settings()

        for pattern, prefix in flatten_url_patterns(get_resolver().url_patterns):
            route = prefix + route_of(pattern.pattern)
            names = re.findall(r"<(?:[a-z]+:)?(\w+)>", route)
            if not route.startswith("admin/") or not _MODEL_NAME_IDS & set(names):
                continue
            for meta, pk in rows.items():
                known = {name: meta.app_label for name in _APP_LABEL_IDS}
                known |= {name: meta.model_name for name in _MODEL_NAME_IDS}
                actions = ["delete"]
                if "action" in names:
                    registered = bulk_action_registry.get_bulk_actions_for_model(meta.app_label, meta.model_name)
                    actions = [action.action_type for action in registered]
                for action in actions:
                    path = re.sub(
                        r"<(?:[a-z]+:)?(\w+)>",
                        lambda found, known=known | {"action": action}, pk=pk: str(known.get(found[1], pk)),
                        route,
                    )
                    in_path = bool(set(names) - _APP_LABEL_IDS - _MODEL_NAME_IDS - {"action"})
                    yield f"/{path}", in_path
                    yield f"/{path}?id={pk}", in_path or "action" in names
                    yield f"/{path}?id=all", in_path

    def assert_names_nobody_else(self, url, response):
        content = b"".join(response.streaming_content) if response.streaming else response.content
        for mark in _UGANDAN:
            self.assertNotIn(mark, content, f"{url} names another organisation's data")

    def test_no_url_that_takes_its_model_from_the_path_serves_another_organisation(self):
        checked = 0
        for url, names_a_row in self._model_named_urls():
            response = self.client.get(url)
            checked += 1
            with self.subTest(url=url):
                self.assert_names_nobody_else(url, response)
                if names_a_row:
                    self.assertIn(response.status_code, (302, 403, 404, 405))
        self.assertGreater(checked, 50, "the sweep found too few of these URLs to be meaningful")

    def test_the_sweep_reaches_the_page_admin(self):
        """Pages are the one org-owned thing with no FK, so prove they are swept."""
        page_urls = [url for url in self._foreign_admin_urls() if url.startswith("/admin/pages/")]
        self.assertGreater(len(page_urls), 5)

    def test_the_sweep_reaches_the_page_routes_written_as_regular_expressions(self):
        page = self.uganda_tree["page"].pk
        urls = self._foreign_admin_urls()
        self.assertIn(f"/admin/api/main/pages/{page}/", urls)
        self.assertIn(f"/admin/pages/{page}/revisions/compare/live...live/", urls)

    def test_the_sweep_reaches_the_access_group_views(self):
        group_urls = [url for url in self._foreign_admin_urls() if url.startswith("/admin/data-access/groups/")]
        # The group page, rename and delete; people join groups from their own page.
        self.assertGreaterEqual(len(group_urls), 3)

    def test_no_admin_url_serves_another_organisations_row(self):
        checked = 0
        for url in self._foreign_admin_urls():
            response = self.client.get(url)
            if response.status_code in (301, 302, 405):
                # A redirect or a POST-only view resolves nothing by itself.
                continue
            checked += 1
            with self.subTest(url=url):
                self.assertIn(
                    response.status_code,
                    (403, 404),
                    f"{url} answered {response.status_code} for another organisation's row",
                )
        self.assertGreater(checked, 10, "the sweep found too few admin URLs to be meaningful")

    def test_no_admin_listing_names_another_organisation(self):
        """The other half: listings take no pk, so nothing above reaches them.

        Every organisation's fixtures are named after it, so the other's name
        appearing anywhere in a rendered admin page is the leak itself.
        """
        checked = 0
        for pattern, prefix in flatten_url_patterns(get_resolver().url_patterns):
            route = route_of(pattern.pattern)
            if not prefix.startswith("admin/") or re.search(r"<[^>]+>", prefix + route):
                continue
            if prefix + route in _SWEEP_EXEMPT_LISTINGS:
                continue
            response = self.client.get("/" + prefix + route)
            if response.status_code != 200 or not response.get("Content-Type", "").startswith(
                ("text/html", "application/json")
            ):
                continue
            checked += 1
            with self.subTest(url=prefix + route):
                self.assert_names_nobody_else(f"/{prefix}{route}", response)
        self.assertGreater(checked, 5, "the sweep found too few admin listings to be meaningful")
        self.assertIn("_auth_user_id", self.client.session, "a listing signed the operator out part-way")


class InstanceAdminUrlSweepTests(AdminUrlSweepTests):
    """The same sweep for the instance admin, who holds every permission.

    The host is then all that separates the organisations, so this proves the
    tenancy of each surface and not the person's permissions on it.
    """

    def make_operator(self):
        self.user = make_user("amina", superuser=True)


class OrgOwnedLookupDeclarationTests(TestCase):
    """Every model in this codebase says where it stands on tenancy.

    This is what makes deny-by-default safe to enforce at the scoping seam: the
    helpers can refuse an undeclared model outright, because no model reaches
    production undeclared.
    """

    def _own_models(self):
        return [
            model
            for model in apps.get_models()
            if model.__module__.startswith(access.OWN_MODULE_PREFIX)
            # The undeclared stand-in below is undeclared on purpose.
            and model is not Undeclared
            # Fixture models defined in a test module are registered for the
            # length of a run but are not models this codebase ships, so they
            # are not what these assertions are about. Excluded by module rather
            # than by name because the ones that matter live in *other* apps'
            # tests: core's build-discipline fixtures declare
            # `app_label = "georivacore"`, so they land here whenever core's
            # tests and these share a process — which CI's sharding means is
            # never, and a developer running both in one command means always.
            and ".tests" not in model.__module__
        ]

    def test_every_model_declares_its_tenancy(self):
        undeclared = [model._meta.label for model in self._own_models() if not getattr(model, LOOKUP_ATTR, None)]
        self.assertEqual(
            undeclared,
            [],
            f"declare {LOOKUP_ATTR} on these: the ORM path to Organisation, or one of "
            f"SHARED_REFERENCE_DATA / ORGANISATION_SELF / NOT_ORM_SCOPABLE",
        )

    def test_declared_paths_are_real_orm_paths(self):
        checked = 0
        for model in self._own_models():
            lookup = getattr(model, LOOKUP_ATTR, None)
            if not access.is_orm_path(lookup):
                continue
            checked += 1
            with self.subTest(model=model._meta.label):
                # Raises FieldError if any segment of the declared path is wrong.
                # Reading .query is what forces that, so B018 is the point here.
                model._default_manager.filter(**{f"{lookup}__isnull": True}).query  # noqa: B018
        self.assertGreater(checked, 5)

    def test_every_model_declares_something_the_dispatcher_understands(self):
        """The assertion the vocabulary exists to make (#296).

        Declaring *something* is not enough on its own: a declaration the
        dispatcher cannot act on leaves the model exactly as unscoped as one that
        said nothing, and the sweep above would still pass. The models excused
        here are excused by name, so a new one is a decision somebody made rather
        than a default somebody fell into.
        """
        unreachable = sorted(model._meta.label for model in self._own_models() if not ownership.is_scopable(model))
        self.assertEqual(
            unreachable,
            sorted(NOT_ORM_SCOPABLE_MODELS),
            "a model here reaches no organisation. Give it an ORM path, PAGE_TREE, "
            "via_related(...) or via_content_object(...) — or, if it genuinely has no "
            "owner the dispatcher can find, declare NOT_ORM_SCOPABLE and add it to "
            "NOT_ORM_SCOPABLE_MODELS with a reason.",
        )

    def test_delegating_declarations_name_real_relations(self):
        """A ``via_related`` path is walked, not filtered, so nothing else checks it.

        Covers the declarations on Wagtail's models too: this instance speaks for
        those, and a Wagtail release that renames one of those columns has to
        fail here rather than in a report nobody drives.
        """
        checked = 0
        for model, declared in self._all_declarations():
            path = access.related_path(declared)
            if path is None:
                continue
            checked += 1
            with self.subTest(model=model._meta.label):
                # Raises ImproperlyConfigured if any step is not a relation.
                self.assertIsNotNone(ownership._related_model(model, path))
        self.assertGreater(checked, 1)

    def test_generic_declarations_name_real_fields(self):
        checked = 0
        for model, declared in self._all_declarations():
            fields = access.content_object_fields(declared)
            if fields is None:
                continue
            checked += 1
            content_type_field, object_id_field = fields
            with self.subTest(model=model._meta.label):
                self.assertIsNotNone(
                    model._meta.get_field(content_type_field).related_model,
                    f"{content_type_field} is not a content-type relation",
                )
                model._meta.get_field(object_id_field)
        self.assertGreater(checked, 1)

    def test_declarations_made_on_wagtails_behalf_name_real_models(self):
        for label in ownership.EXTERNAL_DECLARATIONS:
            with self.subTest(label=label):
                self.assertIsNotNone(apps.get_model(label))

    def _all_declarations(self):
        """Every (model, declaration) pair this instance stands behind.

        Ours and the ones :data:`EXTERNAL_DECLARATIONS` makes on behalf of models
        we did not write — checked to the same standard, because a report leaks
        the same way whoever wrote the model.
        """
        pairs = [(model, getattr(model, LOOKUP_ATTR, None)) for model in self._own_models()]
        pairs += [(apps.get_model(label), declared) for label, declared in ownership.EXTERNAL_DECLARATIONS.items()]
        return [(model, declared) for model, declared in pairs if declared]

    def test_scoping_refuses_a_model_that_declares_nothing(self):
        """The property the test above buys: silence is refused, not passed through."""
        from django.core.exceptions import ImproperlyConfigured
        from django.test import RequestFactory

        request = RequestFactory().get("/admin/")
        request.active_org = self.kenya

        with self.assertRaises(ImproperlyConfigured):
            ownership.scope_rows(request, Undeclared.objects.all())
        with self.assertRaises(ImproperlyConfigured):
            ownership.belongs_to_active_org(request, Undeclared())

    @classmethod
    def setUpTestData(cls):
        cls.kenya = provision_organisation(name="Kenya Met", slug="kenya")


class NoUnscopedObjectLookupTests(TestCase):
    """The static half: org-owned apps do not resolve rows by bare pk.

    A grep, because the dynamic sweep above can only reach views that are
    registered and reachable — a helper resolving an object for a POST body is
    not, and this catches it at the source.
    """

    APPS = [
        "core",
        "sources",
        "ingestion",
        "visualization",
        "analysis",
        # The public plane resolves the same rows from the same slugs, and its
        # callers are anonymous — it earns the rule rather than being exempt
        # from it (#271).
        "stac",
        "edr",
        "pages",
    ]

    def test_org_owned_apps_do_not_call_get_object_or_404(self):
        import pathlib

        root = pathlib.Path(__file__).resolve().parents[2]
        offenders = []
        for app in self.APPS:
            for path in (root / app).rglob("*.py"):
                if "test" in path.name or "/tests/" in str(path) or "migrations" in path.parts:
                    continue
                text = path.read_text()
                # The two sanctioned helpers are named so that neither contains
                # this substring: get_org_object_or_404 and
                # get_via_scoped_parent_or_404.
                if re.search(r"\bget_object_or_404\b", text):
                    offenders.append(str(path.relative_to(root)))
        self.assertEqual(
            offenders,
            [],
            "these resolve rows without an organisation; use organisations.access.get_org_object_or_404 instead",
        )
