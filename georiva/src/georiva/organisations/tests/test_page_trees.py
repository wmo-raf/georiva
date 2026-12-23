"""One organisation's portal is the whole of its admin's page world.

The fixture is deliberately the hard case: a user who belongs to *both*
organisations and holds every capability Wagtail knows. Wagtail's own page
permissions would already keep an ordinary single-org member out of another
institution's tree, so a test built on one would pass without any of this code.
What is under test is the tenancy layer over that — on Kenya's host, Kenya's
pages, whoever you are elsewhere.
"""

from django.contrib.auth.models import Group, Permission
from django.test import TestCase, override_settings
from django.urls import reverse

from georiva.organisations.provisioning import org_page_group_name, provision_organisation

from .factories import PASSWORD, add_member, make_user


def make_room_for_datasets(root):
    """Free the one place a datasets page may take under ``root``.

    A home page holds one datasets page and nothing else, so this is what makes
    ``root`` a destination Wagtail's own page rules would accept: a refusal is
    then the organisation's and not the page type's.
    """
    root.get_children().get(slug="datasets").delete()
    root.refresh_from_db()


def add_child_page(parent, title, slug):
    from georiva.pages.home.models import HomePage

    page = HomePage(title=title, slug=slug, hero_heading=title)
    parent.add_child(instance=page)
    return page


@override_settings(GEORIVA_BASE_DOMAIN="georiva.test", ALLOWED_HOSTS=["*"])
class PageTreeScopingTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        cls.kenya = provision_organisation(name="Kenya Met", slug="kenya")
        cls.uganda = provision_organisation(name="Uganda Met", slug="uganda")
        cls.kenya_root = cls.kenya.site.root_page
        cls.uganda_root = cls.uganda.site.root_page
        cls.kenya_page = add_child_page(cls.kenya_root, "Kenya Bulletin", "bulletin")
        cls.uganda_page = add_child_page(cls.uganda_root, "Uganda Bulletin", "bulletin")

    def setUp(self):
        self.user = make_user("amina")
        # A regional-centre user: a member of both institutions, with every
        # capability. Only the host may separate the two.
        add_member(self.user, self.kenya)
        add_member(self.user, self.uganda)
        everything = Group.objects.create(name="everything")
        everything.permissions.add(*Permission.objects.all())
        self.user.groups.add(everything)
        # Provisioning gives each organisation a group holding page permissions
        # over its own root; belonging to both is what makes this user able to
        # author in either tree, and therefore worth scoping by host.
        for slug in ("kenya", "uganda"):
            self.user.groups.add(Group.objects.get(name=org_page_group_name(slug)))
        self.client.login(username="amina", password=PASSWORD)
        self.client.defaults["HTTP_HOST"] = "kenya.georiva.test"

    # -- the explorer ------------------------------------------------------

    def test_the_explorer_at_the_tree_root_lists_only_this_organisations_root(self):
        response = self.client.get(reverse("wagtailadmin_explore_root"))
        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "Kenya Met")
        self.assertNotContains(response, "Uganda Met")

    def test_the_explorer_shows_this_organisations_children(self):
        response = self.client.get(reverse("wagtailadmin_explore", args=[self.kenya_root.pk]))
        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "Kenya Bulletin")

    def test_exploring_another_organisations_root_is_not_found(self):
        url = reverse("wagtailadmin_explore", args=[self.uganda_root.pk])
        self.assertEqual(self.client.get(url).status_code, 404)

    def test_the_admin_api_lists_only_this_organisations_pages(self):
        response = self.client.get("/admin/api/main/pages/", {"child_of": self.kenya_root.pk})
        self.assertEqual(response.status_code, 200)
        self.assertNotIn(b"Uganda", response.content)

    # -- single-page views -------------------------------------------------

    def test_editing_another_organisations_page_is_not_found(self):
        url = reverse("wagtailadmin_pages:edit", args=[self.uganda_page.pk])
        self.assertEqual(self.client.get(url).status_code, 404)

    def test_deleting_another_organisations_page_is_not_found(self):
        from wagtail.models import Page

        url = reverse("wagtailadmin_pages:delete", args=[self.uganda_page.pk])
        self.assertEqual(self.client.post(url).status_code, 404)
        self.assertTrue(Page.objects.filter(pk=self.uganda_page.pk).exists())

    def test_adding_a_child_under_another_organisations_page_is_not_found(self):
        url = reverse("wagtailadmin_pages:add_subpage", args=[self.uganda_root.pk])
        self.assertEqual(self.client.get(url).status_code, 404)

    def test_moving_another_organisations_page_is_not_found(self):
        url = reverse("wagtailadmin_pages:move", args=[self.uganda_page.pk])
        self.assertEqual(self.client.get(url).status_code, 404)

    def test_this_organisations_own_pages_are_still_editable(self):
        """The mirror: scoping that 404s everything would pass every test above."""
        url = reverse("wagtailadmin_pages:edit", args=[self.kenya_page.pk])
        self.assertEqual(self.client.get(url).status_code, 200)

    def test_the_page_history_of_another_organisations_page_is_not_found(self):
        url = reverse("wagtailadmin_pages:history", args=[self.uganda_page.pk])
        self.assertEqual(self.client.get(url).status_code, 404)

    # -- the tree root -----------------------------------------------------

    def test_adding_a_page_under_the_tree_root_is_not_found(self):
        """The root belongs to no organisation, so nothing may be authored there."""
        from wagtail.models import Page

        root = Page.get_first_root_node()
        url = reverse("wagtailadmin_pages:add_subpage", args=[root.pk])
        self.assertEqual(self.client.get(url).status_code, 404)

    def test_the_explorer_may_still_list_the_tree_root(self):
        """The mirror: listing the root is where a superuser's explorer starts."""
        from wagtail.models import Page

        root = Page.get_first_root_node()
        response = self.client.get(reverse("wagtailadmin_explore", args=[root.pk]))
        self.assertEqual(response.status_code, 200)
        self.assertNotContains(response, "Uganda Met")

    # -- bulk actions ------------------------------------------------------

    def test_a_bulk_action_on_another_organisations_page_is_not_found(self):
        """Bulk actions name their pages in the query string, not the path."""
        url = reverse("wagtail_bulk_action", args=["wagtailcore", "page", "delete"]) + f"?id={self.uganda_page.pk}"
        self.assertEqual(self.client.get(url).status_code, 404)

    def test_a_bulk_action_on_this_organisations_page_still_works(self):
        url = reverse("wagtail_bulk_action", args=["wagtailcore", "page", "delete"]) + f"?id={self.kenya_page.pk}"
        self.assertEqual(self.client.get(url).status_code, 200)

    def test_everything_in_the_listing_means_this_organisations_pages(self):
        """``id=all`` is every page of this organisation's that the search finds."""
        from wagtail.models import Page

        bulk_delete = reverse("wagtail_bulk_action", args=["wagtailcore", "page", "delete"])
        for query in ("id=all", "id=all&q=Bulletin"):
            with self.subTest(query=query):
                response = self.client.get(f"{bulk_delete}?{query}")
                self.assertContains(response, "Kenya Bulletin")
                self.assertNotContains(response, "Uganda")
        self.client.post(f"{bulk_delete}?id=all&q=Bulletin")
        self.assertFalse(Page.objects.filter(pk=self.kenya_page.pk).exists())
        self.assertTrue(Page.objects.filter(pk=self.uganda_page.pk).exists())

    def test_everything_in_a_filtered_page_listing_is_refused(self):
        """A page action applies the search and the parent page, and is refused under any other filter."""
        from wagtail.models import Page

        bulk_delete = reverse("wagtail_bulk_action", args=["wagtailcore", "page", "delete"])
        in_this_tree = f"id=all&childOf={self.kenya_root.pk}"
        for query in (
            "id=all&q=Bulletin&content_type=datasets.datasetspage",
            f"{in_this_tree}&content_type=1",
            f"{in_this_tree}&content_type=1&content_type=",
            f"{in_this_tree}&has_child_pages=true",
            f"{in_this_tree}&latest_revision_created_at_from=2026-01-01",
        ):
            with self.subTest(query=query):
                self.assertEqual(self.client.get(f"{bulk_delete}?{query}").status_code, 302)
                self.assertEqual(self.client.post(f"{bulk_delete}?{query}").status_code, 302)
                self.assertTrue(Page.objects.filter(pk=self.kenya_page.pk).exists())

    def test_everything_in_a_paged_ordered_or_unfiltered_page_listing_is_accepted(self):
        """What the listing sends beside ``id=all``: its own address's parameters, blank filters among them."""
        bulk_delete = reverse("wagtail_bulk_action", args=["wagtailcore", "page", "delete"])
        in_this_tree = f"id=all&childOf={self.kenya_root.pk}&next=/admin/pages/"
        for query in (in_this_tree, f"{in_this_tree}&p=2&ordering=-title&q=Bulletin&content_type=&has_child_pages="):
            with self.subTest(query=query):
                response = self.client.get(f"{bulk_delete}?{query}")
                self.assertContains(response, "Kenya Bulletin")

    def test_everything_under_another_organisations_page_is_not_found(self):
        from wagtail.models import Page

        url = (
            reverse("wagtail_bulk_action", args=["wagtailcore", "page", "delete"])
            + f"?id=all&childOf={self.uganda_root.pk}"
        )
        self.assertEqual(self.client.get(url).status_code, 404)
        self.assertEqual(self.client.post(url).status_code, 404)
        self.assertTrue(Page.objects.filter(pk=self.uganda_page.pk).exists())

    # -- destinations ------------------------------------------------------

    def assert_uganda_gained_nothing(self):
        self.uganda_root.refresh_from_db()
        self.assertEqual(list(self.uganda_root.get_descendants().values_list("title", flat=True)), ["Uganda Bulletin"])
        self.kenya_page.refresh_from_db()
        self.assertTrue(self.kenya_page.is_child_of(self.kenya_root))

    def make_movable(self):
        """A page Wagtail's own page rules accept under either root, so the organisation decides."""
        make_room_for_datasets(self.uganda_root)
        return self.kenya_root.get_children().get(slug="datasets")

    def test_bulk_move_does_not_offer_or_accept_another_organisations_page(self):
        page = self.make_movable()
        url = reverse("wagtail_bulk_action", args=["wagtailcore", "page", "move"]) + f"?id={page.pk}"
        self.assertEqual(self.client.get(url).status_code, 200)
        self.client.post(url, {"chooser": self.uganda_root.pk})
        page.refresh_from_db()
        self.assertTrue(page.is_child_of(self.kenya_root))
        self.assert_uganda_gained_nothing()

    def test_copying_into_another_organisations_tree_is_not_found(self):
        page = self.make_movable()
        url = reverse("wagtailadmin_pages:copy", args=[page.pk])
        data = {"new_title": "Copied", "new_slug": "copied"}
        # The id names the same page however it is spaced.
        for parent in (f"{self.uganda_root.pk}", f" {self.uganda_root.pk} "):
            with self.subTest(parent=parent):
                self.assertEqual(self.client.post(url, {**data, "new_parent_page": parent}).status_code, 404)
                self.assert_uganda_gained_nothing()

    def test_copying_within_the_tree_still_works(self):
        page = self.make_movable()
        url = reverse("wagtailadmin_pages:copy", args=[page.pk])
        self.client.post(url, {"new_title": "Copied", "new_slug": "copied", "new_parent_page": self.kenya_page.pk})
        self.kenya_page.refresh_from_db()
        self.assertTrue(self.kenya_page.get_children().filter(title="Copied").exists())

    def test_moving_into_another_organisations_tree_reaches_no_confirmation(self):
        page = self.make_movable()
        url = reverse("wagtailadmin_pages:move", args=[page.pk])
        response = self.client.post(url, {"new_parent_page": self.uganda_root.pk}, follow=True)
        self.assertEqual(response.status_code, 404)

    # -- pages named some other way ----------------------------------------

    def test_comparing_another_organisations_revisions_is_not_found(self):
        """A page route that takes its id by position."""
        self.uganda_page.save_revision()
        url = reverse("wagtailadmin_pages:revisions_compare", args=[self.uganda_page.pk, "earliest", "latest"])
        self.assertEqual(self.client.get(url).status_code, 404)

    def test_comparing_this_organisations_revisions_still_works(self):
        self.kenya_page.save_revision()
        url = reverse("wagtailadmin_pages:revisions_compare", args=[self.kenya_page.pk, "earliest", "latest"])
        self.assertEqual(self.client.get(url).status_code, 200)

    def test_removing_the_workflow_of_another_organisations_page_is_not_found(self):
        from wagtail.models import Workflow, WorkflowPage

        WorkflowPage.objects.create(workflow=Workflow.objects.create(name="Review"), page=self.uganda_page)
        url = reverse("wagtailadmin_workflows:remove", args=[self.uganda_page.pk])
        self.assertEqual(self.client.post(url).status_code, 404)
        self.assertTrue(WorkflowPage.objects.filter(page=self.uganda_page).exists())

    def test_the_page_chooser_resolves_only_this_organisations_pages(self):
        url = reverse("wagtailadmin_choose_page_chosen_multiple")
        self.assertContains(self.client.get(url, {"id": self.kenya_page.pk}), "Kenya Bulletin")
        self.assertEqual(self.client.get(url, {"id": self.uganda_page.pk}).status_code, 404)

    def test_an_editing_session_on_another_organisations_page_is_not_found(self):
        def ping(page):
            return self.client.post(
                reverse("wagtailadmin_editing_sessions:ping", args=["wagtailcore", "page", page.pk, 0])
            )

        self.assertEqual(ping(self.kenya_page).status_code, 200)
        self.assertEqual(ping(self.uganda_page).status_code, 404)

    def test_pages_of_a_type_are_this_organisations(self):
        for name in ("type_use", "type_use_results"):
            with self.subTest(view=name):
                response = self.client.get(reverse(f"wagtailadmin_pages:{name}", args=["home", "homepage"]))
                self.assertContains(response, "Kenya Bulletin")
                self.assertNotContains(response, "Uganda")

    def test_pages_of_something_that_is_no_page_type_are_not_found(self):
        for args in (["home", "nosuchmodel"], ["georivacore", "catalog"]):
            with self.subTest(args=args):
                self.assertEqual(self.client.get(reverse("wagtailadmin_pages:type_use", args=args)).status_code, 404)

    def test_previewing_a_new_page_of_something_that_is_no_page_type_is_not_found(self):
        """Wagtail builds whatever model the path names, and fails on one that is no page."""
        url = reverse("wagtailadmin_pages:preview_on_add", args=["georivacore", "item", self.kenya_page.pk])
        self.assertEqual(self.client.get(url).status_code, 404)

    def test_previewing_a_new_page_still_works(self):
        url = reverse("wagtailadmin_pages:preview_on_add", args=["datasets", "datasetsindexpage", self.kenya_page.pk])
        self.assertEqual(self.client.get(url).status_code, 200)

    def test_the_pages_using_a_workflow_are_this_organisations(self):
        from wagtail.models import Workflow, WorkflowPage

        workflow = Workflow.objects.create(name="Review")
        for page in (self.kenya_page, self.uganda_page):
            WorkflowPage.objects.create(workflow=workflow, page=page)
        for name in ("usage", "usage_results"):
            with self.subTest(view=name):
                response = self.client.get(reverse(f"wagtailadmin_workflows:{name}", args=[workflow.pk]))
                self.assertContains(response, "Kenya Bulletin")
                self.assertNotContains(response, "Uganda")

    # -- search and choosers -----------------------------------------------

    def test_page_search_does_not_reach_across_organisations(self):
        response = self.client.get(reverse("wagtailadmin_pages:search"), {"q": "Bulletin"})
        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "Kenya Bulletin")
        self.assertNotContains(response, "Uganda Bulletin")

    def test_the_page_chooser_offers_only_this_organisations_pages(self):
        response = self.client.get(reverse("wagtailadmin_choose_page"))
        self.assertEqual(response.status_code, 200)
        self.assertNotContains(response, "Uganda Bulletin")

    def test_the_page_chooser_cannot_browse_into_another_organisations_tree(self):
        url = reverse("wagtailadmin_choose_page_child", args=[self.uganda_root.pk])
        self.assertEqual(self.client.get(url).status_code, 404)

    # -- the other host ----------------------------------------------------

    def test_the_same_user_sees_the_other_tree_on_the_other_host(self):
        """Host-scoped, not user-scoped: this is what the org-hopper is for."""
        self.client.defaults["HTTP_HOST"] = "uganda.georiva.test"
        response = self.client.get(reverse("wagtailadmin_explore", args=[self.uganda_root.pk]))
        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "Uganda Bulletin")
        self.assertNotContains(response, "Kenya Bulletin")


class InstanceAdminPageTreeScopingTests(PageTreeScopingTests):
    """The same for the instance admin, who is held to the host's tree by the host alone."""

    def setUp(self):
        super().setUp()
        self.user.is_superuser = True
        self.user.save()


@override_settings(GEORIVA_BASE_DOMAIN="georiva.test", ALLOWED_HOSTS=["*"])
class AdminPagesApiTests(TestCase):
    """The admin's own pages API, which the sidebar and the editor call."""

    LIST = "/admin/api/main/pages/"

    @classmethod
    def setUpTestData(cls):
        cls.kenya = provision_organisation(name="Kenya Met", slug="kenya")
        cls.uganda = provision_organisation(name="Uganda Met", slug="uganda")
        cls.kenya_root = cls.kenya.site.root_page
        cls.uganda_root = cls.uganda.site.root_page
        cls.kenya_page = add_child_page(cls.kenya_root, "Kenya Bulletin", "bulletin")
        cls.uganda_page = add_child_page(cls.uganda_root, "Uganda Bulletin", "bulletin")
        make_room_for_datasets(cls.uganda_root)
        cls.kenya_datasets = cls.kenya_root.get_children().get(slug="datasets")
        make_user("root", superuser=True)

    def setUp(self):
        self.client.login(username="root", password=PASSWORD)
        self.client.defaults["HTTP_HOST"] = "kenya.georiva.test"

    def act(self, page, action, **data):
        return self.client.post(f"{self.LIST}{page.pk}/action/{action}/", data, content_type="application/json")

    def outside_kenya(self):
        """Every page that is not Kenya's: what an action on Kenya's host must leave alone."""
        from wagtail.models import Page

        others = Page.objects.not_descendant_of(self.kenya_root, inclusive=True)
        return list(others.values_list("path", "title", "live"))

    def test_the_whole_listing_is_this_organisations(self):
        for query in ({}, {"child_of": "root"}, {"descendant_of": "root"}, {"child_of": 1, "for_explorer": 1}):
            with self.subTest(query=query):
                response = self.client.get(self.LIST, query)
                self.assertContains(response, "Kenya")
                self.assertNotContains(response, "Uganda")

    def test_another_organisations_page_is_not_a_parent_to_list_under(self):
        for name in ("child_of", "descendant_of", "ancestor_of"):
            with self.subTest(filter=name):
                response = self.client.get(self.LIST, {name: self.uganda_root.pk})
                self.assertNotContains(response, "Uganda", status_code=400)

    def test_another_organisations_page_is_not_found(self):
        self.assertEqual(self.client.get(f"{self.LIST}{self.uganda_page.pk}/").status_code, 404)
        self.assertEqual(self.client.get(f"{self.LIST}{self.kenya_page.pk}/").status_code, 200)

    def test_no_action_reaches_another_organisations_page(self):
        before = self.outside_kenya()
        for action in ("unpublish", "publish", "copy", "create_alias", "move", "delete"):
            with self.subTest(action=action):
                response = self.act(self.uganda_page, action, destination_page_id=self.kenya_root.pk)
                self.assertEqual(response.status_code, 404)
                self.assertEqual(self.outside_kenya(), before)

    def test_no_action_puts_a_page_in_another_organisations_tree(self):
        before = self.outside_kenya()
        for action in ("copy", "create_alias", "move"):
            for position in (None, "last-child", "left"):
                with self.subTest(action=action, position=position):
                    data = {"position": position} if position else {}
                    response = self.act(
                        self.kenya_datasets, action, destination_page_id=self.uganda_root.pk, slug="new", **data
                    )
                    self.assertEqual(response.status_code, 404)
                    self.assertEqual(self.outside_kenya(), before)

    def test_no_action_puts_a_page_beside_the_organisations_root(self):
        """A page of an organisation's is under its root."""
        before = self.outside_kenya()
        for page, action, data in (
            (self.kenya_page, "move", {"destination_page_id": self.kenya_root.pk, "position": "left"}),
            (self.kenya_page, "move", {"destination_page_id": self.kenya_root.pk}),
            (self.kenya_root, "copy", {}),
            (self.kenya_root, "create_alias", {}),
        ):
            with self.subTest(action=action, data=data):
                self.assertEqual(self.act(page, action, **data).status_code, 404)
                self.assertEqual(self.outside_kenya(), before)

    def translate(self, page, parent):
        """A French version of ``page``, placed under ``parent``."""
        from wagtail.models import Locale

        french, _ = Locale.objects.get_or_create(language_code="fr")
        version = add_child_page(parent, f"{page.title} (fr)", f"{page.slug}-fr")
        version.translation_key, version.locale = page.translation_key, french
        version.save()
        return version

    def test_a_translation_that_would_need_the_root_translated_is_not_found(self):
        """A translation is under the organisation's root, as every page of its is."""
        from wagtail.models import Locale

        Locale.objects.create(language_code="fr")
        below = add_child_page(self.kenya_page, "Kenya Annex", "annex")
        before = self.outside_kenya()
        for page in (self.kenya_page, below, self.kenya_root):
            for alias in (True, False):
                with self.subTest(page=page.title, alias=alias):
                    response = self.act(page, "copy_for_translation", locale="fr", copy_parents=True, alias=alias)
                    self.assertEqual(response.status_code, 404)
                    self.assertEqual(self.outside_kenya(), before)

    def test_a_translation_under_a_parent_translated_outside_the_tree_is_not_found(self):
        from wagtail.models import Page

        self.translate(self.kenya_root, Page.get_first_root_node())
        before = self.outside_kenya()
        for copy_parents in (True, False):
            with self.subTest(copy_parents=copy_parents):
                response = self.act(self.kenya_page, "copy_for_translation", locale="fr", copy_parents=copy_parents)
                self.assertEqual(response.status_code, 404)
                self.assertEqual(self.outside_kenya(), before)

    def test_a_translation_within_the_tree_still_works(self):
        in_french = self.translate(self.kenya_page, self.kenya_root)
        annex = add_child_page(self.kenya_page, "Kenya Annex", "annex")
        table = add_child_page(annex, "Kenya Table", "table")
        before = self.outside_kenya()

        response = self.act(table, "copy_for_translation", locale="fr", copy_parents=True)

        self.assertEqual(response.status_code, 201)
        in_french.refresh_from_db()
        self.assertEqual(
            list(in_french.get_descendants().values_list("title", flat=True)), ["Kenya Annex", "Kenya Table"]
        )
        self.assertEqual(self.outside_kenya(), before)

    def test_a_translation_whose_parent_or_language_is_missing_is_answered_by_wagtail(self):
        from wagtail.models import Locale

        Locale.objects.create(language_code="fr")
        self.assertEqual(self.act(self.kenya_page, "copy_for_translation", locale="fr").status_code, 400)
        self.assertEqual(self.act(self.kenya_page, "copy_for_translation", locale="xx").status_code, 404)

    def test_actions_within_the_tree_still_work(self):
        from wagtail.models import Page

        response = self.act(self.kenya_datasets, "copy", destination_page_id=self.kenya_page.pk, title="Copied")
        self.assertEqual(response.status_code, 201)
        copied = Page.objects.get(title="Copied")
        self.assertTrue(copied.is_child_of(self.kenya_page))
        response = self.act(self.kenya_datasets, "move", destination_page_id=self.kenya_page.pk, position="left")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(self.act(copied, "unpublish").status_code, 200)
        self.assertEqual(self.act(copied, "delete").status_code, 204)

    def test_an_incomplete_action_says_what_is_missing(self):
        self.assertEqual(self.act(self.kenya_page, "move").status_code, 400)
