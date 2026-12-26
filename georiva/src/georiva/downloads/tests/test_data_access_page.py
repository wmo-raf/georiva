"""The Download access page's Datasets tab, over HTTP (ADR 0057 §9).

What an org admin, a member and another organisation's admin observe: the page,
the tree's lazy children and search, a node's detail, and setting Download
access on one node or several, behind a confirmation before anything becomes
Restricted. The effective setting a node shows is compared with what the
resolver says, never recomputed here.
"""

import re
from datetime import timedelta
from unittest.mock import patch

from django.core.exceptions import ValidationError
from django.db import connection
from django.test import TestCase, override_settings
from django.test.utils import CaptureQueriesContext
from django.urls import reverse
from django.utils import timezone

from georiva.core.models import Collection, DownloadAccess, Variable
from georiva.downloads.access import effective_download_access
from georiva.downloads.bucket_policy import policy_document, restricted_prefixes
from georiva.downloads.models import DownloadGrant
from georiva.harvest.models import HarvestFeed, UpstreamShape, VariableMapping
from georiva.organisations.models import OrganisationMembership
from georiva.organisations.provisioning import provision_organisation
from georiva.organisations.tests.factories import PASSWORD, add_member, make_user

from .test_gate import build_asset, build_catalog, build_collection

OPEN = DownloadAccess.OPEN
RESTRICTED = DownloadAccess.RESTRICTED
ADMIN = OrganisationMembership.Role.ADMIN


@override_settings(GEORIVA_BASE_DOMAIN="georiva.test", ALLOWED_HOSTS=["*"])
class DataAccessTestCase(TestCase):
    """Kenya runs a "Models" catalog with two collections; Uganda runs its own."""

    @classmethod
    def setUpTestData(cls):
        cls.kenya = provision_organisation(name="Kenya Met", slug="kenya")
        cls.uganda = provision_organisation(name="Uganda Met", slug="uganda")

        cls.models = build_catalog(cls.kenya, "models")
        cls.models.name = "Models"
        cls.models.save()
        cls.licensed = build_collection(cls.models, "licensed", access=RESTRICTED)
        cls.rainfall = build_asset(cls.licensed, "rainfall").variable
        cls.open_data = build_collection(cls.models, "open-data")
        cls.temperature = build_asset(cls.open_data, "temperature").variable
        build_asset(cls.open_data, "humidity")

        cls.uganda_catalog = build_catalog(cls.uganda, "uganda-forecast")
        cls.uganda_collection = build_collection(cls.uganda_catalog, "uganda-rain")

        cls.admin = make_user("kenya-admin")
        add_member(cls.admin, cls.kenya, role=ADMIN)
        cls.member = make_user("kenya-member")
        add_member(cls.member, cls.kenya)
        cls.uganda_admin = make_user("uganda-admin")
        add_member(cls.uganda_admin, cls.uganda, role=ADMIN)

    def setUp(self):
        self.client.defaults["HTTP_HOST"] = "kenya.georiva.test"

    def login(self, user):
        self.client.login(username=user.username, password=PASSWORD)


class DataAccessPageTests(DataAccessTestCase):
    def test_an_admin_sees_the_datasets_tab_with_controls(self):
        self.login(self.admin)

        response = self.client.get(reverse("data_access"))

        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "Datasets")
        self.assertTrue(response.context["can_change"])
        self.assertContains(response, "Select several")
        self.assertContains(response, "Click a dataset on the left")

    def test_the_datasets_tree_is_the_shared_tree(self):
        # Its look, opening and closing, keyboard and filter box are the Catalogs index's too (ADR 0059 §2).
        self.login(self.admin)

        response = self.client.get(reverse("data_access"))

        self.assertContains(response, "core/css/tree.css")
        self.assertContains(response, "core/js/tree.js")
        self.assertContains(response, '<ul class="gr-tree" id="gr-access-tree" role="tree"')
        self.assertContains(response, 'data-gr-tree-filter="gr-access-tree"')
        self.assertContains(response, "Nothing matches.")

    def test_a_member_sees_the_page_read_only(self):
        self.login(self.member)

        response = self.client.get(reverse("data_access"))

        self.assertEqual(response.status_code, 200)
        self.assertFalse(response.context["can_change"])
        self.assertNotContains(response, "Select several")
        self.assertContains(response, "Click a dataset on the left")

    def test_another_organisations_admin_cannot_open_it(self):
        self.login(self.uganda_admin)

        response = self.client.get(reverse("data_access"))

        self.assertEqual(response.status_code, 403)


def refs(response):
    return [node["ref"] for node in response.json()["nodes"]]


class DatasetsTreeTests(DataAccessTestCase):
    def setUp(self):
        super().setUp()
        self.login(self.member)

    def test_the_tree_starts_at_this_organisations_catalogs(self):
        response = self.client.get(reverse("data_access_nodes"))

        self.assertEqual(refs(response), [f"catalog:{self.models.pk}"])

    def test_expanding_a_catalog_loads_its_collections(self):
        catalog = self.client.get(reverse("data_access_nodes")).json()["nodes"][0]

        response = self.client.get(catalog["children_url"])

        self.assertEqual(
            sorted(refs(response)),
            sorted([f"collection:{self.licensed.pk}", f"collection:{self.open_data.pk}"]),
        )

    def test_expanding_a_collection_loads_its_variables(self):
        response = self.client.get(reverse("data_access_collection_children", args=[self.licensed.pk]))

        self.assertEqual(refs(response), [f"variable:{self.rainfall.pk}"])
        self.assertIsNone(response.json()["nodes"][0]["children_url"])

    def test_each_node_shows_its_own_setting_and_its_effective_lock(self):
        response = self.client.get(reverse("data_access_collection_children", args=[self.licensed.pk]))
        rainfall = response.json()["nodes"][0]

        self.assertIsNone(rainfall["own"])
        self.assertEqual(rainfall["effective"], "restricted")
        self.assertTrue(rainfall["restricted"])
        self.assertEqual(rainfall["source"], f"collection:{self.licensed.pk}")

    def test_an_inherited_lock_names_the_node_it_comes_from(self):
        response = self.client.get(reverse("data_access_collection_children", args=[self.licensed.pk]))

        self.assertEqual(response.json()["nodes"][0]["source_name"], "licensed")

    def test_each_node_counts_the_live_grants_set_on_it(self):
        from datetime import timedelta

        from django.utils import timezone

        from georiva.downloads.models import AccessGroup, DownloadGrant

        partner = make_user("partner")
        group = AccessGroup.objects.create(organisation=self.kenya, name="Researchers")
        DownloadGrant.objects.create(user=partner, collection=self.licensed)
        DownloadGrant.objects.create(group=group, collection=self.licensed)
        DownloadGrant.objects.create(
            user=make_user("former"), collection=self.licensed, ends_at=timezone.now() - timedelta(days=1)
        )

        collections = self.client.get(reverse("data_access_catalog_children", args=[self.models.pk])).json()
        variables = self.client.get(reverse("data_access_collection_children", args=[self.licensed.pk])).json()

        counts = {node["ref"]: node["grants"] for node in collections["nodes"] + variables["nodes"]}
        self.assertEqual(counts[f"collection:{self.licensed.pk}"], 2)
        self.assertEqual(counts[f"collection:{self.open_data.pk}"], 0)
        # Inherited grants are counted where they are set, not again beneath.
        self.assertEqual(counts[f"variable:{self.rainfall.pk}"], 0)

    def test_search_results_carry_their_grant_count(self):
        from georiva.downloads.models import DownloadGrant

        DownloadGrant.objects.create(user=make_user("partner"), variable=self.rainfall)

        nodes = self.client.get(reverse("data_access_nodes"), {"q": "rain"}).json()["nodes"]

        self.assertEqual(nodes[0]["grants"], 1)

    def test_another_organisations_children_are_not_found(self):
        catalog = self.client.get(reverse("data_access_catalog_children", args=[self.uganda_catalog.pk]))
        collection = self.client.get(reverse("data_access_collection_children", args=[self.uganda_collection.pk]))

        self.assertEqual(catalog.status_code, 404)
        self.assertEqual(collection.status_code, 404)

    def test_search_finds_nodes_at_any_level_with_their_path(self):
        response = self.client.get(reverse("data_access_nodes"), {"q": "rain"})

        nodes = response.json()["nodes"]
        self.assertEqual([n["ref"] for n in nodes], [f"variable:{self.rainfall.pk}"])
        self.assertEqual(nodes[0]["path"], ["Models", "licensed"])

    def test_search_never_finds_another_organisations_nodes(self):
        response = self.client.get(reverse("data_access_nodes"), {"q": "uganda"})

        self.assertEqual(refs(response), [])

    def test_restricted_only_lists_what_is_effectively_restricted(self):
        response = self.client.get(reverse("data_access_nodes"), {"restricted": "1"})

        self.assertEqual(
            sorted(refs(response)),
            sorted([f"collection:{self.licensed.pk}", f"variable:{self.rainfall.pk}"]),
        )


class NodeDetailTests(DataAccessTestCase):
    def setUp(self):
        super().setUp()
        self.login(self.admin)

    def detail(self, node):
        kind = type(node).__name__.lower()
        return self.client.get(reverse(f"data_access_{kind}", args=[node.pk]))

    def test_an_inherited_setting_names_the_node_it_comes_from(self):
        response = self.detail(self.rainfall)

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.context["access"].source, effective_download_access(self.rainfall).source)
        self.assertContains(response, "Restricted — inherited from collection licensed")

    def test_an_overridden_setting_says_it_is_set_here(self):
        self.temperature.download_access = RESTRICTED
        self.temperature.save(update_fields=["download_access"])

        response = self.detail(self.temperature)

        self.assertEqual(response.context["access"].source, effective_download_access(self.temperature).source)
        self.assertContains(response, "Restricted — set here")

    def test_a_catalog_that_says_nothing_is_open_by_default(self):
        response = self.detail(self.models)

        self.assertContains(response, "Open — the default")

    def test_a_catalog_offers_only_open_or_restricted(self):
        response = self.detail(self.models)

        self.assertEqual([value for value, _ in response.context["choices"]], ["open", "restricted"])

    def test_a_collection_offers_inherit_too(self):
        response = self.detail(self.open_data)

        self.assertEqual([value for value, _ in response.context["choices"]], ["inherit", "open", "restricted"])

    def test_the_file_count_covers_everything_beneath_the_node(self):
        self.assertEqual(self.detail(self.open_data).context["file_count"], 2)
        self.assertEqual(self.detail(self.models).context["file_count"], 3)

    def test_another_organisations_node_is_not_found(self):
        self.assertEqual(self.detail(self.uganda_catalog).status_code, 404)
        self.assertEqual(self.detail(self.uganda_collection).status_code, 404)


class SettingDownloadAccessTests(DataAccessTestCase):
    def set_access(self, nodes, setting, *, confirmed=False):
        data = {"nodes": [f"{type(n).__name__.lower()}:{n.pk}" for n in nodes], "setting": setting}
        if confirmed:
            data["confirmed"] = "1"
        return self.client.post(reverse("data_access_set"), data)

    def reload(self, node):
        node.refresh_from_db()
        return node.download_access

    def test_an_admin_opens_a_node(self):
        self.login(self.admin)

        response = self.set_access([self.licensed], "open")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(self.reload(self.licensed), OPEN)

    def test_an_admin_sets_a_node_back_to_inherit(self):
        self.login(self.admin)

        self.set_access([self.licensed], "inherit", confirmed=True)

        self.assertIsNone(self.reload(self.licensed))

    def test_an_admin_sets_several_nodes_at_once(self):
        self.login(self.admin)

        response = self.set_access([self.licensed, self.temperature, self.models], "open")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(
            [self.reload(self.licensed), self.reload(self.temperature), self.reload(self.models)],
            [OPEN, OPEN, OPEN],
        )

    def test_restricting_asks_for_confirmation_and_changes_nothing(self):
        self.login(self.admin)

        response = self.set_access([self.open_data], "restricted")

        self.assertEqual(response.status_code, 409)
        self.assertIn("2 files become restricted", response.json()["confirm"])
        self.assertIn("will stop working", response.json()["confirm"])
        self.assertIn("no grants in place", response.json()["confirm"])
        self.assertIsNone(self.reload(self.open_data))

    def test_a_confirmed_restriction_is_saved(self):
        self.login(self.admin)

        response = self.set_access([self.open_data], "restricted", confirmed=True)

        self.assertEqual(response.status_code, 200)
        self.assertEqual(self.reload(self.open_data), RESTRICTED)
        self.assertTrue(effective_download_access(self.temperature).is_restricted)

    def test_restricting_several_nodes_confirms_each_ones_files(self):
        self.login(self.admin)

        response = self.set_access([self.open_data, self.models], "restricted")

        self.assertEqual(response.status_code, 409)
        confirm = response.json()["confirm"]
        self.assertIn("open-data", confirm)
        self.assertIn("Models", confirm)
        self.assertIsNone(self.reload(self.models))

    def test_inheriting_into_a_restriction_also_needs_confirmation(self):
        self.temperature.download_access = OPEN
        self.temperature.save(update_fields=["download_access"])
        self.licensed.download_access = None
        self.licensed.save(update_fields=["download_access"])
        self.models.download_access = RESTRICTED
        self.models.save(update_fields=["download_access"])
        self.login(self.admin)

        response = self.set_access([self.temperature], "inherit")

        self.assertEqual(response.status_code, 409)
        self.assertEqual(self.reload(self.temperature), OPEN)

    def test_setting_what_is_already_restricted_needs_no_confirmation(self):
        self.login(self.admin)

        response = self.set_access([self.rainfall], "restricted")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(self.reload(self.rainfall), RESTRICTED)

    def test_a_catalog_cannot_inherit(self):
        self.login(self.admin)

        response = self.set_access([self.models], "inherit")

        self.assertEqual(response.status_code, 400)

    def test_a_member_cannot_change_a_setting(self):
        self.login(self.member)

        response = self.set_access([self.licensed], "open")

        self.assertEqual(response.status_code, 403)
        self.assertEqual(self.reload(self.licensed), RESTRICTED)

    def test_the_instance_admin_can_change_a_setting(self):
        self.login(make_user("root", superuser=True))

        response = self.set_access([self.licensed], "open")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(self.reload(self.licensed), OPEN)

    def test_another_organisations_admin_cannot_change_these_nodes(self):
        self.login(self.uganda_admin)

        response = self.set_access([self.licensed], "open")

        self.assertEqual(response.status_code, 403)
        self.assertEqual(self.reload(self.licensed), RESTRICTED)

    def test_this_organisations_admin_cannot_reach_another_organisations_node(self):
        self.login(self.admin)

        response = self.set_access([self.licensed, self.uganda_collection], "open")

        self.assertEqual(response.status_code, 404)
        self.assertEqual(self.reload(self.licensed), RESTRICTED)
        self.assertIsNone(self.reload(self.uganda_collection))

    def test_a_change_goes_through_the_models_own_save(self):
        """The path every other change takes, so whatever reacts to a saved setting sees this one."""
        from django.db.models.signals import post_save

        saved = []

        def record(sender, instance, update_fields, **kwargs):
            saved.append((instance, update_fields))

        post_save.connect(record, sender=Collection)
        self.addCleanup(post_save.disconnect, record, sender=Collection)
        self.login(self.admin)

        self.set_access([self.licensed], "open")

        self.assertEqual(saved, [(self.licensed, frozenset({"download_access"}))])


class AChangeThePolicyCannotHoldTests(SettingDownloadAccessTests):
    """The assets bucket policy has room for what is restricted now and no more (ADR 0057 §6)."""

    def setUp(self):
        super().setUp()
        from georiva.downloads.bucket_policy import policy_document

        ceiling = override_settings(GEORIVA_ASSETS_POLICY_MAX_BYTES=len(policy_document(["kenya/models/licensed/"])))
        ceiling.enable()
        self.addCleanup(ceiling.disable)

    # Inherited tests that grow the policy cannot pass under this ceiling.
    test_restricting_asks_for_confirmation_and_changes_nothing = None
    test_a_confirmed_restriction_is_saved = None
    test_restricting_several_nodes_confirms_each_ones_files = None
    test_inheriting_into_a_restriction_also_needs_confirmation = None

    def assertRefusedAsTooLarge(self, response):
        self.assertEqual(response.status_code, 400)
        self.assertIn("Restrict whole collections", response.json()["error"])

    def test_a_confirmed_change_past_the_ceiling_is_a_400_naming_why(self):
        self.login(self.admin)

        response = self.set_access([self.temperature], "restricted", confirmed=True)

        self.assertRefusedAsTooLarge(response)
        self.assertIsNone(self.reload(self.temperature))

    def test_it_is_refused_before_asking_for_confirmation(self):
        self.login(self.admin)

        self.assertRefusedAsTooLarge(self.set_access([self.temperature], "restricted"))

    def test_several_nodes_that_fit_one_by_one_but_not_together_are_refused_whole(self):
        from georiva.downloads.bucket_policy import policy_document

        self.login(self.admin)
        one_more = len(policy_document(["kenya/models/licensed/", "kenya/models/open-data/temperature/"]))

        with override_settings(GEORIVA_ASSETS_POLICY_MAX_BYTES=one_more):
            response = self.set_access(
                [self.temperature, self.open_data.variables.get(slug="humidity")], "restricted", confirmed=True
            )

        self.assertRefusedAsTooLarge(response)
        self.assertIsNone(self.reload(self.temperature))


class AVectorIsGatedByItsPartsTests(DataAccessTestCase):
    """A vector's files are computed from its u and v, so restricting either gates it (ADR 0057 §1, #1083)."""

    def setUp(self):
        super().setUp()
        self.wind = build_collection(self.models, "wind")
        self.u10 = self.component("u10")
        self.v10 = self.component("v10")
        self.speed = self.vector(self.wind, "wind-speed")
        self.login(self.admin)

    def component(self, slug):
        variable = build_asset(self.wind, slug).variable
        variable.sources = [("primary", {"source_name": slug})]
        variable.save()
        return variable

    def vector(self, collection, slug):
        variable = build_asset(collection, slug).variable
        variable.transform_type = Variable.TransformType.VECTOR_MAGNITUDE
        variable.sources = [("u_component", {"source_name": "u10"}), ("v_component", {"source_name": "v10"})]
        variable.save()
        return variable

    def restrict(self, node):
        node.download_access = RESTRICTED
        node.save()

    def set_access(self, nodes, setting, **extra):
        refs = [f"{node._meta.model_name}:{node.pk}" for node in nodes]
        return self.client.post(reverse("data_access_set"), {"nodes": refs, "setting": setting, **extra})

    def shown(self, variable):
        url = reverse("data_access_collection_children", args=[self.wind.pk])
        nodes = self.client.get(url).json()["nodes"]
        return next(node for node in nodes if node["ref"] == f"variable:{variable.pk}")

    def detail(self, variable):
        return self.client.get(reverse("data_access_variable", args=[variable.pk]))

    def test_the_confirmation_counts_the_vectors_files_too(self):
        html = self.set_access([self.u10], "restricted").json()["confirm"]

        self.assertEqual(html.count('data-files="1"'), 2)
        self.assertInHTML(f'<strong data-computed-from="u10">{self.speed.name}</strong>', html)
        self.assertNotIn(f'data-ref="variable:{self.v10.pk}"', html)

    def test_a_vector_beneath_a_ticked_collection_is_counted_there_only(self):
        html = self.set_access([self.wind], "restricted").json()["confirm"]

        self.assertIn('data-files="3"', html)
        self.assertNotIn("data-computed-from", html)

    def test_restricting_a_part_of_a_vector_already_restricted_does_not_name_it(self):
        self.restrict(self.speed)

        html = self.set_access([self.u10], "restricted").json()["confirm"]

        self.assertNotIn(self.speed.name, html)

    def losing(self, response):
        """The grants the confirmation says stop letting people take a vector's files."""
        return re.findall(r'data-losing-grant="(\d+)"', response.json()["confirm"])

    def test_the_confirmation_names_who_loses_a_vector_already_restricted(self):
        self.restrict(self.speed)
        alone = DownloadGrant.objects.create(user=self.uganda_admin, variable=self.speed)
        DownloadGrant.objects.create(user=self.uganda_admin, collection=self.wind)
        DownloadGrant.objects.create(
            user=self.uganda_admin, variable=self.speed, ends_at=timezone.now() - timedelta(days=1)
        )

        for nodes in ([self.u10], [self.u10, self.speed], [self.wind]):
            with self.subTest(nodes=nodes):
                response = self.set_access(nodes, "restricted")

                self.assertEqual(self.losing(response), [str(alone.pk)])
                self.assertIn("computed from", response.json()["confirm"])

    def test_nobody_loses_a_vector_whose_u_or_v_was_restricted_already(self):
        self.restrict(self.speed)
        self.restrict(self.u10)
        DownloadGrant.objects.create(user=self.uganda_admin, variable=self.speed)

        self.assertEqual(self.losing(self.set_access([self.open_data], "restricted")), [])

    def test_the_tree_locks_the_vector_and_names_the_part(self):
        self.restrict(self.u10)

        speed = self.shown(self.speed)

        self.assertTrue(speed["restricted"])
        self.assertEqual(speed["effective"], "restricted")
        self.assertEqual(speed["restricted_by"], ["u10"])
        self.assertFalse(self.shown(self.v10)["restricted"])

    def test_restricted_only_lists_the_vector(self):
        self.restrict(self.u10)

        response = self.client.get(reverse("data_access_nodes"), {"restricted": "1", "q": "wind"})

        self.assertEqual(refs(response), [f"variable:{self.speed.pk}"])

    def test_the_pane_says_why_even_when_the_vector_is_set_open(self):
        self.restrict(self.u10)
        self.set_access([self.speed], "open")

        response = self.detail(self.speed)

        self.assertContains(response, 'data-effective="restricted"')
        self.assertContains(response, "because its u or v is restricted: u10")
        self.assertContains(response, "also needs access to: u10")

    def test_the_pane_of_a_vector_restricted_itself_says_its_parts_are_needed_too(self):
        self.restrict(self.u10)
        self.restrict(self.speed)

        response = self.detail(self.speed)

        self.assertContains(response, "Restricted — set here")
        self.assertContains(response, "also needs access to: u10")

    def test_a_vector_of_open_parts_says_nothing_of_them(self):
        response = self.detail(self.speed)

        self.assertContains(response, 'data-effective="open"')
        self.assertNotContains(response, "also needs access to")

    def test_a_store_collections_vector_is_locked_by_the_variables_its_feed_maps(self):
        # Its u and v are arrays of the store, found through the feed's mapping (ADR 0048).
        feed = HarvestFeed.objects.create(
            name="Store", catalog=self.models, upstream_url="https://x.example", upstream_shape=UpstreamShape.STORE
        )
        for key, variable in (("u10", self.v10), ("v10", self.u10)):
            VariableMapping.objects.create(feed=feed, asset_key=key, variable=variable)
        Collection.objects.filter(pk=self.wind.pk).update(harvested_by=feed)
        Variable.objects.filter(pk=self.v10.pk).update(sources=[])
        self.restrict(self.v10)

        self.assertEqual(self.shown(self.speed)["restricted_by"], ["v10"])

    def test_more_vectors_take_no_more_queries(self):
        url = reverse("data_access_nodes") + "?restricted=1"
        self.restrict(self.u10)
        self.client.get(url)
        with CaptureQueriesContext(connection) as few:
            self.client.get(url)
        for n in range(4):
            self.vector(build_collection(self.models, f"more-{n}"), "speed")
            self.vector(self.wind, f"speed-{n}")

        with CaptureQueriesContext(connection) as many:
            response = self.client.get(url)

        self.assertIn(f"variable:{self.speed.pk}", refs(response))
        self.assertEqual(len(many), len(few))


@override_settings(GEORIVA_STORAGE_BACKEND="s3")
class OpeningSeveralNodesNearTheCeilingTests(DataAccessTestCase):
    """What is saved together is measured together (#1083)."""

    def setUp(self):
        super().setUp()
        self.inside = [build_asset(self.licensed, f"radar-{n}", access=RESTRICTED).variable for n in range(4)]
        self.login(self.admin)

    def open_all(self):
        # The collection first: alone, that would list each of its variables.
        refs = [f"collection:{self.licensed.pk}", *(f"variable:{v.pk}" for v in self.inside)]
        with (
            patch("georiva.downloads.tasks.rewrite_assets_bucket_policy.delay") as rewrite,
            override_settings(GEORIVA_ASSETS_POLICY_MAX_BYTES=len(policy_document(["kenya/models/licensed/"]))),
            self.captureOnCommitCallbacks(execute=True),
        ):
            response = self.client.post(reverse("data_access_set"), {"nodes": refs, "setting": "open"})
        return response, rewrite

    def test_a_change_that_fits_as_a_whole_is_saved(self):
        response, _ = self.open_all()

        self.assertEqual(response.status_code, 200, response.content)
        self.assertEqual(response.json()["changed"], 5)
        self.assertEqual(restricted_prefixes(), [])

    def test_the_policy_is_rewritten_once(self):
        _, rewrite = self.open_all()

        rewrite.assert_called_once_with()

    def test_a_node_saved_afterwards_is_measured_again(self):
        self.open_all()

        with override_settings(GEORIVA_ASSETS_POLICY_MAX_BYTES=len(policy_document([]))):
            self.inside[0].download_access = RESTRICTED
            with self.assertRaises(ValidationError):
                self.inside[0].save()
