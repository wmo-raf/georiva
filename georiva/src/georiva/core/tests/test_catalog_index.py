"""The Catalogs index, over HTTP (ADR 0059 §2).

One tree of Catalog → Collection → Variable, rendered whole by the server. It
changes nothing itself: every row leads out to the Collection page or to a
Settings tab. What is asserted is the tree a signed-in member is sent; the
filter, opening and closing and the keyboard are the shared tree's script
(core/js/tree.js) and are not driven here.
"""

from datetime import UTC, datetime, timedelta
from urllib.parse import parse_qs, urlencode, urlsplit

from bs4 import BeautifulSoup
from django.contrib.auth import get_user_model
from django.db import connection
from django.test import TestCase
from django.test.utils import CaptureQueriesContext
from django.urls import reverse
from django.utils import timezone

from georiva.core.models import Catalog, Collection, DownloadAccess, Item, Unit, Variable
from georiva.core.testing import make_style, sign_in_member
from georiva.organisations.testing import dial_org, make_org_tree, make_organisation

User = get_user_model()

NOT_ADDED_HERE = "they come from the feed that fills the catalog"


class Row:
    """One row of the tree as it was sent: what it says, where it leads, what is beneath it."""

    def __init__(self, li):
        self.li = li
        self.node = li.find("div", class_="gr-tree-node", recursive=False)
        self.branch = li.find("ul", attrs={"role": "group"}, recursive=False)

    @property
    def kind(self):
        return self.li["data-ref"].split(":")[0]

    @property
    def ref(self):
        return self.li["data-ref"]

    @property
    def level(self):
        return int(self.li["aria-level"])

    @property
    def _name(self):
        return self.node.find(class_="gr-tree-node__name")

    @property
    def name(self):
        return self._name.get_text(strip=True)

    @property
    def href(self):
        """Where the name leads, or None when it is plain text."""
        return self._name.get("href") if self._name.name == "a" else None

    @property
    def badges(self):
        box = self.node.find(class_="gr-tree-node__badges")
        return [badge.get_text(" ", strip=True) for badge in box.find_all(class_="gr-tree-badge")]

    @property
    def badge_styles(self):
        """Each badge's style, by its text: ``{"public": "public", "mm": "plain"}``."""
        box = self.node.find(class_="gr-tree-node__badges")
        return {
            badge.get_text(" ", strip=True): next(
                c.removeprefix("gr-tree-badge--") for c in badge["class"] if c.startswith("gr-tree-badge--")
            )
            for badge in box.find_all(class_="gr-tree-badge")
        }

    @property
    def data(self):
        """What a Collection row says it holds, or None."""
        data = self.node.find(class_="gr-tree-node__data")
        return " ".join(data.get_text(" ", strip=True).split()) if data else None

    @property
    def swatch(self):
        """A Variable row's swatch: its gradient, ``"none"`` for the empty box, or None for no swatch."""
        swatch = self.node.find(class_="gr-tree-swatch")
        if swatch is None:
            return None
        return "none" if "gr-tree-swatch--none" in swatch["class"] else swatch["style"]

    @property
    def styling(self):
        """The row's way to Styling (its swatch), or None."""
        return self.node.find("a", class_="gr-tree-swatch")

    @property
    def swatch_label(self):
        """What the swatch says on hover."""
        return self.styling["data-w-tooltip-content-value"]

    @property
    def menu(self):
        """The "⋯" menu: what each entry is called and where it leads."""
        actions = self.node.find(class_="gr-tree-node__actions")
        if actions is None:
            return {}
        return {a.get_text(strip=True): a["href"] for a in actions.find_all("a")}

    @property
    def is_open(self):
        return self.li.get("aria-expanded") == "true" and not self.branch.has_attr("hidden")

    @property
    def is_closed(self):
        return self.li.get("aria-expanded") == "false" and self.branch.has_attr("hidden")

    @property
    def is_dimmed(self):
        return "gr-tree-node--dimmed" in self.node["class"]

    @property
    def is_where_the_page_opens(self):
        return self.li.has_attr("data-gr-tree-target")

    @property
    def filter_text(self):
        return self.li["data-gr-tree-text"]

    @property
    def children(self):
        if self.branch is None:
            return []
        return [Row(li) for li in self.branch.find_all("li", attrs={"role": "treeitem"}, recursive=False)]

    @property
    def note(self):
        """A line in the branch that is not a row."""
        line = self.branch.find(class_="gr-tree-note") if self.branch else None
        return line.get_text(" ", strip=True) if line else ""


class Tree:
    def __init__(self, response):
        self.soup = BeautifulSoup(response.content, "html.parser")
        self.ul = self.soup.find("ul", attrs={"role": "tree"})

    @property
    def catalogs(self):
        return [Row(li) for li in self.ul.find_all("li", attrs={"role": "treeitem"}, recursive=False)]

    @property
    def rows(self):
        return [Row(li) for li in self.ul.find_all("li", attrs={"role": "treeitem"})]

    def row(self, obj):
        ref = f"{type(obj).__name__.lower()}:{obj.pk}"
        return next(row for row in self.rows if row.ref == ref)

    def names(self):
        return [row.name for row in self.rows]


def node_of(url):
    """The node an address names (``?node=catalog:3``), or None."""
    return parse_qs(urlsplit(url).query).get("node", [None])[0]


class _Index(TestCase):
    def setUp(self):
        self.organisation = make_organisation()
        dial_org(self.client)
        self.user = User.objects.create_superuser("root-idx", "root@x.com", "pw")
        self.client.force_login(self.user)
        self.url = reverse("catalog:index")

    def catalog(self, name, slug=None, **fields):
        fields.setdefault("file_format", "grib2")
        return Catalog.objects.create(organisation=self.organisation, name=name, slug=slug or name.lower(), **fields)

    def collection(self, catalog, name, slug=None, **fields):
        return Collection.objects.create(catalog=catalog, name=name, slug=slug or name.lower(), **fields)

    def variable(self, collection, name, slug=None, symbol="mm", **fields):
        unit, _ = Unit.objects.get_or_create(symbol=symbol, defaults={"name": f"unit {symbol}"})
        return Variable.objects.create(
            collection=collection,
            name=name,
            slug=slug or name.lower(),
            source_unit=unit,
            unit=unit,
            value_min=0,
            value_max=50,
            **fields,
        )

    def tree(self, **query):
        response = self.client.get(self.url, query)
        self.assertEqual(response.status_code, 200)
        return Tree(response)


class TheWholeTreeTests(_Index):
    def test_every_catalog_collection_and_variable_is_a_row_at_its_level(self):
        models = self.catalog("Models")
        surface = self.collection(models, "Surface")
        rain = self.variable(surface, "Rain")
        wind = self.variable(surface, "Wind")
        upper = self.collection(models, "Upper")
        satellite = self.catalog("Satellite")

        tree = self.tree()

        self.assertEqual([row.name for row in tree.catalogs], ["Models", "Satellite"])
        self.assertEqual([row.name for row in tree.row(models).children], ["Surface", "Upper"])
        self.assertEqual([row.name for row in tree.row(surface).children], ["Rain", "Wind"])
        self.assertEqual(
            {row.name: (row.kind, row.level) for row in tree.rows},
            {
                "Models": ("catalog", 1),
                "Surface": ("collection", 2),
                "Rain": ("variable", 3),
                "Wind": ("variable", 3),
                "Upper": ("collection", 2),
                "Satellite": ("catalog", 1),
            },
        )
        self.assertEqual(tree.row(rain).children, [])
        self.assertEqual(tree.row(upper).children, [])
        self.assertEqual(tree.row(satellite).children, [])
        self.assertIsNotNone(tree.row(wind))

    def test_nothing_of_another_organisation_is_in_it(self):
        self.catalog("Ours")
        make_org_tree(make_organisation("uganda"), name="Uganda Forecast")

        response = self.client.get(self.url)

        self.assertEqual(Tree(response).names(), ["Ours"])
        self.assertNotContains(response, "Uganda Forecast")

    def test_there_is_no_pagination(self):
        for i in range(45):
            self.catalog(f"Cat{i:02d}")

        response = self.client.get(self.url)

        self.assertEqual(len(Tree(response).catalogs), 45)
        self.assertNotContains(response, "Page 1 of")
        self.assertNotContains(response, "?p=2")

    def test_there_is_no_header_search(self):
        self.catalog("Alpha")

        response = self.client.get(self.url)

        self.assertFalse(response.context.get("search_form"))
        self.assertNotContains(response, 'name="q"')

    def test_every_branch_starts_closed(self):
        models = self.catalog("Models")
        surface = self.collection(models, "Surface")
        self.variable(surface, "Rain")

        tree = self.tree()

        self.assertTrue(tree.row(models).is_closed)
        self.assertTrue(tree.row(surface).is_closed)

    def test_the_number_of_queries_does_not_grow_with_the_tree(self):
        def queries_for(catalogs):
            Catalog.objects.all().delete()
            for i in range(catalogs):
                catalog = self.catalog(f"Cat{i}")
                for j in range(2):
                    collection = self.collection(catalog, f"Col{i}-{j}")
                    make_style(self.variable(collection, f"Var{i}-{j}"))
                    Item.objects.create(collection=collection, time=timezone.now())
            self.client.get(self.url)  # warm what is cached: content types, permissions
            with CaptureQueriesContext(connection) as captured:
                self.client.get(self.url)
            return len(captured.captured_queries)

        self.assertEqual(queries_for(1), queries_for(5))


class WhatARowSaysTests(_Index):
    def test_a_catalog_says_its_slug_file_format_and_how_many_collections(self):
        # Neither slug nor file format has a form (ADR 0059 §4): this row is where they are read.
        models = self.catalog("Models", slug="models-nwp")
        self.collection(models, "One")
        self.collection(models, "Two", is_active=False)
        solo = self.catalog("Solo")
        self.collection(solo, "Only")

        tree = self.tree()

        self.assertEqual(tree.row(models).badges, ["models-nwp", "GRIB/GRIB2", "2 collections"])
        self.assertEqual(tree.row(solo).badges, ["solo", "GRIB/GRIB2", "1 collection"])

    def test_a_collection_says_its_visibility(self):
        models = self.catalog("Models")
        public = self.collection(models, "Public one")
        private = self.collection(models, "Private one", visibility=Collection.Visibility.PRIVATE)

        tree = self.tree()

        self.assertEqual(tree.row(public).badges, ["public"])
        self.assertEqual(tree.row(private).badges, ["private"])

    def test_a_collection_says_when_it_is_inactive_and_when_it_is_a_forecast(self):
        models = self.catalog("Models")
        off = self.collection(models, "Off", is_active=False)
        forecast = self.collection(models, "Forecast", is_forecast=True)

        tree = self.tree()

        self.assertEqual(tree.row(off).badges, ["inactive", "public"])
        self.assertEqual(tree.row(forecast).badges, ["public", "forecast"])

    def test_a_variable_says_its_served_unit_and_when_it_is_inactive(self):
        surface = self.collection(self.catalog("Models"), "Surface")
        rain = self.variable(surface, "Rain", symbol="mm")
        off = self.variable(surface, "Off", symbol="K", is_active=False)

        tree = self.tree()

        self.assertEqual(tree.row(rain).badges, ["mm"])
        self.assertEqual(tree.row(off).badges, ["K", "inactive"])

    def test_visibility_is_told_apart_and_format_and_unit_are_plain_facts(self):
        models = self.catalog("Models")
        public = self.collection(models, "Public one")
        private = self.collection(models, "Private one", visibility=Collection.Visibility.PRIVATE)
        internal = self.collection(models, "Internal one", visibility=Collection.Visibility.INTERNAL, is_active=False)
        rain = self.variable(public, "Rain", symbol="mm")

        tree = self.tree()

        self.assertEqual(tree.row(public).badge_styles, {"public": "public"})
        self.assertEqual(tree.row(private).badge_styles, {"private": "private"})
        self.assertEqual(tree.row(internal).badge_styles, {"inactive": "dashed", "internal": "internal"})
        self.assertEqual(tree.row(models).badge_styles["GRIB/GRIB2"], "plain")
        self.assertEqual(tree.row(rain).badge_styles, {"mm": "plain"})

    def test_a_collection_says_how_many_items_it_holds_and_how_recent_they_are(self):
        models = self.catalog("Models")
        daily = self.collection(models, "Daily")
        now = timezone.now()
        for hours in (3, 27, 51):
            Item.objects.create(collection=daily, time=now - timedelta(hours=hours))

        self.assertEqual(self.tree().row(daily).data, "3 items · latest 3 hours ago")

    def test_a_forecast_says_how_recent_its_newest_run_is_not_its_furthest_step(self):
        models = self.catalog("Models")
        forecast = self.collection(models, "Forecast", is_forecast=True)
        run = timezone.now() - timedelta(hours=6)
        for step in (0, 24, 240):
            Item.objects.create(collection=forecast, time=run + timedelta(hours=step), reference_time=run)

        self.assertEqual(self.tree().row(forecast).data, "3 items · latest run 6 hours ago")

    def test_a_collection_whose_newest_item_is_ahead_says_its_date(self):
        ahead = self.collection(self.catalog("Models"), "Ahead")
        Item.objects.create(collection=ahead, time=datetime(2099, 1, 2, tzinfo=UTC))

        self.assertEqual(self.tree().row(ahead).data, "1 item · latest 2 Jan 2099")

    def test_a_collection_with_no_items_says_so(self):
        empty = self.collection(self.catalog("Models"), "Empty")

        self.assertEqual(self.tree().row(empty).data, "no data yet")

    def test_a_variable_shows_its_default_style_as_a_swatch_leading_to_styling(self):
        surface = self.collection(self.catalog("Models"), "Surface")
        styled = self.variable(surface, "Styled")
        make_style(styled, "analyst", is_default=False, stops=[{"value": 0, "color": "#0000ff"}])
        make_style(styled)
        bare = self.variable(surface, "Bare")

        tree = self.tree()

        self.assertEqual(tree.row(styled).swatch, "background: linear-gradient(to right, #000000 0%, #ff0000 100%)")
        self.assertEqual(tree.row(styled).swatch_label, "Official · 0 to 50 mm · Edit styling")
        self.assertEqual(tree.row(bare).swatch, "none")
        self.assertEqual(tree.row(bare).swatch_label, "No style yet: drawn in grey. Set a style")
        # The swatch is the only way to Styling: no button beside it.
        self.assertIsNone(tree.row(styled).node.find(class_="gr-tree-node__action"))

    def test_a_swatch_says_its_range_in_the_served_unit(self):
        surface = self.collection(self.catalog("Models"), "Surface")
        kelvin, _ = Unit.objects.get_or_create(symbol="K", defaults={"name": "kelvin"})
        celsius, _ = Unit.objects.get_or_create(symbol="°C", defaults={"name": "celsius"})
        temperature = self.variable(surface, "Temperature", symbol="°C")
        # Stored in kelvin, served in °C: the conversion a save would work out (ADR 0046 §5).
        Variable.objects.filter(pk=temperature.pk).update(source_unit=kelvin, unit=celsius, scale=1, offset=-273.15)
        make_style(temperature, stops=[{"value": 263.15, "color": "#0000ff"}, {"value": 313.15, "color": "#ff0000"}])

        self.assertEqual(self.tree().row(temperature).swatch_label, "Official · -10 to 40 °C · Edit styling")

    def test_what_is_switched_off_stays_in_the_tree_dimmed(self):
        models = self.catalog("Models")
        on = self.collection(models, "On")
        off = self.collection(models, "Off", is_active=False)
        var_on = self.variable(on, "Rain")
        var_off = self.variable(on, "Old", is_active=False)

        response = self.client.get(self.url)
        tree = Tree(response)

        self.assertTrue(tree.row(off).is_dimmed)
        self.assertTrue(tree.row(var_off).is_dimmed)
        self.assertFalse(tree.row(on).is_dimmed)
        self.assertFalse(tree.row(var_on).is_dimmed)
        # No control hides them.
        self.assertEqual(tree.soup.find_all("input", attrs={"type": "checkbox"}), [])

    def test_download_access_is_not_shown(self):
        # It is read and set on the Download access page (ADR 0057 §9).
        models = self.catalog("Models", download_access=DownloadAccess.RESTRICTED)
        surface = self.collection(models, "Surface", download_access=DownloadAccess.OPEN)
        self.variable(surface, "Rain", download_access=DownloadAccess.RESTRICTED)

        response = self.client.get(self.url)

        tree = Tree(response)
        said = " ".join(badge for row in tree.rows for badge in row.badges).lower()
        self.assertNotIn("restricted", said)
        self.assertNotIn("open", said)
        self.assertEqual([a["href"] for a in tree.ul.find_all("a") if "data-access" in a["href"]], [])

    def test_a_catalog_with_no_collections_says_where_they_come_from(self):
        barren = self.catalog("Barren")

        row = self.tree().row(barren)

        self.assertEqual(row.children, [])
        self.assertTrue(row.is_closed)
        self.assertIn("This catalog has no collections yet", row.note)
        self.assertIn(NOT_ADDED_HERE, row.note)
        self.assertEqual(row.badges[-1], "0 collections")

    def test_each_row_can_be_found_by_its_name_and_its_slug(self):
        models = self.catalog("Models", slug="nwp")
        surface = self.collection(models, "Surface", slug="sfc")
        rain = self.variable(surface, "Rain", slug="tp")

        response = self.client.get(self.url)
        tree = Tree(response)

        self.assertEqual(tree.row(models).filter_text, "models nwp")
        self.assertEqual(tree.row(surface).filter_text, "surface sfc")
        self.assertEqual(tree.row(rain).filter_text, "rain tp")
        # The filter box names the tree it narrows, in the page.
        self.assertTrue(tree.ul.has_attr("data-gr-tree"))
        box = tree.soup.find("input", attrs={"type": "search"})
        self.assertEqual(box["data-gr-tree-filter"], tree.ul["id"])
        self.assertContains(response, "core/js/tree.js")
        self.assertContains(response, "core/css/tree.css")


class WhereARowLeadsTests(_Index):
    def setUp(self):
        super().setUp()
        self.models = self.catalog("Models")
        self.surface = self.collection(self.models, "Surface")
        self.rain = self.variable(self.surface, "Rain")
        self.collection_page = reverse("collection_items_list", args=[self.surface.pk])

    def test_a_catalogs_name_leads_nowhere(self):
        self.assertIsNone(self.tree().row(self.models).href)

    def test_a_collections_name_opens_the_collection_page(self):
        self.assertEqual(self.tree().row(self.surface).href, self.collection_page)

    def test_a_variables_name_opens_its_settings_for_someone_who_may_change_collections(self):
        sign_in_member(self.client, "view_catalog", "change_collection")

        href = self.tree().row(self.rain).href

        self.assertEqual(urlsplit(href).path, reverse("variable_settings_home", args=[self.surface.pk, self.rain.pk]))
        self.assertRedirects(
            self.client.get(urlsplit(href).path),
            reverse("variable_settings", args=[self.surface.pk, self.rain.pk, "describe"]),
        )

    def test_a_variables_name_is_plain_text_for_someone_who_may_not(self):
        sign_in_member(self.client, "view_catalog", "change_catalog", "delete_collection")

        row = self.tree().row(self.rain)

        self.assertEqual(row.name, "Rain")
        self.assertIsNone(row.href)

    def test_a_variable_offers_its_styling_returning_to_its_row(self):
        row = self.tree().row(self.rain)

        self.assertIn("Rain", row.styling["aria-label"])
        href = urlsplit(row.styling["href"])
        self.assertEqual(href.path, reverse("variable_styling", args=[self.surface.pk, self.rain.pk]))
        self.assertEqual(node_of(parse_qs(href.query)["next"][0]), f"variable:{self.rain.pk}")

    def test_styling_is_offered_to_someone_who_may_not_change_collections(self):
        sign_in_member(self.client, "view_catalog")

        self.assertIsNotNone(self.tree().row(self.rain).styling)

    def test_a_switched_off_variable_offers_its_styling_too(self):
        Variable.objects.filter(pk=self.rain.pk).update(is_active=False)

        self.assertIsNotNone(self.tree().row(self.rain).styling)

    def test_only_a_variable_offers_styling(self):
        tree = self.tree()

        self.assertIsNone(tree.row(self.models).styling)
        self.assertIsNone(tree.row(self.surface).styling)

    def test_a_variable_has_no_menu(self):
        self.assertEqual(self.tree().row(self.rain).menu, {})

    def test_the_superuser_is_offered_settings_and_delete_on_a_catalog_and_a_collection(self):
        tree = self.tree()

        catalog_menu, collection_menu = tree.row(self.models).menu, tree.row(self.surface).menu
        self.assertEqual(list(catalog_menu), ["Settings", "Delete"])
        settings = reverse("catalog_settings_home", args=[self.models.pk])
        self.assertEqual(urlsplit(catalog_menu["Settings"]).path, settings)
        self.assertEqual(urlsplit(catalog_menu["Delete"]).path, reverse("catalog:delete", args=[self.models.pk]))
        self.assertEqual(list(collection_menu), ["Settings", "Delete"])
        self.assertEqual(
            urlsplit(collection_menu["Settings"]).path, reverse("collection_settings_home", args=[self.surface.pk])
        )
        self.assertEqual(urlsplit(collection_menu["Delete"]).path, reverse("collection:delete", args=[self.surface.pk]))

    def test_settings_is_offered_only_with_the_change_permission(self):
        sign_in_member(self.client, "change_catalog")

        tree = self.tree()

        self.assertEqual(list(tree.row(self.models).menu), ["Settings"])
        self.assertEqual(tree.row(self.surface).menu, {})

    def test_collection_settings_is_offered_only_with_change_collection(self):
        sign_in_member(self.client, "view_catalog", "change_collection")

        tree = self.tree()

        self.assertEqual(tree.row(self.models).menu, {})
        self.assertEqual(list(tree.row(self.surface).menu), ["Settings"])

    def test_delete_is_offered_only_with_the_delete_permission(self):
        sign_in_member(self.client, "delete_catalog", "delete_collection")

        tree = self.tree()

        self.assertEqual(list(tree.row(self.models).menu), ["Delete"])
        self.assertEqual(list(tree.row(self.surface).menu), ["Delete"])

    def test_someone_who_may_only_view_catalogs_opens_the_page_and_is_offered_no_change(self):
        sign_in_member(self.client, "view_catalog")

        tree = self.tree()

        self.assertEqual(tree.names(), ["Models", "Surface", "Rain"])
        self.assertEqual([row.menu for row in tree.rows], [{}, {}, {}])
        self.assertEqual(tree.row(self.surface).href, self.collection_page)
        self.assertIsNone(tree.row(self.rain).href)

    def test_a_collections_and_a_variables_settings_return_to_the_index_at_that_row(self):
        tree = self.tree()

        for obj in (self.surface, self.rain):
            row = tree.row(obj)
            href = row.menu["Settings"] if obj is self.surface else row.href
            back = parse_qs(urlsplit(href).query)["next"][0]
            with self.subTest(row=row.name):
                self.assertEqual(urlsplit(back).path, self.url)
                self.assertEqual(node_of(back), row.ref)


class TheHeaderTests(_Index):
    def test_it_carries_one_add_data_button_leading_to_the_front_door(self):
        self.catalog("Models")

        response = self.client.get(self.url)

        buttons = response.context["header_buttons"]
        self.assertEqual([(str(button.label), button.url) for button in buttons], [("Add data", reverse("add_data"))])
        self.assertContains(response, f'href="{reverse("add_data")}"')
        for gone in ("Add catalog", "Add Catalog", "Add collection", "Add Collection"):
            self.assertNotContains(response, gone)

    def test_an_organisation_with_no_catalogs_is_told_so_and_sent_to_add_data(self):
        response = self.client.get(self.url)

        soup = BeautifulSoup(response.content, "html.parser")
        self.assertIsNone(soup.find("ul", attrs={"role": "tree"}))
        self.assertIsNone(soup.find("input", attrs={"type": "search"}))
        message = soup.find(class_="gr-catalogs-none")
        self.assertIn("There are no Catalogs to display", message.get_text(" ", strip=True))
        self.assertEqual(message.find("a", class_="button")["href"], reverse("add_data"))


class OpeningAtANodeTests(_Index):
    """The address names the node the index opens at; nothing is stored."""

    def setUp(self):
        super().setUp()
        self.models = self.catalog("Models")
        self.surface = self.collection(self.models, "Surface")
        self.rain = self.variable(self.surface, "Rain")
        self.satellite = self.catalog("Satellite")

    def at(self, obj):
        return f"{self.url}?{urlencode({'node': f'{type(obj).__name__.lower()}:{obj.pk}'})}"

    def targets(self, tree):
        return [row.name for row in tree.rows if row.is_where_the_page_opens]

    def test_with_no_node_named_it_opens_at_none(self):
        self.assertEqual(self.targets(self.tree()), [])

    def test_a_named_catalog_is_where_the_page_opens(self):
        tree = self.tree(node=f"catalog:{self.satellite.pk}")

        self.assertEqual(self.targets(tree), ["Satellite"])
        self.assertTrue(tree.row(self.satellite).is_open)

    def test_a_named_variable_is_shown_with_everything_above_it_open(self):
        tree = self.tree(node=f"variable:{self.rain.pk}")

        self.assertEqual(self.targets(tree), ["Rain"])
        self.assertTrue(tree.row(self.models).is_open)
        self.assertTrue(tree.row(self.surface).is_open)

    def test_a_node_of_another_organisation_or_of_none_opens_at_nothing(self):
        theirs = make_org_tree(make_organisation("uganda"), name="Uganda Forecast")["catalog"]

        for node in (f"catalog:{theirs.pk}", "catalog:999999", "nonsense", "catalog:x"):
            with self.subTest(node=node):
                tree = self.tree(node=node)

                self.assertEqual(self.targets(tree), [])
                self.assertEqual(tree.names(), ["Models", "Surface", "Rain", "Satellite"])

    def test_nothing_is_remembered_between_visits(self):
        self.tree(node=f"variable:{self.rain.pk}")

        tree = self.tree()

        self.assertEqual(self.targets(tree), [])
        self.assertTrue(tree.row(self.surface).is_closed)

    def test_saving_a_catalogs_settings_returns_to_the_index_at_that_catalog(self):
        response = self.client.post(
            reverse("catalog_settings", args=[self.satellite.pk, "source-files"]), {"archive_source_files": "on"}
        )

        self.assertRedirects(response, self.at(self.satellite))

    def test_not_deleting_a_catalog_returns_to_the_index_at_that_catalog(self):
        response = self.client.get(reverse("catalog:delete", args=[self.satellite.pk]))

        soup = BeautifulSoup(response.content, "html.parser")
        cancel = next(a for a in soup.find_all("a") if "don't delete" in a.get_text())
        self.assertEqual(cancel["href"], self.at(self.satellite))

    def test_deleting_a_catalog_returns_to_the_index(self):
        response = self.client.post(reverse("catalog:delete", args=[self.satellite.pk]))

        self.assertRedirects(response, self.url)
        self.assertFalse(Catalog.objects.filter(pk=self.satellite.pk).exists())

    def test_deleting_a_collection_returns_to_the_index_at_its_catalog(self):
        response = self.client.post(reverse("collection:delete", args=[self.surface.pk]))

        self.assertRedirects(response, self.at(self.models))
        self.assertFalse(Collection.objects.filter(pk=self.surface.pk).exists())

    def test_not_deleting_a_collection_returns_to_the_index_at_its_catalog(self):
        response = self.client.get(reverse("collection:delete", args=[self.surface.pk]))

        soup = BeautifulSoup(response.content, "html.parser")
        cancel = next(a for a in soup.find_all("a") if "don't delete" in a.get_text())
        self.assertEqual(cancel["href"], self.at(self.models))
