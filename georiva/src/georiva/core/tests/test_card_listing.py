"""The card listing (core/views/cards.py): chips, sort, search and paging over rows built in Python.

Exercised through a listing of its own, so nothing here depends on feeds; what only the
Feeds listing has is in test_feeds_listing.py.
"""

from dataclasses import dataclass
from types import SimpleNamespace

from bs4 import BeautifulSoup
from django.contrib.auth.models import AnonymousUser
from django.test import RequestFactory, SimpleTestCase
from wagtail.admin.views.generic.base import BaseListingView

from georiva.core.views.cards import CardListingMixin, CardRow, ChipGroup, ChipOption, SortOption

BAD = SimpleNamespace(label="Bad", color="critical", icon="cross", rank=0)
GOOD = SimpleNamespace(label="Good", color="positive", icon="check", rank=1)


@dataclass(kw_only=True)
class Thing(CardRow):
    shape: str
    decorated: bool = False


def _thing(name, shape, status, **kwargs):
    return Thing(name=name, detail_url=f"/things/{name}/", icon="cog", status=status, shape=shape, **kwargs)


ROWS = [
    _thing("Alpha", "round", GOOD),
    _thing("Bravo", "round", BAD),
    _thing("Charlie", "square", GOOD, search_texts=["the third"]),
    _thing("Delta", "square", GOOD, is_inactive=True),
]


class ThingListing(CardListingMixin, BaseListingView):
    paginate_by = 2
    results_template_name = "core/cards/listing_results.html"
    noun_plural = "things"
    add_label = "Add your first thing"
    rows = ROWS
    chip_groups = [
        ChipGroup(
            param="shape",
            label="Shape",
            all_label="All shapes",
            options=[ChipOption("round", "Round"), ChipOption("square", "Square")],
            key_of=lambda row: row.shape,
        ),
        ChipGroup(
            param="status",
            label="Status",
            all_label="Any status",
            options=[ChipOption("bad", "Bad"), ChipOption("good", "Good")],
            key_of=lambda row: row.status.label.lower(),
        ),
    ]
    sort_options = [
        SortOption("status", "Status", lambda r: (r.status.rank, r.name)),
        SortOption("name", "Name", lambda r: r.name),
    ]

    def get_rows(self):
        return [Thing(**{**vars(row)}) for row in self.rows]

    def decorate_page(self, rows):
        for row in rows:
            row.decorated = True

    def get_add_url(self):
        return "/things/add/"


def _get(params=None, rows=ROWS):
    request = RequestFactory().get("/things/", params or {})
    request.user = AnonymousUser()
    view = ThingListing(rows=rows)
    view.setup(request)
    view.object_list = view.get_queryset()
    return view, view.get_context_data()


def _render(params=None, rows=ROWS):
    request = RequestFactory().get("/things/", params or {})
    request.user = AnonymousUser()
    response = ThingListing.as_view(results_only=True, rows=rows)(request)
    return BeautifulSoup(response.render().content, "html.parser")


def _counts(context, param):
    group = context["chip_groups_by_param"][param]
    return group["all_count"], {chip["key"]: chip["count"] for chip in group["chips"]}


class ChipTests(SimpleTestCase):
    def test_the_first_group_counts_every_row_whatever_the_filters(self):
        _view, context = _get({"shape": "round", "status": "bad", "q": "Bravo"})
        self.assertEqual(_counts(context, "shape"), (4, {"round": 2, "square": 2}))

    def test_a_later_group_counts_within_the_groups_before_it(self):
        _view, context = _get({"shape": "square"})
        self.assertEqual(_counts(context, "status"), (2, {"good": 2}))

    def test_a_group_ignores_its_own_filter_and_the_search(self):
        _view, context = _get({"status": "bad", "q": "nothing matches"})
        self.assertEqual(_counts(context, "status"), (4, {"bad": 1, "good": 3}))

    def test_the_selected_chip_is_shown_at_zero(self):
        _view, context = _get({"shape": "square", "status": "bad"})
        chips = context["chip_groups_by_param"]["status"]["chips"]
        shown = [(chip["key"], chip["count"], chip["on"]) for chip in chips]
        self.assertEqual(shown, [("bad", 0, True), ("good", 2, False)])

    def test_the_chips_are_not_wagtails_filter_pills(self):
        """Wagtail draws its ``active_filters`` as pills under the header: the chips are not them."""
        view, context = _get({"shape": "round"})
        self.assertEqual(view.active_filters, [])
        self.assertEqual(context["chip_filters"], {"shape": "round", "status": None})

    def test_filters_narrow_the_rows(self):
        _view, context = _get({"shape": "round", "status": "good"})
        self.assertEqual([row.name for row in context["rows"]], ["Alpha"])

    def test_an_unknown_value_is_ignored(self):
        view, context = _get({"shape": "hexagon"})
        self.assertIsNone(context["chip_filters"]["shape"])
        self.assertEqual(len(view.object_list), 4)


class UrlTests(SimpleTestCase):
    def test_a_chip_keeps_the_search_sort_and_other_filters_and_resets_the_page(self):
        _view, context = _get({"q": "a", "sort": "name", "status": "good", "p": "2"})
        url = next(c["url"] for c in context["chip_groups_by_param"]["shape"]["chips"] if c["key"] == "round")
        self.assertEqual(url, "?q=a&sort=name&status=good&shape=round")

    def test_all_drops_only_its_own_filter(self):
        _view, context = _get({"shape": "round", "status": "good"})
        self.assertEqual(context["chip_groups_by_param"]["shape"]["all_url"], "?status=good")

    def test_clearing_drops_search_and_filters_but_keeps_the_sort(self):
        _view, context = _get({"shape": "round", "status": "good", "q": "a", "sort": "name"})
        self.assertEqual(context["clear_filters_url"], "?sort=name")


class SortSearchAndPagingTests(SimpleTestCase):
    def test_the_first_sort_is_the_default(self):
        view, context = _get()
        self.assertEqual(context["active_sort"], "status")
        self.assertEqual([row.name for row in view.object_list], ["Bravo", "Alpha", "Charlie", "Delta"])

    def test_an_unknown_sort_falls_back_to_the_default(self):
        _view, context = _get({"sort": "colour"})
        self.assertEqual(context["active_sort"], "status")

    def test_search_reads_the_name_and_the_rows_other_texts(self):
        view, _context = _get({"q": "THIRD"})
        self.assertEqual([row.name for row in view.object_list], ["Charlie"])

    def test_only_the_pages_rows_are_decorated(self):
        view, context = _get({"sort": "name"})
        self.assertEqual([row.name for row in context["rows"]], ["Alpha", "Bravo"])
        self.assertTrue(all(row.decorated for row in context["rows"]))
        self.assertFalse(any(row.decorated for row in view.object_list[2:]))


class RenderTests(SimpleTestCase):
    def test_a_card_links_its_page_and_draws_its_status(self):
        card = _render().find("li", class_="gr-cards-card")
        self.assertEqual(card.find("a", class_="gr-cards-card__link")["href"], "/things/Bravo/")
        self.assertIsNotNone(card.find(class_="gr-status--critical"))

    def test_a_cards_name_is_whole_in_its_title_where_the_row_cuts_it(self):
        card = _render().find("li", class_="gr-cards-card")
        link = card.find("a", class_="gr-cards-card__link")
        self.assertEqual(link["title"], link.get_text(strip=True))

    def test_an_inactive_row_is_dimmed_and_its_status_dashed(self):
        cards = _render({"sort": "name", "p": "2"}).find_all("li", class_="gr-cards-card")
        delta = cards[-1]
        self.assertIn("gr-cards-card--inactive", delta["class"])
        self.assertIsNone(delta.find(class_="gr-status"))
        self.assertIsNotNone(delta.find(class_="gr-badge--dashed"))

    def test_the_sort_form_keeps_the_search_and_filters(self):
        form = _render({"q": "a", "shape": "round"}).find("form", class_="gr-cards-sort")
        hidden = {field["name"]: field["value"] for field in form.find_all("input", type="hidden")}
        self.assertEqual(hidden, {"q": "a", "shape": "round"})

    def test_nothing_at_all_offers_the_add_link(self):
        text = _render(rows=[]).get_text(" ", strip=True)
        self.assertIn("No things yet.", text)
        self.assertIn("Add your first thing", text)

    def test_a_filter_matching_nothing_offers_to_clear_it_and_keeps_the_chips(self):
        soup = _render({"shape": "round", "status": "bad", "q": "zzz"})
        self.assertIn("No things match", soup.get_text(" ", strip=True))
        self.assertIsNotNone(soup.find("a", string="Clear the filters"))
        self.assertEqual(len(soup.find_all("ul", class_="gr-filter-chips")), 2)
