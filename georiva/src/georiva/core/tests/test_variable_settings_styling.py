"""A Variable's styling is the Styling tab of its settings (ADR 0059, ADR 0022).

The styling pages keep their addresses, their forms and their saves; they sit
on the Variable's tab strip, so everything about a Variable is one click apart.
"""

from django.urls import reverse

from georiva.core.testing import sign_in_member

from .test_variable_settings import TABS, _Settings


def strip_link(url, *, current=False):
    """A tab on the strip, as its markup is written."""
    marker = ' aria-current="page"' if current else ""
    return f'<a class="gr-settings-tabs__tab" href="{url}"{marker}>'


class StylingTabTests(_Settings):
    def setUp(self):
        super().setUp()
        self.styling_url = reverse("variable_styling", args=[self.collection.pk, self.variable.pk])

    def test_every_tab_of_a_variable_links_its_styling(self):
        for tab in TABS:
            with self.subTest(tab=tab):
                response = self.client.get(self.tab_url(tab))

                self.assertContains(response, strip_link(self.styling_url) + "Styling</a>")

    def test_styling_is_the_last_tab(self):
        content = self.client.get(self.tab_url("describe")).content.decode()

        self.assertGreater(
            content.index(strip_link(self.styling_url)), content.index(strip_link(self.tab_url(TABS[-1])))
        )

    def test_the_styling_page_shows_the_strip_with_styling_current(self):
        response = self.client.get(self.styling_url)

        self.assertContains(response, strip_link(self.styling_url, current=True) + "Styling</a>")

    def test_the_other_tabs_are_one_click_from_the_styling_page(self):
        response = self.client.get(self.styling_url)

        for tab in TABS:
            with self.subTest(tab=tab):
                self.assertContains(response, strip_link(self.tab_url(tab)))

    def test_the_styling_tab_has_an_address_among_the_tabs_that_opens_the_styling_page(self):
        response = self.client.get(self.tab_url("styling"))

        self.assertRedirects(response, self.styling_url)

    def test_where_the_settings_were_launched_from_is_kept_across_the_styling_tab(self):
        back = reverse("catalog:index")

        on_a_tab = self.client.get(self.tab_url("describe"), {"next": back})
        on_styling = self.client.get(self.styling_url, {"next": back})

        self.assertContains(on_a_tab, strip_link(f"{self.styling_url}?next={back}"))
        self.assertContains(on_styling, strip_link(f"{self.tab_url('describe')}?next={back}"))

    def test_the_strip_stays_after_a_styling_save(self):
        response = self.client.post(
            self.styling_url,
            {"action": "save-range", "value_min": "0", "value_max": "40", "scale_type": self.variable.scale_type},
            follow=True,
        )

        self.assertContains(response, "Range saved.")
        self.assertContains(response, strip_link(self.tab_url("describe")))

    def test_a_member_who_may_not_change_collections_still_styles_and_is_offered_no_other_tab(self):
        sign_in_member(self.client, "view_collection")

        response = self.client.get(self.styling_url)

        self.assertEqual(response.status_code, 200)
        for tab in TABS:
            with self.subTest(tab=tab):
                self.assertNotContains(response, self.tab_url(tab))

    def test_the_collection_styling_overview_leads_into_the_same_page(self):
        response = self.client.get(reverse("collection_styling", args=[self.collection.pk]))

        self.assertContains(response, f'href="{self.styling_url}"')

    def test_the_collection_page_still_links_a_variables_styling(self):
        response = self.client.get(self.page_url)

        self.assertContains(response, f'href="{self.styling_url}"')
