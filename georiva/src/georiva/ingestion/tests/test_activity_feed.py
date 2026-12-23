from django.contrib.auth import get_user_model
from django.test import TestCase

from georiva.organisations.testing import dial_org

User = get_user_model()

ACTIVITY_URL = "/admin/ingestion/activity/"


# =============================================================================
# Cycle 1: Activity page renders for authenticated users
# =============================================================================


class ActivityPageRenderTests(TestCase):
    def setUp(self):
        self.user = User.objects.create_superuser("admin_af", "af@test.com", "pw")
        dial_org(self.client)
        self.client.force_login(self.user)

    def test_page_returns_200(self):
        response = self.client.get(ACTIVITY_URL)
        self.assertEqual(response.status_code, 200)

    def test_page_contains_sse_url(self):
        response = self.client.get(ACTIVITY_URL)
        self.assertContains(response, "/admin/api/ingestion/events/")

    def test_page_has_feed_container(self):
        response = self.client.get(ACTIVITY_URL)
        self.assertContains(response, 'id="activity-feed"')

    def test_unauthenticated_is_rejected(self):
        self.client.logout()
        response = self.client.get(ACTIVITY_URL, HTTP_X_REQUESTED_WITH="XMLHttpRequest")
        self.assertEqual(response.status_code, 403)


# =============================================================================
# Cycle 3: Dashboard panel has "View all" link to the activity feed
# =============================================================================

# =============================================================================
# Cycle 1 (issue #55): Cancel wiring present in activity feed template
# =============================================================================


class ActivityFeedLiveArrivalTests(TestCase):
    def setUp(self):
        self.user = User.objects.create_superuser("admin_la", "la@test.com", "pw")
        dial_org(self.client)
        self.client.force_login(self.user)

    def test_page_handles_file_ingestion_created_event(self):
        response = self.client.get(ACTIVITY_URL)
        self.assertContains(response, "file_ingestion.created")

    def test_page_shows_percentage_in_progress_step(self):
        response = self.client.get(ACTIVITY_URL)
        self.assertContains(response, "percentage")


class ActivityFeedCancelWiringTests(TestCase):
    def setUp(self):
        self.user = User.objects.create_superuser("admin_cw", "cw@test.com", "pw")
        dial_org(self.client)
        self.client.force_login(self.user)

    def test_page_contains_cancel_jobs_url_prefix(self):
        response = self.client.get(ACTIVITY_URL)
        self.assertContains(response, "/admin/ingestion/jobs/0/cancel/")

    def test_page_contains_csrf_token_for_cancel_post(self):
        # The template inlines the CSRF token via {{ csrf_token }} into a JS
        # constant; verify the constant is declared (token value will differ per request).
        response = self.client.get(ACTIVITY_URL)
        self.assertContains(response, "CSRF_TOKEN")


class ActivityPageIsReachableTests(TestCase):
    """The page has no menu item: the Feeds listing's header is its way in."""

    def setUp(self):
        self.user = User.objects.create_superuser("admin_dp", "dp@test.com", "pw")
        dial_org(self.client)
        self.client.force_login(self.user)

    def test_the_feeds_listing_links_to_it(self):
        response = self.client.get("/admin/feeds/")
        self.assertContains(response, f'href="{ACTIVITY_URL}"')
