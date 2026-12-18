"""
Admin HTTP-seam tests for the wizard's Derived Products step (issue #165).

Operators opt individual derived products in/out via a checkbox per product.
The step pre-ticks from each definition's ``default_enabled`` (or the prior
session selection on a back-navigation), validates config only for ticked
products, and carries the selection through to provisioning — which writes a
row for *every* declared definition with the opt-out in ``is_enabled``.

The wizard resolves an operator-chosen source type to a concrete DataFeed
subclass; core ships none (they come from plugins), so these tests drive the
base DataFeed as the model, patching model resolution and the feed's declared
products.
"""

import re
from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.test import TestCase
from django.urls import reverse

from georiva.core.derived_products import (
    ConfigField,
    DerivedProductDefinition,
    InputRef,
    OutputRef,
)
from georiva.core.models import Catalog
from georiva.organisations.testing import dial_org, make_organisation, org_host
from georiva.sources.models import DataFeed

User = get_user_model()

MODEL_NAME = "datafeed"
SESSION_KEY = f"georiva_setup_wizard_{MODEL_NAME}"


def _definition(**overrides):
    kwargs = dict(
        key="anomaly",
        recipe_type="climatology",
        label="Rainfall anomaly",
        description="Anomaly vs a baseline.",
        config_schema=(
            ConfigField(key="quantity", type="choice", choices=("anomaly", "value"), default="anomaly"),
            ConfigField(key="min_years", type="int", default=30),
        ),
        inputs=(InputRef(role="value", collection="rainfall"),),
        outputs=(OutputRef(role="anomaly", collection="rainfall-anomaly"),),
        trigger_mode="scheduled",
    )
    kwargs.update(overrides)
    return DerivedProductDefinition(**kwargs)


def _chain_defs():
    """A CHIRPS-shaped pair with the one real edge: anomaly depends on
    climatology (its required published baseline names climatology's output)."""
    clim = _definition(
        key="climatology",
        label="Climatology",
        config_schema=(),
        inputs=(InputRef(role="value", collection="chirps-monthly"),),
        outputs=(OutputRef(role="climatology", collection="chirps-monthly-climatology"),),
    )
    anomaly = _definition(
        key="anomaly",
        label="Rainfall anomaly",
        config_schema=(),
        inputs=(
            InputRef(role="value", collection="chirps-monthly"),
            InputRef(role="baseline", collection="chirps-monthly-climatology"),
        ),
        outputs=(OutputRef(role="anomaly", collection="chirps-monthly-anomaly"),),
    )
    return [clim, anomaly]


def _checkbox_is_checked(html, key):
    """Whether the enable checkbox for ``key`` is rendered ``checked``."""
    match = re.search(rf'<input[^>]*name="products"[^>]*value="{key}"[^>]*>', html)
    assert match, f"no enable checkbox rendered for product '{key}'"
    return "checked" in match.group(0)


class WizardStepBase(TestCase):
    def setUp(self):
        self.user = User.objects.create_superuser("wiz", "w@test.com", "pw")
        dial_org(self.client)
        self.client.force_login(self.user)
        # The wizard only offers (and accepts) catalogs of the org serving the
        # request, so dial the host that owns this fixture.
        self.client.defaults["HTTP_HOST"] = org_host()
        self.catalog = Catalog.objects.create(
            organisation=make_organisation(), name="CHIRPS", slug="chirps", file_format="geotiff"
        )

    def _set_session(self, **extra):
        session = self.client.session
        session[SESSION_KEY] = {"selected_collection_keys": ["chirps-monthly"], **extra}
        session.save()

    def _step4_url(self):
        return reverse("wizard_step4_products", kwargs={"model_name": MODEL_NAME})


class WizardCatalogScopingTests(WizardStepBase):
    """The feed wizard never lets an operator claim another organisation's catalog.

    A DataFeed derives its storage prefix from its catalog's organisation, so a
    catalog picked across the tenant boundary would send every fetched file into
    the other institution's ``{org}/`` prefix — misfiled server-side, which is
    exactly what org-scoped storage exists to prevent.
    """

    def setUp(self):
        super().setUp()
        self.other_orgs_catalog = Catalog.objects.create(
            organisation=make_organisation("uganda"),
            name="Rain",
            slug="rain",
            file_format="geotiff",
        )

    def _step1(self, method="get", data=None):
        """Drive step 1, resolving the operator's source type to the base DataFeed.

        Core ships no concrete subclass, so model resolution is patched exactly
        as the other steps' tests do.
        """
        url = reverse("wizard_step1_catalog", kwargs={"model_name": MODEL_NAME})
        with (
            patch("georiva.sources.views.get_child_model_by_name", return_value=DataFeed),
            # The base class declares no catalog defaults; the step-1 template
            # reads them, so supply what a real plugin would.
            patch.object(
                DataFeed,
                "get_catalog_defaults",
                return_value={
                    "name": "CHIRPS",
                    "file_format": "geotiff",
                    "description": "",
                },
            ),
        ):
            if method == "post":
                return self.client.post(url, data)
            return self.client.get(url)

    def test_another_orgs_catalog_is_not_offered(self):
        response = self._step1()
        self.assertNotIn(self.other_orgs_catalog, response.context["unclaimed_catalogs"])

    def test_selecting_another_orgs_catalog_is_refused(self):
        response = self._step1(
            "post",
            {
                "catalog_mode": "select",
                "catalog_id": self.other_orgs_catalog.pk,
            },
        )

        # Re-rendered with an error rather than advancing to step 2.
        self.assertEqual(response.status_code, 200)
        self.assertIsNone(self.client.session.get(SESSION_KEY, {}).get("catalog_id"))

    def test_our_own_unclaimed_catalog_is_still_selectable(self):
        response = self._step1(
            "post",
            {
                "catalog_mode": "select",
                "catalog_id": self.catalog.pk,
            },
        )

        self.assertEqual(response.status_code, 302)
        self.assertEqual(self.client.session[SESSION_KEY]["catalog_id"], self.catalog.pk)
