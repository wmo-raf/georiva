"""Writers of the assets bucket policy take turns, so the newest settings are the ones that stay (ADR 0057 §6).

Each needs its own connection, hence real transactions and threads.
"""

import json
import threading
from io import StringIO
from unittest.mock import MagicMock, patch

from django.core.management import call_command
from django.db import connection
from django.test import TransactionTestCase, override_settings

from georiva.core.models import Catalog, Collection, DownloadAccess
from georiva.downloads.models import AssetsPolicyState
from georiva.organisations.models import Organisation

ASSETS = "georiva-assets"
#: How long a second writer is given to put its policy while the first is still putting.
OVERTAKES_WITHIN = 2


class SlowFirstPut:
    """A storage whose first policy put takes until it is let go; it keeps the policy that landed last."""

    def __init__(self):
        self.client = MagicMock()
        self.client.put_bucket_policy.side_effect = self._put
        self.first_started = threading.Event()
        self.let_first_land = threading.Event()
        self.second_landed = threading.Event()
        self.policy = None

    def _put(self, *, Bucket, Policy):
        if not self.first_started.is_set():
            self.first_started.set()
            self.let_first_land.wait(20)
            self.policy = json.loads(Policy)
        else:
            self.policy = json.loads(Policy)
            self.second_landed.set()

    @property
    def denied(self):
        return [r for s in self.policy["Statement"] if s["Effect"] == "Deny" for r in s["Resource"]]


@override_settings(GEORIVA_STORAGE_BACKEND="s3", GEORIVA_BUCKETS={"assets": {"name": ASSETS}})
class SimultaneousWritersTests(TransactionTestCase):
    def _fixture_teardown(self):
        # No flush: it would take the migrations' data with it. The test removes
        # what it made instead, as test_log_race does.
        pass

    def setUp(self):
        dispatch = patch("georiva.downloads.signals._dispatch_rewrite")
        dispatch.start()
        self.addCleanup(dispatch.stop)
        organisation = Organisation.objects.get(site__is_default_site=True)
        catalog = Catalog.objects.create(
            organisation=organisation, name="Cat", slug="policy-writers", file_format="geotiff"
        )
        self.addCleanup(Catalog.objects.filter(pk=catalog.pk).delete)
        self.rain = Collection.objects.create(catalog=catalog, slug="rain", name="rain")
        self.prefix = f"arn:aws:s3:::{ASSETS}/{organisation.slug}/policy-writers/rain/*"
        self.addCleanup(AssetsPolicyState.objects.all().delete)
        self.storage = SlowFirstPut()
        client = patch("boto3.client", return_value=self.storage.client)
        client.start()
        self.addCleanup(client.stop)

    def _in_thread(self, write):
        def run():
            try:
                write()
            finally:
                connection.close()

        thread = threading.Thread(target=run)
        thread.start()
        return thread

    def _restrict_while_the_first_is_putting(self, first, second):
        writers = [self._in_thread(first)]
        self.assertTrue(self.storage.first_started.wait(10))
        Collection.objects.filter(pk=self.rain.pk).update(download_access=DownloadAccess.RESTRICTED)
        writers.append(self._in_thread(second))
        self.storage.second_landed.wait(OVERTAKES_WITHIN)
        self.storage.let_first_land.set()
        for writer in writers:
            writer.join(20)
            self.assertFalse(writer.is_alive())

    @staticmethod
    def _rewrite():
        from georiva.downloads.tasks import rewrite_assets_bucket_policy

        rewrite_assets_bucket_policy.apply()

    @staticmethod
    def _setup_minio():
        call_command("setup_minio", stdout=StringIO())

    def test_a_slow_rewrite_does_not_undo_a_later_one(self):
        self._restrict_while_the_first_is_putting(self._rewrite, self._rewrite)

        self.assertIn(self.prefix, self.storage.denied)

    def test_a_slow_container_start_does_not_undo_a_later_rewrite(self):
        self._restrict_while_the_first_is_putting(self._setup_minio, self._rewrite)

        self.assertIn(self.prefix, self.storage.denied)
