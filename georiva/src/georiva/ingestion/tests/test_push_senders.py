import contextlib
import io
import uuid
from unittest import mock

from django.conf import settings
from django.contrib.auth import get_user_model
from django.contrib.auth.models import Permission
from django.db import transaction
from django.test import TestCase, override_settings, tag
from minio.error import MinioAdminException, S3Error

from georiva.core.models import Catalog
from georiva.core.storage import BucketType, get_bucket_config
from georiva.ingestion import machine_senders, sender_version
from georiva.ingestion.models import (
    Delivery,
    PushFeed,
    PushSender,
    PushSenderAdded,
    PushSenderRevoked,
    PushSenderRotated,
)
from georiva.ingestion.testing import purge_silo_prefix_on_cleanup, silo_root_client
from georiva.organisations.testing import dial_org, join_org, make_organisation

User = get_user_model()


class FakeAdmin:
    def __init__(self):
        self.users, self.policies, self.attached = {}, {}, {}

    def user_add(self, name, secret):
        self.users[name] = secret

    def user_remove(self, name):
        if name not in self.users:
            # What the deployed storage answers (#1075).
            raise MinioAdminException(
                "404",
                '{"Code":"XMinioAdminNoSuchUser","Message":"The specified user does not exist.",'
                '"Resource":"/minio/admin/v3/remove-user"}',
            )
        del self.users[name]

    def policy_add(self, name, path):
        import json

        with open(path) as f:
            self.policies[name] = json.load(f)

    def policy_set(self, name, user=None):
        self.attached[user] = name

    def policy_remove(self, name):
        self.policies.pop(name, None)


def _feed(org="test-org", slug="wrf"):
    catalog = Catalog.objects.create(organisation=make_organisation(org), name=slug, slug=slug, file_format="netcdf")
    return PushFeed.objects.create(catalog=catalog, name="WRF", valid_time_format="YYYYMMDD")


class SenderServiceTests(TestCase):
    def setUp(self):
        self.admin = FakeAdmin()
        self.feed = _feed()

    def test_policy_allows_only_put_object_under_the_feeds_own_prefix(self):
        sender, _ = machine_senders.add_sender(self.feed, "ops", admin=self.admin)
        policy = self.admin.policies[machine_senders.policy_name(self.feed)]
        (statement,) = policy["Statement"]
        self.assertEqual(statement["Action"], ["s3:PutObject"])
        bucket = get_bucket_config()[BucketType.INCOMING]["name"]
        self.assertEqual(statement["Resource"], [f"arn:aws:s3:::{bucket}/test-org/wrf/*"])
        self.assertEqual(self.admin.attached[sender.access_key], machine_senders.policy_name(self.feed))

    def test_add_returns_secret_once_and_stores_only_the_access_key(self):
        sender, secret = machine_senders.add_sender(self.feed, "ops", admin=self.admin)
        self.assertEqual(self.admin.users[sender.access_key], secret)
        stored = " ".join(str(v) for v in PushSender.objects.values().get().values())
        self.assertNotIn(secret, stored)
        self.assertEqual(PushSenderAdded.objects.get().access_key, sender.access_key)

    def test_rotate_replaces_the_secret(self):
        sender, old = machine_senders.add_sender(self.feed, "ops", admin=self.admin)
        new = machine_senders.rotate_sender(sender, admin=self.admin)
        self.assertNotEqual(old, new)
        self.assertEqual(self.admin.users[sender.access_key], new)
        self.assertEqual(PushSenderRotated.objects.count(), 1)

    def test_rotating_a_sender_whose_user_is_gone_lets_it_send_again(self):
        """After a rebuilt storage volume, neither the user nor the feed's policy is there (#1075)."""
        sender, _ = machine_senders.add_sender(self.feed, "ops", admin=self.admin)
        policy = self.admin.policies[machine_senders.policy_name(self.feed)]
        for lost in (self.admin.users, self.admin.policies, self.admin.attached):
            lost.clear()

        secret = machine_senders.rotate_sender(sender, admin=self.admin)

        self.assertEqual(self.admin.users[sender.access_key], secret)
        attached = self.admin.attached.get(sender.access_key)
        self.assertEqual(self.admin.policies.get(attached), policy)

    def test_revoke_removes_user_and_row(self):
        sender, _ = machine_senders.add_sender(self.feed, "ops", admin=self.admin)
        machine_senders.revoke_sender(sender, admin=self.admin)
        self.assertEqual(self.admin.users, {})
        self.assertFalse(PushSender.objects.exists())
        self.assertEqual(PushSenderRevoked.objects.count(), 1)

    def test_a_sender_whose_user_is_already_gone_can_be_revoked(self):
        sender, _ = machine_senders.add_sender(self.feed, "ops", admin=self.admin)
        self.admin.users.clear()  # e.g. the storage volume was rebuilt
        machine_senders.revoke_sender(sender, admin=self.admin)
        self.assertFalse(PushSender.objects.exists())
        self.assertEqual(PushSenderRevoked.objects.count(), 1)

    def test_any_other_answer_from_storage_keeps_the_sender(self):
        sender, _ = machine_senders.add_sender(self.feed, "ops", admin=self.admin)
        for failure in (
            MinioAdminException("404", "404 page not found"),
            MinioAdminException("403", '{"Code":"AccessDenied","Message":"Access Denied."}'),
            ConnectionError("storage is down"),
        ):
            with self.subTest(failure=failure):
                self.admin.user_remove = mock.Mock(side_effect=failure)
                with self.assertRaises(type(failure)):
                    machine_senders.revoke_sender(sender, admin=self.admin)
                self.assertTrue(PushSender.objects.filter(pk=sender.pk).exists())

    def test_a_feed_whose_delete_failed_half_way_can_be_deleted_again(self):
        for label in ("a", "b"):
            machine_senders.add_sender(self.feed, label, admin=self.admin)
        remove, calls = self.admin.user_remove, []

        def fail_on_the_second(name):
            calls.append(name)
            if len(calls) == 2:
                raise ConnectionError("storage is down")
            remove(name)

        with mock.patch.object(machine_senders, "get_admin", return_value=self.admin):
            with mock.patch.object(self.admin, "user_remove", fail_on_the_second):
                with self.assertRaises(ConnectionError), transaction.atomic():
                    PushFeed.objects.get(pk=self.feed.pk).delete()
            # The delete was undone, but one of the two users is gone from storage.
            self.assertEqual(PushSender.objects.count(), 2)
            self.assertEqual(len(self.admin.users), 1)

            PushFeed.objects.get(pk=self.feed.pk).delete()
        self.assertFalse(PushFeed.objects.exists())
        self.assertEqual(self.admin.users, {})

    def test_failed_policy_leaves_no_user_or_row(self):
        self.admin.policy_set = mock.Mock(side_effect=RuntimeError("boom"))
        with self.assertRaises(RuntimeError):
            machine_senders.add_sender(self.feed, "ops", admin=self.admin)
        self.assertEqual(self.admin.users, {})
        self.assertFalse(PushSender.objects.exists())

    def test_deleting_the_feed_revokes_its_senders(self):
        admin = self.admin
        with mock.patch.object(machine_senders, "get_admin", return_value=admin):
            machine_senders.add_sender(self.feed, "a", admin=admin)
            machine_senders.add_sender(self.feed, "b", admin=admin)
            self.feed.delete()
        self.assertEqual(admin.users, {})
        self.assertEqual(PushSenderRevoked.objects.count(), 2)

    def test_rclone_config_uses_public_endpoint_and_region(self):
        with override_settings(MINIO_PUBLIC_ENDPOINT="s3.example.org", MINIO_PUBLIC_ENDPOINT_USE_SSL=True):
            text = machine_senders.rclone_config(self.feed, "ops", "AK", "SK")
        self.assertIn("endpoint = https://s3.example.org", text)
        self.assertIn("region = us-east-1", text)
        self.assertIn("incoming/test-org/wrf/", text)

    def test_rclone_config_names_the_senders_destination(self):
        import configparser

        with override_settings(MINIO_PUBLIC_ENDPOINT_USE_SSL=True):
            text = machine_senders.rclone_config(self.feed, "ops", "AK", "SK")
        section = configparser.ConfigParser()
        section.read_string(text)
        prefix = machine_senders.sender_policy(self.feed)["Statement"][0]["Resource"][0]
        self.assertEqual(f"arn:aws:s3:::{section['georiva']['georiva_dest']}/*", prefix)

    def test_rclone_config_allows_http_only_while_the_endpoint_is_plain_http(self):
        with override_settings(MINIO_PUBLIC_ENDPOINT="10.0.0.5:9000", MINIO_PUBLIC_ENDPOINT_USE_SSL=False):
            text = machine_senders.rclone_config(self.feed, "ops", "AK", "SK")
        self.assertIn("endpoint = http://10.0.0.5:9000", text)
        self.assertIn("georiva_allow_http = true", text)
        with override_settings(MINIO_PUBLIC_ENDPOINT_USE_SSL=True):
            text = machine_senders.rclone_config(self.feed, "ops", "AK", "SK")
        self.assertNotIn("georiva_allow_http", text)


class SenderViewTests(TestCase):
    def setUp(self):
        self.admin = FakeAdmin()
        patcher = mock.patch.object(machine_senders, "get_admin", return_value=self.admin)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.feed = _feed()
        self.manager = User.objects.create_user("mgr", password="pw", is_staff=True)
        self.manager.user_permissions.add(
            Permission.objects.get(codename="manage_push_senders"),
            Permission.objects.get(codename="access_admin"),
        )
        join_org(self.manager)
        self.viewer = User.objects.create_user("viewer", password="pw", is_staff=True)
        self.viewer.user_permissions.add(Permission.objects.get(codename="access_admin"))
        join_org(self.viewer)
        dial_org(self.client)

    def _add_url(self):
        return f"/admin/push-feeds/{self.feed.pk}/senders/add/"

    def test_add_shows_secret_once(self):
        self.client.force_login(self.manager)
        response = self.client.post(self._add_url(), {"label": "ops"})
        self.assertEqual(response.status_code, 200)
        (secret,) = self.admin.users.values()
        self.assertContains(response, secret)
        self.assertContains(response, "region = us-east-1")
        page = self.client.get(f"/admin/push-feeds/{self.feed.pk}/senders/")
        self.assertNotContains(page, secret)
        self.assertContains(page, PushSender.objects.get().access_key)

    def test_add_says_the_sending_machine_must_reach_the_endpoint(self):
        self.client.force_login(self.manager)
        with override_settings(MINIO_PUBLIC_ENDPOINT="10.0.0.5:9000"):
            response = self.client.post(self._add_url(), {"label": "ops"})
        self.assertContains(response, "The sending machine must reach 10.0.0.5:9000")

    def test_rotate_and_revoke(self):
        self.client.force_login(self.manager)
        sender, old = machine_senders.add_sender(self.feed, "ops", admin=self.admin)
        base = f"/admin/push-feeds/{self.feed.pk}/senders/{sender.pk}"
        response = self.client.post(f"{base}/rotate/")
        self.assertContains(response, self.admin.users[sender.access_key])
        self.assertNotEqual(self.admin.users[sender.access_key], old)
        self.client.post(f"{base}/revoke/")
        self.assertEqual(self.admin.users, {})

    def test_user_without_permission_gets_403_and_no_buttons(self):
        sender, _ = machine_senders.add_sender(self.feed, "ops", admin=self.admin)
        self.client.force_login(self.viewer)
        page = self.client.get(f"/admin/push-feeds/{self.feed.pk}/senders/")
        self.assertEqual(page.status_code, 200)
        self.assertNotContains(page, "Add sender")
        self.assertNotContains(page, "Rotate")
        self.assertNotContains(page, "Revoke")
        base = f"/admin/push-feeds/{self.feed.pk}/senders"
        self.assertEqual(self.client.post(f"{base}/add/", {"label": "x"}).status_code, 403)
        self.assertEqual(self.client.post(f"{base}/{sender.pk}/rotate/").status_code, 403)
        self.assertEqual(self.client.post(f"{base}/{sender.pk}/revoke/").status_code, 403)
        self.assertEqual(PushSender.objects.count(), 1)

    def test_other_organisations_feed_is_not_reachable(self):
        other = _feed(org="other-org", slug="gfs")
        self.client.force_login(self.manager)
        response = self.client.post(f"/admin/push-feeds/{other.pk}/senders/add/", {"label": "x"})
        self.assertEqual(response.status_code, 404)

    def _deliver(self, sender, name, version, **kwargs):
        return Delivery.receive(
            push_feed=self.feed,
            filename=name,
            file_path=f"o/c/{name}",
            push_sender=sender,
            sender_version=version,
            **kwargs,
        )

    def _sender_row(self, sender):
        from lxml import html

        page = self.client.get(f"/admin/push-feeds/{self.feed.pk}/senders/")
        (row,) = html.fromstring(page.content).xpath(f'//tr[td/code="{sender.access_key}"]')
        return " ".join(row.text_content().split())

    def test_a_senders_row_shows_its_last_seen_version(self):
        sender, _ = machine_senders.add_sender(self.feed, "ops", admin=self.admin)
        self._deliver(sender, "a.nc", "0.9.0")
        self._deliver(sender, "b.nc", sender_version.served())
        self.client.force_login(self.viewer)
        row = self._sender_row(sender)
        self.assertIn(f"georiva-push {sender_version.served()}", row)
        self.assertNotIn("Outdated", row)

    def test_an_outdated_sender_is_flagged(self):
        sender, _ = machine_senders.add_sender(self.feed, "ops", admin=self.admin)
        self._deliver(sender, "a.nc", "0.9.0")
        self.client.force_login(self.viewer)
        row = self._sender_row(sender)
        self.assertIn("georiva-push 0.9.0", row)
        self.assertIn(f"Outdated: this instance serves {sender_version.served()}", row)

    def test_a_sender_on_another_client_shows_no_version(self):
        sender, _ = machine_senders.add_sender(self.feed, "rclone", admin=self.admin)
        self._deliver(sender, "a.nc", "0.9.0")
        self._deliver(sender, "b.nc", "")  # since moved to rclone
        self.client.force_login(self.viewer)
        row = self._sender_row(sender)
        self.assertNotIn("georiva-push", row)
        self.assertNotIn("Outdated", row)

    def test_a_persons_retry_of_a_senders_delivery_does_not_hide_its_version(self):
        sender, _ = machine_senders.add_sender(self.feed, "ops", admin=self.admin)
        self._deliver(sender, "a.nc", "0.9.0")
        self._deliver(sender, "a.nc", "", sent_by=self.manager)
        self.client.force_login(self.viewer)
        self.assertIn("georiva-push 0.9.0", self._sender_row(sender))

    def test_warning_while_endpoint_is_plain_http(self):
        self.client.force_login(self.manager)
        with override_settings(MINIO_PUBLIC_ENDPOINT_USE_SSL=False):
            self.assertContains(self.client.get(f"/admin/push-feeds/{self.feed.pk}/senders/"), "plain HTTP")
        with override_settings(MINIO_PUBLIC_ENDPOINT_USE_SSL=True):
            self.assertNotContains(self.client.get(f"/admin/push-feeds/{self.feed.pk}/senders/"), "plain HTTP")


@tag("integration")
class SenderAgainstSiloTests(TestCase):
    """The service end to end against the dev silo; skips when it isn't reachable."""

    def _admin(self):
        try:
            admin = machine_senders.get_admin()
            admin.user_list()
        except Exception:
            self.skipTest("silo is not reachable")
        return admin

    @staticmethod
    def _quietly(remove, name):
        """Clean up after a test that stopped half way; one that passed has removed ``name`` itself."""
        with contextlib.suppress(MinioAdminException):
            remove(name)

    def test_a_sender_whose_user_is_already_gone_can_be_revoked(self):
        admin = self._admin()
        # Made without add_sender: a policy is named by the feed's id, which a
        # feed of the running app may have too.
        access_key = f"snd-{uuid.uuid4().hex[:16]}"
        admin.user_add(access_key, uuid.uuid4().hex)
        admin.user_remove(access_key)
        sender = PushSender.objects.create(push_feed=_feed(), label="ops", access_key=access_key)
        machine_senders.revoke_sender(sender, admin=admin)
        self.assertFalse(PushSender.objects.filter(pk=sender.pk).exists())

    def test_sender_uploads_inside_its_area_only_and_is_cut_off_by_revoke(self):
        from urllib.parse import urlparse

        from minio import Minio

        admin = self._admin()
        suffix = uuid.uuid4().hex[:6]
        feed = _feed(org=f"sp{suffix}", slug="wrf")
        parsed = urlparse(settings.AWS_S3_ENDPOINT_URL)
        purge_silo_prefix_on_cleanup(self, silo_root_client(), f"sp{suffix}")
        # A real feed's policy is named push-feed-<id>, and this feed's id may be a real one's in
        # the running app: under its own name the test would replace that policy, then remove it.
        policy = f"test-sender-{suffix}"
        patcher = mock.patch.object(machine_senders, "policy_name", return_value=policy)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.addCleanup(self._quietly, admin.policy_remove, policy)
        sender, secret = machine_senders.add_sender(feed, "ops", admin=admin)
        self.addCleanup(self._quietly, admin.user_remove, sender.access_key)
        client = Minio(
            parsed.netloc,
            access_key=sender.access_key,
            secret_key=secret,
            secure=parsed.scheme == "https",
            region=machine_senders.SENDER_REGION,
        )
        bucket = get_bucket_config()[BucketType.INCOMING]["name"]
        prefix = feed.catalog.storage_prefix
        client.put_object(bucket, f"{prefix}/a.nc", io.BytesIO(b"abc"), 3)
        with self.assertRaises(S3Error) as ctx:
            client.put_object(bucket, f"sp{suffix}/other/a.nc", io.BytesIO(b"abc"), 3)
        self.assertEqual(ctx.exception.code, "AccessDenied")

        new = machine_senders.rotate_sender(sender, admin=admin)
        with self.assertRaises(S3Error):
            client.put_object(bucket, f"{prefix}/b.nc", io.BytesIO(b"abc"), 3)
        client = Minio(
            parsed.netloc,
            access_key=sender.access_key,
            secret_key=new,
            secure=parsed.scheme == "https",
            region=machine_senders.SENDER_REGION,
        )
        client.put_object(bucket, f"{prefix}/c.nc", io.BytesIO(b"abc"), 3)

        feed.delete()
        with self.assertRaises(S3Error):
            client.put_object(bucket, f"{prefix}/d.nc", io.BytesIO(b"abc"), 3)
