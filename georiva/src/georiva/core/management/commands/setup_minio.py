"""
Management command to configure GeoRiva's MinIO/S3 buckets.

Sets up:
    georiva-incoming   → Redis notifications (triggers ingestion), versioned; old
                         versions and bare delete markers expire after a day
    georiva-sources    → Redis notifications (triggers ingestion)
    georiva-archive    → no notifications, private
    georiva-assets     → public read access (serves processed data), except under
                         every restricted prefix (ADR 0057 §6)
    georiva-publications → no notifications, private (re-exported for foreign readers)
    georiva-quarantine   → no notifications, private, objects expire after 30 days

A step that fails is reported and the rest carry on, except versioning and the
lifecycle rules of a versioned bucket: if any of those fails, the command exits
non-zero once every bucket is set up (#776). A source file's cleanup is only
exact on a versioned incoming (#773).

Usage:
    python manage.py setup_minio
"""

import json

import boto3
from botocore.exceptions import ClientError
from django.conf import settings
from django.core.management.base import BaseCommand, CommandError

# Bucket-specific configuration
BUCKET_CONFIGS = {
    # Versioned so a source file's cleanup deletes the very write it ingested
    # (#773): a sender's byte-identical re-delivery is another version, untouched.
    # Every other delete here (a quarantine move, a .keep) leaves an old version
    # and a delete marker behind, which the lifecycle rule expires.
    "incoming": {
        "public_read": False,
        "notify_on_create": True,
        "versioned": True,
        "description": "User-uploaded raw data",
    },
    "sources": {
        "public_read": False,
        "notify_on_create": True,
        "description": "Plugin-collected data",
    },
    "staging": {
        "public_read": False,
        "notify_on_create": True,
        # Separate notification target → separate Redis list → staging consumer.
        "notify_arn_setting": "MINIO_STAGING_REDIS_ARN",
        "description": "Raw inputs held for derivation (not served)",
    },
    "archive": {
        "public_read": False,
        "notify_on_create": False,
        "description": "Raw data preservation",
    },
    # Anyone may read, except under the prefixes Download access restricts: the
    # policy is generated from the database (``georiva.downloads.bucket_policy``).
    "assets": {
        "public_read": True,
        "download_access_policy": True,
        "notify_on_create": False,
        "description": "Processed datasets (public)",
    },
    "zarr": {
        "public_read": False,
        "notify_on_create": False,
        "description": "Zarr stores for ingestion output (private)",
    },
    # No notifications: these objects are GeoRiva's own output, and a
    # notification would hand them straight back to the ingestion consumer.
    # Private: readers are internal services holding credentials, not browsers.
    "publications": {
        "public_read": False,
        "notify_on_create": False,
        "description": "Data re-exported for a foreign reader (private)",
    },
    # Rejected deliveries wait here under their original key (ADR 0034). No
    # notifications, so a turned-away file is never ingested; the expiry rule
    # is what stops the bucket growing without bound.
    "quarantine": {
        "public_read": False,
        "notify_on_create": False,
        "expiry_days": 30,
        "description": "Rejected deliveries awaiting Retry (private, expires)",
    },
}


class Command(BaseCommand):
    help = "Configure GeoRiva MinIO buckets, policies, and notifications"

    def add_arguments(self, parser):
        parser.add_argument(
            "--dry-run",
            action="store_true",
            help="Show what would be done without making changes",
        )

    def handle(self, *args, **options):
        dry_run = options["dry_run"]

        if settings.GEORIVA_STORAGE_BACKEND != "s3":
            self.stdout.write(
                self.style.WARNING(f"Skipping: GEORIVA_STORAGE_BACKEND is '{settings.GEORIVA_STORAGE_BACKEND}'")
            )
            return

        self.stdout.write("Connecting to MinIO/S3...")

        s3 = boto3.client(
            "s3",
            endpoint_url=settings.AWS_S3_ENDPOINT_URL,
            aws_access_key_id=settings.AWS_ACCESS_KEY_ID,
            aws_secret_access_key=settings.AWS_SECRET_ACCESS_KEY,
            region_name=settings.AWS_S3_REGION_NAME,
        )

        buckets = getattr(settings, "GEORIVA_BUCKETS", {})

        # ARN format MinIO prints on startup when Redis target is configured:
        # arn:minio:sqs::<IDENTIFIER>:redis
        # IDENTIFIER must match MINIO_NOTIFY_REDIS_ENABLE_<IDENTIFIER> in docker-compose.
        redis_arn = getattr(settings, "MINIO_REDIS_ARN", "arn:minio:sqs::primary:redis")

        # Required steps that failed, raised once every bucket has been set up.
        required_failures = []

        for bucket_type, bucket_config in buckets.items():
            config = BUCKET_CONFIGS.get(bucket_type, {})

            bucket_name = bucket_config.get("name")

            self.stdout.write(
                f"\n{'[DRY RUN] ' if dry_run else ''}Setting up: {bucket_name} ({config.get('description', '')})"
            )

            # 1. Ensure bucket exists
            self._ensure_bucket(s3, bucket_name, dry_run)

            # 2. Set bucket policy
            if config.get("download_access_policy"):
                self._set_download_access_policy(s3, bucket_name, dry_run)
            elif config.get("public_read"):
                self._set_public_read_policy(s3, bucket_name, dry_run)
            else:
                self._set_private_policy(s3, bucket_name, dry_run)

            # 3. Configure notifications. A bucket may opt into a different
            #    Redis target (e.g. staging → its own list) via notify_arn_setting.
            if config.get("notify_on_create"):
                arn = redis_arn
                arn_setting = config.get("notify_arn_setting")
                if arn_setting:
                    arn = getattr(settings, arn_setting, redis_arn)
                self._set_redis_notification(s3, bucket_name, arn, dry_run)

            # A versioned bucket cannot do without its versioning or its lifecycle rules.
            required = config.get("versioned")

            # 4. Keep every write apart, where a delete must take one write only.
            if required and not self._enable_versioning(s3, bucket_name, dry_run):
                required_failures.append(f"{bucket_name}: versioning")

            # 5. Expire what is only held for a while.
            #    A versioned bucket needs its rule: without it, old versions pile up.
            if rules := self._lifecycle_rules(bucket_name, config):
                if not self._set_lifecycle(s3, bucket_name, rules, dry_run) and required:
                    required_failures.append(f"{bucket_name}: lifecycle rules")

        if required_failures:
            # Logging alone left a deployment running with #773's race (#776). The entrypoint
            # runs this under ``set -e``, so the container stops, as when MinIO is unreachable.
            raise CommandError(f"MinIO setup failed: {', '.join(required_failures)}")

        self.stdout.write(self.style.SUCCESS("\nMinIO setup complete."))

    # =========================================================================
    # Bucket creation
    # =========================================================================

    def _ensure_bucket(self, s3, bucket_name: str, dry_run: bool):
        try:
            s3.head_bucket(Bucket=bucket_name)
            self.stdout.write(f"  ✓ Bucket exists: {bucket_name}")
        except ClientError:
            if dry_run:
                self.stdout.write(f"  → Would create bucket: {bucket_name}")
            else:
                try:
                    s3.create_bucket(Bucket=bucket_name)
                    self.stdout.write(self.style.SUCCESS(f"  + Created bucket: {bucket_name}"))
                except Exception as e:
                    self.stdout.write(self.style.ERROR(f"  ✗ Failed to create {bucket_name}: {e}"))

    # =========================================================================
    # Bucket policies
    # =========================================================================

    def _set_public_read_policy(self, s3, bucket_name: str, dry_run: bool):
        """Allow public read access (for assets bucket)."""
        policy = {
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Sid": "PublicReadGetObject",
                    "Effect": "Allow",
                    "Principal": "*",
                    "Action": ["s3:GetObject"],
                    "Resource": [f"arn:aws:s3:::{bucket_name}/*"],
                }
            ],
        }

        if dry_run:
            self.stdout.write("  → Would set public read policy")
            return

        try:
            s3.put_bucket_policy(
                Bucket=bucket_name,
                Policy=json.dumps(policy),
            )
            self.stdout.write(self.style.SUCCESS("  ✓ Public read policy set"))
        except Exception as e:
            self.stdout.write(self.style.ERROR(f"  ✗ Failed to set policy: {e}"))

    def _set_download_access_policy(self, s3, bucket_name: str, dry_run: bool):
        """Anonymous read, denied under every restricted prefix (ADR 0057 §6).

        The same document a change of Download access puts, generated from the
        database; never a blanket anonymous read, which would reopen every
        restricted file's direct URL.
        """
        from georiva.downloads.bucket_policy import PolicyTooLarge, apply_assets_policy, restricted_prefixes

        if dry_run:
            denied = len(restricted_prefixes())
            self.stdout.write(f"  → Would set public read policy denying {denied} restricted prefixes")
            return

        try:
            prefixes = apply_assets_policy(s3, bucket_name)
        except PolicyTooLarge as e:
            self.stdout.write(self.style.ERROR(f"  ✗ Restricted-download policy not set, too large: {e}"))
            return
        except Exception as e:
            self.stdout.write(self.style.ERROR(f"  ✗ Failed to set policy: {e}"))
            return
        self.stdout.write(self.style.SUCCESS(f"  ✓ Public read policy set, {len(prefixes)} restricted prefixes denied"))

    def _set_private_policy(self, s3, bucket_name: str, dry_run: bool):
        """Remove any public policy (private bucket)."""
        if dry_run:
            self.stdout.write("  → Would ensure private policy")
            return

        try:
            s3.delete_bucket_policy(Bucket=bucket_name)
            self.stdout.write("  ✓ Private policy set (no public access)")
        except ClientError as e:
            # No policy to delete is fine
            error_code = e.response.get("Error", {}).get("Code", "")
            if error_code in ("NoSuchBucketPolicy", "404"):
                self.stdout.write("  ✓ Already private")
            else:
                self.stdout.write(self.style.ERROR(f"  ✗ Failed to set private policy: {e}"))

    # =========================================================================
    # Lifecycle
    # =========================================================================

    @staticmethod
    def _lifecycle_rules(bucket_name: str, config: dict) -> list[dict]:
        """The bucket's whole lifecycle: S3 takes one configuration per bucket, replacing any before it."""
        rules = []
        if days := config.get("expiry_days"):
            # Every object, ``days`` days after it was written.
            rules.append(
                {
                    "ID": f"GeoRiva-{bucket_name}-expiry",
                    "Status": "Enabled",
                    "Filter": {"Prefix": ""},
                    "Expiration": {"Days": days},
                }
            )
        if config.get("versioned"):
            # A version a day after it stopped being current, and a delete marker
            # once no version is left behind it. A current file never expires.
            rules.append(
                {
                    "ID": f"GeoRiva-{bucket_name}-old-versions",
                    "Status": "Enabled",
                    "Filter": {"Prefix": ""},
                    "NoncurrentVersionExpiration": {"NoncurrentDays": 1},
                    "Expiration": {"ExpiredObjectDeleteMarker": True},
                }
            )
        return rules

    def _set_lifecycle(self, s3, bucket_name: str, rules: list[dict], dry_run: bool) -> bool:
        """Set ``rules`` as the bucket's lifecycle, replacing whatever was set before; False when it could not be."""
        names = ", ".join(rule["ID"] for rule in rules)
        if dry_run:
            self.stdout.write(f"  → Would set lifecycle rules: {names}")
            return True

        try:
            s3.put_bucket_lifecycle_configuration(Bucket=bucket_name, LifecycleConfiguration={"Rules": rules})
        except Exception as e:
            self.stdout.write(self.style.ERROR(f"  ✗ Failed to set lifecycle rules: {e}"))
            return False
        self.stdout.write(self.style.SUCCESS(f"  ✓ Lifecycle rules set: {names}"))
        return True

    # =========================================================================
    # Versioning
    # =========================================================================

    def _enable_versioning(self, s3, bucket_name: str, dry_run: bool) -> bool:
        """Turn versioning on; False when it could not be. It is never turned off here: a
        bucket once versioned can only be suspended."""
        if dry_run:
            self.stdout.write("  → Would enable versioning")
            return True

        try:
            s3.put_bucket_versioning(Bucket=bucket_name, VersioningConfiguration={"Status": "Enabled"})
        except Exception as e:
            self.stdout.write(self.style.ERROR(f"  ✗ Failed to enable versioning: {e}"))
            return False
        try:
            # Read back, not taken on trust: what the bucket reports is what a delete gets.
            status = s3.get_bucket_versioning(Bucket=bucket_name).get("Status")
        except Exception as e:
            self.stdout.write(self.style.ERROR(f"  ✗ Could not read versioning back: {e}"))
            return False
        if status != "Enabled":
            self.stdout.write(self.style.ERROR(f"  ✗ Versioning reads back as {status or 'never enabled'}"))
            return False
        self.stdout.write(self.style.SUCCESS("  ✓ Versioning enabled"))
        return True

    # =========================================================================
    # Redis notifications
    # =========================================================================

    def _set_redis_notification(self, s3, bucket_name: str, redis_arn: str, dry_run: bool):
        """
        Configure S3 event notifications to publish to a MinIO Redis target.

        MinIO maps QueueConfigurations to its internal SQS-style ARNs.
        The redis_arn must match the identifier used in
        MINIO_NOTIFY_REDIS_ENABLE_<IDENTIFIER> (e.g. arn:minio:sqs::primary:redis).

        Triggers on s3:ObjectCreated:* so the ingestion pipeline
        picks up new files in incoming/sources buckets.
        """
        notification_config = {
            "QueueConfigurations": [
                {
                    "Id": f"GeoRiva-{bucket_name}-redis",
                    "QueueArn": redis_arn,
                    "Events": ["s3:ObjectCreated:*"],
                    "Filter": {
                        "Key": {
                            "FilterRules": [
                                {
                                    "Name": "suffix",
                                    "Value": "",
                                }
                            ]
                        }
                    },
                }
            ],
        }

        if dry_run:
            self.stdout.write(f"  → Would set Redis notification → {redis_arn}")
            return

        try:
            s3.put_bucket_notification_configuration(
                Bucket=bucket_name,
                NotificationConfiguration=notification_config,
            )
            self.stdout.write(self.style.SUCCESS(f"  ✓ Redis notification set → {redis_arn}"))
        except Exception as e:
            self.stdout.write(self.style.ERROR(f"  ✗ Failed to set notification: {e}"))
