"""A change of Download access rewrites the assets bucket policy (ADR 0057 §6).

Any save of a catalog, collection or variable that moves a denied prefix (its
setting, its slug, or where it sits) is measured first and refused when the
policy would no longer fit, so neither the setting nor the policy changes. A save
that passes rewrites the policy once its transaction commits, on
``georiva-default``.

A queryset ``update()`` bypasses this, as it bypasses every signal: change
Download access through ``save()``.
"""

from django.conf import settings
from django.db import transaction
from django.db.models.signals import pre_save

from georiva.downloads.bucket_policy import PREFIX_FIELDS, measure_change


def _dispatch_rewrite():
    from georiva.downloads.tasks import rewrite_assets_bucket_policy

    rewrite_assets_bucket_policy.delay()


def measure_and_schedule_rewrite(sender, instance, raw=False, update_fields=None, **kwargs):
    if raw:
        return
    if measure_change(instance, update_fields) and settings.GEORIVA_STORAGE_BACKEND == "s3":
        transaction.on_commit(_dispatch_rewrite)


def connect():
    for model in PREFIX_FIELDS:
        pre_save.connect(measure_and_schedule_rewrite, sender=model, dispatch_uid=f"download-policy-{model.__name__}")
