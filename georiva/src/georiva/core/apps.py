import logging
from functools import partial

from django.apps import AppConfig
from django.db import transaction
from django.db.models.signals import post_delete, post_save, pre_delete

logger = logging.getLogger(__name__)


def on_variable_save(sender, instance, **kwargs):
    """Publish what Titiler draws the variable with, once the save commits.

    One switched off, which is asked of its row, has its render config and its
    Remote assets dropped instead. Its data versions stay: they draw nothing by
    themselves, and are right if it is switched back on."""
    from georiva.core.machine_plane.data_versions import publish_drawn_assets
    from georiva.core.machine_plane.palette_cache import warm_variable_on_commit

    # The hashes first: Titiler reads them on every tile of a variable it can render.
    transaction.on_commit(partial(publish_drawn_assets, instance, versions_if_missing=True), robust=True)
    warm_variable_on_commit(instance.pk)


def on_catalog_save(sender, instance, **kwargs):
    """A catalog's clip mode or boundary may have changed: re-warm every variable under it.

    The display boundary rides in each variable's render config (ADR 0038), so
    the catalog is the one row whose edit changes how many variables draw. Cheap
    when nothing relevant changed — a handful of Redis writes — and a catalog
    with no variables yet has nothing to warm.
    """
    from georiva.core.machine_plane.palette_cache import warm_catalog_on_commit

    warm_catalog_on_commit(instance.pk)


def on_style_change(sender, instance, **kwargs):
    """A style was saved or deleted: re-warm its variable's render config.

    Styles are variable-owned rows, so no fan-out is needed — and because the
    stops snapshot lives on this very row, an edit made anywhere (admin,
    shell, API) lands here, closing the old gap where stop edits outside
    Wagtail never re-warmed. Warming writes the per-style keys and the
    styleless alias together (ADR 0023), which is also what rewrites the alias
    on a default flip: ``promote_to_default`` saves the promoted row, and this
    handler re-derives the alias from whoever is default once that commits. On
    delete the variable may itself be mid-cascade; a vanished variable has
    nothing to warm.
    """
    from georiva.core.machine_plane.palette_cache import warm_variable_on_commit

    warm_variable_on_commit(instance.variable_id)


def on_style_delete(sender, instance, **kwargs):
    """A deleted style's segmented key must not outlive it until the next
    sweep — re-warming alone rewrites the survivors but never removes."""
    from georiva.core.machine_plane.palette_cache import prune_style

    prune_style(instance)
    on_style_change(sender, instance, **kwargs)


def on_variable_delete(sender, instance, **kwargs):
    """A deleted variable's render config must not outlive it until the next
    sweep — the old missing-delete-signal gap."""
    from georiva.core.machine_plane import data_versions
    from georiva.core.machine_plane.palette_cache import prune_variable
    from georiva.core.machine_plane.remote_assets import withdraw_variable

    prune_variable(instance)
    withdraw_variable(instance)
    data_versions.withdraw_variable(instance)


def on_asset_save(sender, instance, **kwargs):
    """Keep Titiler's word current on where a Remote asset is (ADR 0043 §3) and which data an asset holds (#1080)."""
    from georiva.core.machine_plane.data_versions import publish_asset_on_commit
    from georiva.core.machine_plane.remote_assets import publish_asset

    publish_asset(instance)
    publish_asset_on_commit(instance)


def before_asset_delete(sender, instance, **kwargs):
    from georiva.core.machine_plane.data_versions import withdraw_asset_on_commit

    withdraw_asset_on_commit(instance)


def on_asset_delete(sender, instance, **kwargs):
    from georiva.core.machine_plane.remote_assets import withdraw_asset

    withdraw_asset(instance)


def _put_keep(bucket, path):
    try:
        bucket.save(path, b"")
        logger.info("Created .keep: %s", path)
    except Exception as e:
        logger.warning("Could not create .keep at %s: %s", path, e)


def _delete_keep(bucket, path):
    try:
        bucket.delete(path)
        logger.info("Deleted .keep: %s", path)
    except Exception as e:
        logger.warning("Could not delete .keep at %s: %s", path, e)


def _sync_keep_for_collection(collection):
    """Create or remove the incoming/.keep for a collection based on whether
    it has any linked DataFeeds. Automated collections (with a feed) don't
    use the manual dropzone, so no .keep is needed there."""
    from georiva.core.storage import BucketType, storage

    bucket = storage.bucket(BucketType.INCOMING)
    keep_path = f"{collection.catalog.storage_prefix}/{collection.slug}/.keep"

    if collection.feed_links.exists():
        _delete_keep(bucket, keep_path)
    else:
        _put_keep(bucket, keep_path)


def collection_post_save(sender, instance, created, **kwargs):
    _sync_keep_for_collection(instance)


def reindex_catalog_for_collection(sender, instance, **kwargs):
    """Reindex a collection's parent catalog so the admin header search stays
    in sync with the catalog's denormalized ``get_collection_names`` field."""
    from wagtail.search import index as search_index

    catalog = getattr(instance, "catalog", None)
    if catalog is not None:
        try:
            search_index.insert_or_update_object(catalog)
        except Exception as e:  # pragma: no cover - indexing must never break saves
            logger.warning("Could not reindex catalog %s: %s", catalog, e)


def data_feed_collection_link_saved(sender, instance, **kwargs):
    """Fired when a DataFeedCollectionLink is created or updated."""
    _sync_keep_for_collection(instance.collection)


def data_feed_collection_link_deleted(sender, instance, **kwargs):
    """Fired when a DataFeedCollectionLink is deleted."""
    _sync_keep_for_collection(instance.collection)


def disable_admin_copy():
    """Switch off the Copy action on every Wagtail ``ModelViewSet`` (#285).

    The generic copy view binds the submitted form to the *source* row, so a
    "copy" renames and overwrites the original and no second row is created.
    Setting it on the base class covers our viewsets, snippet viewsets, Wagtail's
    own users and sites, and any plugin viewset, rather than each one remembering
    to opt out. Page copy is a separate implementation and is not touched.

    Copy stays off until a working one exists. A viewset that opts back in must
    detach the row (clear its pk, re-parent modelcluster children, vary unique
    fields) before saving, and ``core/tests/test_admin_copy_disabled.py`` will
    need its exemption updated to match.
    """
    from wagtail.admin.viewsets.model import ModelViewSet

    ModelViewSet.copy_view_enabled = False


class CoreConfig(AppConfig):
    default_auto_field = "django.db.models.BigAutoField"
    name = "georiva.core"
    label = "georivacore"
    verbose_name = "GeoRIVA Core"

    def ready(self):
        disable_admin_copy()

        from georiva.config.admin_locale import use_admin_defaults

        use_admin_defaults()

        from georiva.sources.tasks import (
            delete_data_feed_periodic_task,
            update_collection_data_feed_periodic_task,
            update_link_data_feed_periodic_task,
        )

        from . import checks  # noqa: F401  (registers the system checks)
        from .models import Asset, Collection, Item, Variable
        from .models.visualization import VariableStyle

        post_save.connect(update_collection_data_feed_periodic_task, sender=Collection)
        post_save.connect(collection_post_save, sender=Collection)

        # Keep the parent catalog's search index fresh as collections change,
        # so the admin header search can match a catalog by collection name.
        post_save.connect(reindex_catalog_for_collection, sender=Collection)
        post_delete.connect(reindex_catalog_for_collection, sender=Collection)

        # When a collection is linked/unlinked from a DataFeed:
        # keep the incoming/.keep in sync and recalculate the PeriodicTask interval
        # (a saved link does the latter itself, in `DataFeedCollectionLink.save`).
        from georiva.sources.models import DataFeed, DataFeedCollectionLink

        post_save.connect(data_feed_collection_link_saved, sender=DataFeedCollectionLink)
        post_delete.connect(data_feed_collection_link_deleted, sender=DataFeedCollectionLink)
        post_delete.connect(update_link_data_feed_periodic_task, sender=DataFeedCollectionLink)
        # Sent for the base row whatever the feed's species and however it is deleted.
        post_delete.connect(delete_data_feed_periodic_task, sender=DataFeed)

        from .models import Catalog

        post_save.connect(on_catalog_save, sender=Catalog)

        # Whatever deletes a boundary, the catalogs clipped to it remember which it was.
        from adminboundarymanager.models import AdminBoundary

        from .boundaries import remember_lost_boundary

        pre_delete.connect(remember_lost_boundary, sender=AdminBoundary)
        post_save.connect(on_variable_save, sender=Variable)
        post_delete.connect(on_variable_delete, sender=Variable)
        post_save.connect(on_style_change, sender=VariableStyle)
        post_delete.connect(on_style_delete, sender=VariableStyle)

        # A published asset's object follows its row out once the delete
        # commits (ADR 0032).
        from .storage.asset_deletion import on_asset_deleted

        post_delete.connect(on_asset_deleted, sender=Asset)
        post_save.connect(on_asset_save, sender=Asset)
        post_delete.connect(on_asset_delete, sender=Asset)
        pre_delete.connect(before_asset_delete, sender=Asset)

        # A collection's extent follows its items, once per transaction and after it (#1074).
        from .extent_recalculation import request_recalculation

        post_delete.connect(request_recalculation, sender=Item)

        # What an Item says of its Assets follows one that goes and leaves it (#1074).
        from .grids import asset_deleted

        post_delete.connect(asset_deleted, sender=Asset)
