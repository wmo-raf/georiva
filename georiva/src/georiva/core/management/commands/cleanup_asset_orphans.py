"""
Delete orphaned raster/visual objects from the assets bucket — files no live
``Asset.href`` references (see ``core.storage.asset_cleanup``). The usual cause is a
re-derivation that rewrote an asset's href in place (e.g. a filename-scheme
change) and left the old object behind.

Safe by default:
  * previews only — pass ``--apply`` to actually delete;
  * a scope is required — ``--catalog`` (optionally with ``--collection``),
    ``--prefix`` or the explicit ``--all``, so an accidental bare run can't
    sweep the whole bucket;
  * only known asset object types are ever removed — legacy ``.json`` metadata
    sidecars (pre-ADR-0024) and any other non-asset files are left untouched;
  * an object written in the last 24 hours (``SWEEP_MARGIN``) is left alone: the
    transaction recording it may still be open (ADR 0032);
  * each object is checked again just before it goes, and only the write that was
    checked is deleted: a key written again meanwhile is kept;
  * a folder storage would not list is not taken for an empty one: the rest is swept,
    and the command ends with an error naming it.

``--all`` also looks in the bucket itself for the folders of collections that were
deleted, under each organisation. There, and under ``--prefix``, only files laid out
as a collection's assets are removed. A folder that is no organisation's is named
and left alone.

Examples::

    georiva cleanup_asset_orphans --catalog chirps --collection chirps-monthly
    georiva cleanup_asset_orphans --org kenya --catalog chirps --apply
    georiva cleanup_asset_orphans --prefix kenya/chirps/deleted-collection
    georiva cleanup_asset_orphans --all --apply

Catalog slugs are unique per organisation, so ``--catalog`` alone may match
catalogs in several organisations. Each is scanned under its own ``{org}/``
prefix; pass ``--org`` to narrow to one.
"""

from collections import Counter
from datetime import timedelta

from django.core.management.base import BaseCommand, CommandError
from django.utils import timezone

from georiva.core.models import Asset, Collection
from georiva.core.storage import storage
from georiva.core.storage.asset_cleanup import (
    DELETABLE_EXTENSIONS,
    DELETE,
    SKIP_RECENT,
    SWEEP_MARGIN,
    deletion_verdict,
    is_asset_of_folder,
    is_collection_folder,
    select_orphan_objects,
)
from georiva.core.storage.asset_location import local_q
from georiva.organisations.models import Organisation

#: Objects re-checked by one query of the live hrefs, just before they go.
BATCH_SIZE = 100

#: Folders that could not be listed the closing error names; each is written out as it is met.
NAMED_AT_MOST = 5


class Command(BaseCommand):
    help = (
        "Delete orphaned raster/visual objects from the assets bucket "
        "(files no Asset.href references). Previews unless --apply is given."
    )

    def add_arguments(self, parser):
        parser.add_argument(
            "--org",
            metavar="SLUG",
            help="Scope to one organisation (by slug).",
        )
        parser.add_argument(
            "--catalog",
            metavar="SLUG",
            help="Scope to one catalog (by slug). Not unique across organisations.",
        )
        parser.add_argument(
            "--collection",
            metavar="SLUG",
            help="Scope to one collection slug (within --catalog).",
        )
        parser.add_argument(
            "--all",
            action="store_true",
            dest="all_catalogs",
            help="Sweep every catalog, and the folders of deleted collections.",
        )
        parser.add_argument(
            "--prefix",
            metavar="ORG/CATALOG/COLLECTION",
            help="Sweep the folder of one collection that was deleted. Stands alone.",
        )
        parser.add_argument(
            "--apply",
            action="store_true",
            help="Actually delete. Without it, orphans are only listed.",
        )

    def handle(self, *args, **options):
        apply = options["apply"]
        self.unlisted = []
        if options["prefix"] is not None:
            owned, unowned = [], [self._prefix_without_a_collection(options)]
        else:
            owned, unowned = self._folders(options)

        totals = Counter()
        for folder in owned:
            self._sweep(folder, totals, apply=apply)
        for folder in unowned:
            self._sweep(folder, totals, apply=apply, owned=False)

        verb = "Deleted" if apply else "Would delete"
        prefixnote = "" if apply else " [DRY RUN — pass --apply to delete]"
        self.stdout.write(
            self.style.SUCCESS(
                f"{verb} {totals['orphans']} orphan object(s), "
                f"{totals['bytes']} bytes across {len(owned)} collection(s)"
                f"{f' and {len(unowned)} folder(s) without one' if unowned else ''}."
                f"{prefixnote}"
            )
        )
        if totals[SKIP_RECENT]:
            hours = SWEEP_MARGIN // timedelta(hours=1)
            self.stdout.write(
                f"Kept {totals[SKIP_RECENT]} unreferenced object(s) written in the last {hours} hours: "
                "the rows naming them may still be on their way. Run this again later."
            )
        failures = [self._unlisted_in_words()] if self.unlisted else []
        if totals["failed"]:
            failures.append(f"{totals['failed']} object(s) could not be checked or deleted")
        if failures:
            raise CommandError(f"{'; '.join(failures)}; run this again.")

    def _not_listed(self, path: str, error: Exception) -> None:
        """A folder storage would not list: what it holds is not known, which is not that it holds nothing."""
        self.unlisted.append(path or "the bucket's root")
        self.stderr.write(f"  could not list {self.unlisted[-1]}: {error}")

    def _unlisted_in_words(self) -> str:
        more = len(self.unlisted) - NAMED_AT_MOST
        named = ", ".join(self.unlisted[:NAMED_AT_MOST]) + (f" and {more} more" if more > 0 else "")
        return f"{len(self.unlisted)} folder(s) could not be listed: {named}"

    def _folders(self, options) -> tuple[list[str], list[str]]:
        """The folders in scope: those of collections, and those a deleted collection left."""
        catalog, collection = options["catalog"], options["collection"]
        if not catalog and not options["all_catalogs"]:
            raise CommandError(
                "Refusing to scan the whole bucket without a scope. "
                "Pass --catalog SLUG (optionally --collection SLUG), --prefix ORG/CATALOG/COLLECTION, or --all."
            )

        # A scope naming a catalog or a collection is that one's alone. Listed before the
        # collections are read, so that one made in between is known.
        everything = not catalog and not collection
        stored = self._stored_folders(options["org"]) if everything else []

        collections = Collection.objects.select_related("catalog__organisation")
        if options["org"]:
            collections = collections.filter(catalog__organisation__slug=options["org"])
        if catalog:
            collections = collections.filter(catalog__slug=catalog)
        if collection:
            collections = collections.filter(slug=collection)
        owned = [f"{coll.catalog.storage_prefix}/{coll.slug}" for coll in collections]
        unowned = sorted(set(stored) - set(owned))
        if not owned and not unowned and not self.unlisted:
            raise CommandError(
                "No collections matched the given scope. "
                "For one that was deleted, pass --prefix ORG/CATALOG/COLLECTION, or --all."
            )
        return owned, unowned

    def _stored_folders(self, org: str | None) -> list[str]:
        """Every collection's folder the bucket holds, whether or not the collection still exists.

        Under an organisation only: everything we write here is filed under one, so
        what is not may be anything's.
        """
        assets = storage.assets
        organisations = set(Organisation.objects.values_list("slug", flat=True))
        folders = []
        for root in assets.list_directories(on_error=self._not_listed):
            if org and root != org:
                continue
            if root not in organisations:
                self.stdout.write(f"{root}: not an organisation, left alone")
                continue
            for catalog in assets.list_directories(root, on_error=self._not_listed):
                found = assets.list_directories(catalog, on_error=self._not_listed)
                folders.extend(folder for folder in found if is_collection_folder(folder))
        return folders

    def _prefix_without_a_collection(self, options) -> str:
        """``--prefix``, once it is known to be one collection's folder and no collection's now."""
        if options["all_catalogs"] or options["org"] or options["catalog"] or options["collection"]:
            raise CommandError("--prefix stands alone: it already names the organisation, catalog and collection.")

        prefix = options["prefix"].removesuffix("/")
        if not is_collection_folder(prefix):
            raise CommandError(
                f"{options['prefix']!r} is not one collection's folder. "
                "Pass ORG/CATALOG/COLLECTION, no more and no less."
            )
        org, catalog, collection = prefix.split("/")
        # Whatever the case: on some filesystems the two are one folder.
        if Collection.objects.filter(
            catalog__organisation__slug__iexact=org, catalog__slug__iexact=catalog, slug__iexact=collection
        ).exists():
            raise CommandError(
                f"The collection {prefix} still exists. "
                f"Pass --org {org} --catalog {catalog} --collection {collection} instead."
            )
        if Asset.objects.filter(href__istartswith=f"{prefix}/").exists():
            raise CommandError(f"Assets still name files under {prefix}, so it is in use. Nothing was deleted.")
        return prefix

    def _sweep(self, prefix: str, totals: Counter, *, apply: bool, owned: bool = True) -> None:
        """Delete, or only list, the orphans under one collection's folder.

        Without a collection to own it (``owned``), only what is laid out as an asset is one.
        """
        # Remote hrefs are upstream URLs, never keys here: neither live nor
        # orphaned (ADR 0043 §8).
        live = set(Asset.objects.filter(local_q(), href__startswith=f"{prefix}/").values_list("href", flat=True))
        objects = storage.assets.list_keys(prefix, on_error=self._not_listed)
        # Only a first cut, from what the listing saw: each is asked about again before it goes.
        candidates = sorted(select_orphan_objects(objects, live, DELETABLE_EXTENSIONS))
        if not owned:
            candidates = [path for path in candidates if is_asset_of_folder(path, prefix)]
        if not candidates:
            return

        whose = "" if owned else "no collection, "
        self.stdout.write(f"{prefix}: {whose}{len(objects)} objects, {len(live)} live, {len(candidates)} unreferenced")
        for start in range(0, len(candidates), BATCH_SIZE):
            self._sweep_batch(candidates[start : start + BATCH_SIZE], totals, apply=apply)

    def _sweep_batch(self, paths: list[str], totals: Counter, *, apply: bool) -> None:
        """Re-check ``paths`` and delete those that are still orphans.

        The order is the guard: which write each key holds, then the hrefs that are live, then a delete of that write
        and no other. A write that lands after the first step is another version, so it is kept whether or not its row
        is there yet; one that landed before it is recent, or its row is seen in the second.
        """
        written = {}
        for path in paths:
            try:
                written[path] = (storage.assets.version_of(path), storage.assets.written_at(path))
            except Exception as error:
                self._failed(path, error, totals)
        live = set(Asset.objects.filter(href__in=list(written)).values_list("href", flat=True))

        for path, (version, modified) in written.items():
            verdict = deletion_verdict(path, live, modified, timezone.now(), SWEEP_MARGIN)
            if verdict != DELETE:
                totals[verdict] += 1
                continue
            size = _safe_size(path)
            if not apply:
                self.stdout.write(f"  would delete {path} ({size} bytes)")
            else:
                try:
                    if not storage.assets.delete_if_version(path, version):
                        self.stdout.write(f"  kept {path}: written again, or gone, since it was checked")
                        continue
                except Exception as error:
                    self._failed(path, error, totals)
                    continue
                self.stdout.write(f"  deleted {path}")
            totals["orphans"] += 1
            totals["bytes"] += size

    def _failed(self, path: str, error: Exception, totals: Counter) -> None:
        totals["failed"] += 1
        self.stderr.write(f"  failed {path}: {error}")


def _safe_size(path: str) -> int:
    try:
        return storage.assets.size(path)
    except Exception:
        return 0
