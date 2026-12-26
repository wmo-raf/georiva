"""
Management command: compute_boundary_stats

Backfills BoundaryZonalStats for existing COG assets.

Usage
-----
# Backfill all variables in a collection (async via Celery)
python manage.py compute_boundary_stats --collection chirps/chirps-monthly

# Single variable, synchronous
python manage.py compute_boundary_stats \\
    --collection chirps/chirps-monthly \\
    --variable precipitation \\
    --sync

# Specific time range
python manage.py compute_boundary_stats \\
    --collection chirps/chirps-monthly \\
    --time-start 2020-01-01 \\
    --time-end 2024-12-31 \\
    --sync

# Recompute rows that are already up to date
python manage.py compute_boundary_stats --collection kenya/chirps/chirps-monthly --overwrite

# Every collection whose area statistics are not Off (one named with --collection is computed even if it is)
python manage.py compute_boundary_stats --all --sync

A variable whose area map is off is left out, however it was named.

A time range includes both its ends, in UTC, and an end day with no time is the whole of that day.
With --sync each asset's rows are saved as they are computed, so a run stopped halfway keeps what it did.
"""

import time
from datetime import UTC, datetime

from django.core.management.base import BaseCommand, CommandError
from django.db import IntegrityError


class Command(BaseCommand):
    help = "Backfill zonal statistics for existing COG assets"

    def add_arguments(self, parser):
        parser.add_argument(
            "--collection",
            help="org_slug/catalog_slug/collection_slug, e.g. kenya/chirps/chirps-monthly",
        )
        parser.add_argument(
            "--variable",
            help="Variable slug. If omitted, every variable is processed. One whose area map is off is left out.",
        )
        parser.add_argument(
            "--all",
            action="store_true",
            help="Process every active collection whose area statistics are not Off.",
        )
        parser.add_argument(
            "--time-start",
            help="Start of time range (ISO format, e.g. 2020-01-01).",
        )
        parser.add_argument(
            "--time-end",
            help="End of time range, included (ISO format, e.g. 2024-12-31, which is the whole of that day).",
        )
        parser.add_argument(
            "--sync",
            action="store_true",
            help="Run synchronously (blocking). Default: dispatch to Celery.",
        )
        parser.add_argument(
            "--overwrite",
            action="store_true",
            help="Recompute stats that are already up to date. Default: skip them.",
        )

    def handle(self, *args, **options):
        from georiva.analysis.zonal_stats.service import (
            compute_asset_stats,
        )
        from georiva.analysis.zonal_stats.tasks import compute_boundary_zonal_stats, loaded_levels
        from georiva.core.models import Asset, Item
        from georiva.core.utils import whole_day_end

        collections = self._resolve_collections(options)

        time_start = self._parse_date(options.get("time_start"))
        time_end = whole_day_end(options.get("time_end")) or self._parse_date(options.get("time_end"))

        total_written = 0

        for collection in collections:
            levels = loaded_levels(collection)
            if not levels:
                self.stdout.write(
                    self.style.WARNING(f"  {collection} — no level set that has boundaries loaded, skipping")
                )
                continue

            self.stdout.write(f"\n{collection} — boundaries at level(s) {levels}")

            assets_qs = (
                Asset.objects.filter(
                    item__collection=collection,
                    format=Asset.Format.COG,
                    variable__has_area_map=True,
                )
                .select_related("item__collection", "variable")
                .order_by("item__time")
            )

            if options.get("variable"):
                assets_qs = assets_qs.filter(variable__slug=options["variable"])

            if time_start:
                assets_qs = assets_qs.filter(item__time__gte=time_start)
            if time_end:
                assets_qs = assets_qs.filter(item__time__lte=time_end)

            left_out = collection.variables.filter(has_area_map=False)
            if options.get("variable"):
                left_out = left_out.filter(slug=options["variable"])
            if names := sorted(left_out.values_list("slug", flat=True)):
                self.stdout.write(self.style.WARNING(f"  Left out, their area map is off: {', '.join(names)}"))

            total = assets_qs.count()
            self.stdout.write(f"  {total} COG asset(s) to process")

            # No transaction around the loop: each asset's rows are saved, and seen by others, as they are computed.
            for i, asset in enumerate(assets_qs.iterator(chunk_size=100), 1):
                if options["sync"]:
                    t0 = time.perf_counter()
                    try:
                        counts = compute_asset_stats(asset, overwrite=options["overwrite"])
                        written = sum(counts.values()) if counts else 0
                        total_written += written
                        elapsed = time.perf_counter() - t0
                        self.stdout.write(
                            f"  [{i}/{total}] {asset.variable.slug} "
                            f"@ {asset.item.time.date()} "
                            f"→ {'up to date' if counts is None else f'{written} row(s)'} ({elapsed:.2f}s)"
                        )
                    except Exception as exc:
                        if isinstance(exc, IntegrityError) and not Item.objects.filter(pk=asset.item_id).exists():
                            # Retention or a re-ingest removed the Item meanwhile: nothing left to describe.
                            self.stdout.write(
                                f"  [{i}/{total}] skipped {asset.variable.slug} @ {asset.item.time}: "
                                "its item was deleted"
                            )
                            continue
                        self.stdout.write(
                            self.style.ERROR(f"  [{i}/{total}] FAILED {asset.variable.slug} @ {asset.item.time}: {exc}")
                        )
                else:
                    compute_boundary_zonal_stats.delay(asset.pk, overwrite=options["overwrite"], asked=True)
                    total_written += 1
                    if i % 50 == 0:
                        self.stdout.write(f"  Dispatched {i}/{total}…")

        action = "written" if options["sync"] else "dispatched"
        self.stdout.write(self.style.SUCCESS(f"\nDone. {total_written} row(s) {action}."))

    # -------------------------------------------------------------------------
    # Helpers
    # -------------------------------------------------------------------------

    def _resolve_collections(self, options):
        from georiva.core.models import Collection

        if options["all"] and options.get("collection"):
            raise CommandError("Pass either --all or --collection, not both.")

        if options["all"]:
            return list(
                Collection.objects.filter(is_active=True)
                .exclude(boundary_stats_timing=Collection.BoundaryStatsTiming.OFF)
                .select_related("catalog")
            )

        if options.get("collection"):
            parts = options["collection"].split("/")
            if len(parts) != 3:
                raise CommandError(
                    "--collection must be org_slug/catalog_slug/collection_slug "
                    "(catalog slugs are only unique within an organisation)"
                )
            org_slug, catalog_slug, collection_slug = parts
            try:
                return [
                    Collection.objects.select_related("catalog__organisation").get(
                        catalog__organisation__slug=org_slug,
                        catalog__slug=catalog_slug,
                        slug=collection_slug,
                    )
                ]
            except Collection.DoesNotExist:
                raise CommandError(f"Collection not found: {options['collection']}") from None

        raise CommandError("Pass --collection <org/catalog/collection> or --all.")

    @staticmethod
    def _parse_date(value: str | None):
        if not value:
            return None
        try:
            dt = datetime.fromisoformat(value)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=UTC)
            return dt
        except ValueError:
            raise CommandError(f"Invalid date format: {value!r}. Use ISO format, e.g. 2020-01-01") from None
