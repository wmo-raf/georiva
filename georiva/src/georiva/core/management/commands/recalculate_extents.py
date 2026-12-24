"""
Set each collection's dates and area to those of the items it holds.

Deleting items does this by itself since #1074, but every delete before that left
the extent as wide as it ever was. Run once after deploying, and whenever an extent
is in doubt: safe beside running ingestion, and idempotent. A collection with no
items loses its extent; one whose items record no area keeps the area it has.

Examples::

    georiva recalculate_extents --dry-run
    georiva recalculate_extents --org kenya
"""

from django.core.management.base import BaseCommand
from django.db import OperationalError

from georiva.core.models import Collection


class Command(BaseCommand):
    help = "Recalculate each collection's dates and area from the items that exist."

    def add_arguments(self, parser):
        parser.add_argument("--org", metavar="SLUG", help="Scope to one organisation (by slug).")
        parser.add_argument("--dry-run", action="store_true", help="Say what would change and change nothing.")

    def handle(self, *args, **options):
        collections = Collection.objects.select_related("catalog__organisation")
        if options["org"]:
            collections = collections.filter(catalog__organisation__slug=options["org"])

        changed = 0
        for collection in collections:
            name = f"{collection.catalog.storage_prefix}/{collection.slug}"
            before = _shown(collection)
            try:
                if not collection.recalculate_extent(dry_run=options["dry_run"]):
                    continue
            except OperationalError as error:
                self.stderr.write(f"{name}: not recalculated, run this again: {error}")
                continue
            self.stdout.write(f"{name}: {before} -> {_shown(collection)}")
            changed += 1

        would = "Would correct" if options["dry_run"] else "Corrected"
        self.stdout.write(self.style.SUCCESS(f"{would} {changed} collection extent(s)."))


def _shown(collection) -> str:
    if collection.time_start is None and collection.bounds is None:
        return "no extent"
    return f"{collection.time_start} to {collection.time_end}, {collection.bounds}"
