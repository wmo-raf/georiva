from django.core.management.base import BaseCommand

from georiva.ingestion.models import FileIngestion


class Command(BaseCommand):
    help = (
        "Delete FileIngestion records whose data is no longer in any Item. "
        "Use --dry-run to preview counts without deleting."
    )

    def add_arguments(self, parser):
        parser.add_argument(
            "--dry-run",
            action="store_true",
            help="Print counts without deleting anything.",
        )
        parser.add_argument(
            "--collection",
            type=str,
            default=None,
            metavar="SLUG",
            help="Scope cleanup to a single collection slug (uses FileIngestion.collections M2M).",
        )

    def handle(self, *args, **options):
        dry_run = options["dry_run"]
        collection_slug = options["collection"]

        logs = FileIngestion.objects.all()
        if collection_slug:
            logs = logs.filter(collections__slug=collection_slug)

        # Orphan: a file with no data in the catalog, other than a completed one that rightly wrote
        # nothing. Asked file by file, which a management command can afford.
        orphans = [
            log.pk
            for log in logs.iterator()
            if not log.has_live_data and (log.items_created or log.status != FileIngestion.Status.COMPLETED)
        ]
        log_count = len(orphans)
        if not dry_run:
            FileIngestion.objects.filter(pk__in=orphans).delete()

        prefix = "[DRY RUN] " if dry_run else ""
        self.stdout.write(f"{prefix}Deleted {log_count} orphan FileIngestion(s).")
