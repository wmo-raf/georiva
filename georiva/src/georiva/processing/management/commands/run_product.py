"""Run a derived product by hand (ADR 0066).

Usage:
    georiva run_product kenya/t2m-mean                 # every unit, one task each on georiva-processing
    georiva run_product kenya/t2m-mean --sync          # inline, in this process
    georiva run_product kenya/t2m-mean --units 1a2b3c4d
    georiva run_product kenya/t2m-mean --rebuild       # compute every output again, as a changed digest does
    georiva run_product kenya/t2m-mean --publish       # validate and publish it first
    georiva run_product --all --rebuild                # every live product of every organisation, rebuilt

A product is named ``<organisation>/<product>`` by slug, or by its id. A unit is
named by the first characters of its hash, as the engine's log lines show it.
"""

from django.core.exceptions import ValidationError
from django.core.management.base import BaseCommand, CommandError

from georiva.events.context import new_context, use_context
from georiva.processing import products


class Command(BaseCommand):
    help = "Run a derived product, or chosen units of it, through the Derivation Engine."

    def add_arguments(self, parser):
        parser.add_argument("product", nargs="?", help="<organisation>/<product> by slug, or the product's id.")
        parser.add_argument("--all", action="store_true", help="Run every live product instead of one.")
        parser.add_argument("--units", nargs="+", default=None, help="Run only these units, by hash prefix.")
        parser.add_argument(
            "--rebuild", action="store_true", help="Compute every chosen output again, inputs changed or not."
        )
        parser.add_argument("--publish", action="store_true", help="Validate and publish the product first.")
        parser.add_argument("--sync", action="store_true", help="Run units inline instead of dispatching them.")

    def handle(self, *args, **options):
        if bool(options["product"]) == bool(options["all"]):
            raise CommandError("Name one product, <organisation>/<product> or its id, or run every live one with --all")
        if options["all"] and (options["units"] or options["publish"]):
            raise CommandError("--units and --publish name one product's units and draft: not with --all")
        if options["all"]:
            from georiva.processing.models import DerivedProduct

            chosen = DerivedProduct.objects.filter(state=DerivedProduct.State.LIVE).select_related("organisation")
            results = []
            for product in chosen.order_by("organisation__slug", "slug"):
                try:
                    results += self._run(product, options)
                except CommandError as e:
                    # One product that cannot run costs only itself.
                    self.stderr.write(f"{product.organisation.slug}/{product.slug}: {e}")
        else:
            results = self._run(self._product(options["product"]), options)

        if options["sync"]:
            by_status = {}
            for result in results:
                by_status[result.status] = by_status.get(result.status, 0) + 1
            summary = ", ".join(f"{k}={v}" for k, v in sorted(by_status.items()))
            self.stdout.write(self.style.SUCCESS(f"Ran {len(results)} unit(s): {summary}"))
        else:
            self.stdout.write(self.style.SUCCESS(f"Dispatched {len(results)} unit(s) to georiva-processing."))

    def _run(self, product, options) -> list:
        # Work started from a shell has no request or task behind it, so it names itself.
        with use_context(new_context(actor="system:run_product", organisation_id=product.organisation_id)):
            if options["publish"]:
                try:
                    planned = products.publish(product)
                except ValidationError as e:
                    raise CommandError(f"{product.name} cannot be published: {'; '.join(e.messages)}") from e
                for why in planned.held:
                    self.stderr.write(self.style.WARNING(f"No longer runs: {why}"))
            try:
                return products.run_units(
                    product, unit_labels=options["units"], rebuild=options["rebuild"], dispatch=not options["sync"]
                )
            except ValueError as e:
                raise CommandError(str(e)) from e

    @staticmethod
    def _product(name: str):
        from georiva.processing.models import DerivedProduct

        found = DerivedProduct.objects.select_related("organisation")
        if name.isdigit():
            product = found.filter(pk=int(name)).first()
        else:
            organisation, _, slug = name.partition("/")
            product = found.filter(organisation__slug=organisation, slug=slug).first() if slug else None
        if product is None:
            raise CommandError(f"No product {name!r}; name it <organisation>/<product>, or by its id")
        return product
