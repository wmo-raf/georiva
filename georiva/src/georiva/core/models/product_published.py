"""``ProductPublished``: new data became servable in a collection (ADR 0030).

One per (collection × publishing act): once per file-and-collection when that
file's per-collection processing finishes, and once per completed Derivation
unit. Never one per Item. Recorded for ``internal`` Intermediate products too,
with the visibility tier snapshotted so the record says what the tier was when
it happened.

References to Published Items are plain id columns: an event outlives the Item
it names, which retention or a re-ingest may remove, so a foreign key would
either block that or cascade the record away (ADR 0047).
"""

from django.db import models

from georiva.events.models import DomainEvent


class ProductPublished(DomainEvent):
    label = "Product published"

    class Origin(models.TextChoices):
        INGESTED = "ingested", "Ingested from a file"
        DERIVED = "derived", "Derived by a product"

    collection = models.ForeignKey(
        "georivacore.Collection", null=True, blank=True, on_delete=models.SET_NULL, related_name="+"
    )
    collection_slug = models.CharField(max_length=255)
    catalog_slug = models.CharField(max_length=255)
    visibility = models.CharField(max_length=20, help_text="The collection's tier when this was published.")
    origin = models.CharField(max_length=10, choices=Origin.choices, default=Origin.INGESTED)
    item_count = models.PositiveIntegerField()
    valid_time_start = models.DateTimeField(null=True, blank=True)
    valid_time_end = models.DateTimeField(null=True, blank=True)
    source_file = models.CharField(max_length=500, blank=True, help_text="``bucket:path`` for ingested products.")
    produced_item_id = models.BigIntegerField(null=True, blank=True, help_text="Derived products: the Item written.")

    class Meta(DomainEvent.Meta):
        indexes = [models.Index(fields=["collection", "-occurred_at"], name="idx_prodpub_collection")]

    def subject_url(self):
        if self.collection_id is None:
            return None
        from django.urls import reverse

        return reverse("collection_items_list", args=[self.collection_id])

    @classmethod
    def fold_heading(cls, events):
        """Several published together are one act: the items they published, and where."""
        total = sum(event.item_count for event in events)
        places = list(dict.fromkeys(f"{event.catalog_slug}/{event.collection_slug}" for event in events))
        noun = "item" if total == 1 else "items"
        where = places[0] if len(places) == 1 else f"{len(places)} collections"
        return f"{total} {noun} published to {where}"

    def summary(self):
        noun = "item" if self.item_count == 1 else "items"
        return f"{self.item_count} {noun} published to {self.catalog_slug}/{self.collection_slug}"
