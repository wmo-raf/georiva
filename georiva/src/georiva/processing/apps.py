from django.apps import AppConfig


class ProcessingConfig(AppConfig):
    default_auto_field = "django.db.models.BigAutoField"
    name = "georiva.processing"
    label = "georivaprocessing"
    verbose_name = "GeoRIVA Processing"

    def ready(self):
        from django.db.models.signals import pre_delete

        # Register the built-in recipe families on the engine.
        from georiva.processing import recipes  # noqa: F401
        from georiva.processing.input_deletion import on_input_deleting

        # A derived item follows its inputs out (ADR 0041): read the lineage
        # before the cascade removes it.
        pre_delete.connect(on_input_deleting, sender="georivacore.Item", dispatch_uid="input_deleting:georivacore.Item")

        # A product run per arrival runs for each period published, ingested or made (ADR 0066 §9).
        from georiva.ingestion.domain_signals import items_published
        from georiva.processing.products import on_items_published, on_unit_completed
        from georiva.processing.signals import unit_completed

        items_published.connect(on_items_published, dispatch_uid="processing.product_arrivals")
        unit_completed.connect(on_unit_completed, dispatch_uid="processing.product_outputs")
        # A product run per forecast run runs as each run closes (ADR 0066 §9).
        from georiva.ingestion.domain_signals import run_ingestion_closed
        from georiva.processing.products import on_run_closed

        run_ingestion_closed.connect(on_run_closed, dispatch_uid="georiva.processing.products.on_run_closed")
