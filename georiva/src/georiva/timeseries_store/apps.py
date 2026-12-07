from django.apps import AppConfig


class TimeseriesStoreConfig(AppConfig):
    default_auto_field = "django.db.models.BigAutoField"
    name = "georiva.timeseries_store"
    label = "georivatimeseriesstore"
    verbose_name = "Timeseries stores"

    def ready(self):
        from . import signals  # noqa: F401
