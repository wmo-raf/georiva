from django.apps import AppConfig


class DownloadsConfig(AppConfig):
    default_auto_field = "django.db.models.BigAutoField"
    name = "georiva.downloads"
    label = "georivadownloads"
    verbose_name = "Downloads"

    def ready(self):
        from georiva.downloads import signals

        signals.connect()
