from django.apps import AppConfig


class AccountsConfig(AppConfig):
    default_auto_field = "django.db.models.BigAutoField"
    name = "georiva.accounts"
    label = "accounts"
    verbose_name = "Accounts"

    def ready(self):
        from .emails import refuse_taken_emails

        refuse_taken_emails()
