import logging
import logging.config

from celery import Celery
from celery.signals import setup_logging

app = Celery("georiva")
app.config_from_object("django.conf:settings", namespace="CELERY")
app.autodiscover_tasks()


@setup_logging.connect
def configure_worker_logging(loglevel=None, **kwargs):
    """Log from workers and beat through the app's ``LOGGING`` (ADR 0030, ADR 0055 §8).

    A receiver on this signal stops Celery from replacing the root logger's
    handlers with its own, so Celery's task and worker loggers reach the same
    handler as the app's — the one that puts ``[cid=…]`` (or the JSON field) on
    every line. The worker's ``-l`` level still sets the root level, as it did.
    """
    from django.conf import settings

    logging.config.dictConfig(settings.LOGGING)
    if loglevel:
        logging.getLogger().setLevel(loglevel)
