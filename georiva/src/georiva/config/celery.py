import contextlib
import logging
import logging.config
import os
import signal
import threading
import time

from celery import Celery
from celery.signals import setup_logging, worker_shutting_down

logger = logging.getLogger(__name__)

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


#: The longest a task told to stop has to do so before its process is killed: no longer than it had to finish.
KILL_AFTER_SECONDS = 10


@worker_shutting_down.connect
def hand_back_unfinished_tasks(how=None, **kwargs):
    """Give a stopping worker's tasks a while to finish, then stop them and return their messages (ADR 0071).

    Asked to stop, a worker waits for its tasks without limit, until Docker kills it; a message
    it held then comes back only after the broker's ``visibility_timeout``, seven hours. Not
    Celery's own ``worker_soft_shutdown_timeout``: it sleeps its whole time even when the tasks
    are done sooner.
    """
    if how != "Warm":
        return
    from django.conf import settings

    # A daemon: a worker whose tasks finish in time exits without waiting for it.
    timer = threading.Timer(settings.GEORIVA_CELERY_WORKER_STOP_SECONDS, _stop_now)
    timer.daemon = True
    timer.start()


def _stop_now():
    """SIGQUIT is Celery's cold shutdown: it terminates the running tasks and, once their processes are
    gone, puts the messages back on the queue. One in a native call, or waiting on the database,
    does not hear that it is terminated, and is killed."""
    from billiard import active_children
    from django.conf import settings

    os.kill(os.getpid(), signal.SIGQUIT)
    time.sleep(min(KILL_AFTER_SECONDS, settings.GEORIVA_CELERY_WORKER_STOP_SECONDS))
    for child in active_children():
        logger.warning("Task process %s did not stop when told to — killing it", child.pid)
        with contextlib.suppress(ProcessLookupError):
            os.kill(child.pid, signal.SIGKILL)
