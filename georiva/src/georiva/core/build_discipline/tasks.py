"""The Celery base a build task declares, so a failure before its build still settles the record.

A build task fails in two places. Inside ``build_attempt`` the caller decides
what the failure means and the attempt is logged. *Before* it — a task refused
for want of an event context (raised by the task base, before the body runs), a
record that will not load, a store that will not open — nothing in the body can
catch it, and the row would stay BUILDING under its claim until the lock
expired. This base catches it in ``on_failure``, which Celery calls however the
task raised: it logs an attempt with the error and the chain's Correlation,
marks the record FAILED with backoff, releases the claim (ADR 0054) and sends
``hooks.build_task_failed`` for the model's app to record.

    @app.task(
        base=ChainedBuildTask,
        bind=True,
        build_model="georiva_publisher_forti.FortiPublication",
        build_log_model="georiva_publisher_forti.FortiPublicationBuildLog",
        queue="georiva-processing",
    )
    def publish_forti_area(self, publication_id, claim=""): ...

The task takes ``(pk, claim)`` first, as ``dispatch_build`` sends them.
"""

import logging

from django.apps import apps

from georiva.events.tasks import ChainedTask, context_from_request

from .dispatch import build_started, release_unstarted_claim

logger = logging.getLogger(__name__)


class ChainedBuildTask(ChainedTask):
    """Releases the claim of a build that failed before it started.

    Declare ``build_model`` and ``build_log_model`` (``"app_label.Model"``) on
    the task. Continues its dispatcher's chain like any ``ChainedTask``.
    """

    abstract = True
    build_model: str | None = None
    build_log_model: str | None = None

    def __call__(self, *args, **kwargs):
        build_started.set(False)
        return super().__call__(*args, **kwargs)

    def on_failure(self, exc, task_id, args, kwargs, einfo):
        try:
            if args:
                model = apps.get_model(self.build_model)
                claim = args[1] if len(args) > 1 else kwargs.get("claim", "")
                release_unstarted_claim(
                    model,
                    apps.get_model(self.build_log_model),
                    args[0],
                    claims=(claim, f"{model.STARTED_CLAIM_PREFIX}{task_id}"),
                    log=not build_started.get(),
                    error=f"{type(exc).__name__}: {exc}",
                    trace=getattr(einfo, "traceback", "") or "",
                    # The chain it was dispatched in, from its headers: the
                    # task's own context is gone by now, or never was.
                    context=context_from_request(self.request),
                )
        except Exception:
            logger.exception("%s: could not release the claim of a failed build", self.name)
        super().on_failure(exc, task_id, args, kwargs, einfo)
