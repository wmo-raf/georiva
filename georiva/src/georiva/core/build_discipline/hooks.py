"""What a model's app tells Build discipline, registered with it rather than written on the model.

Models never call services (architectural patterns §5), yet what blocks a
record, and what to record when one blocks or fails before it starts building,
are an app's service-level knowledge: readiness findings, Domain events. So the
app registers them here, and Build discipline asks or tells whatever is
registered:

- :func:`blocked_reason_for` registers the one function answering
  ``blocked_reason()`` for a model (ADR 0054). Asked before every claim and on
  every sweep while the record is BLOCKED, so it must be cheap and must not
  write. A model with none registered blocks nothing.
- :data:`build_blocked` is sent on each change into BLOCKED and never for a
  record found still blocked — by a dispatch, the sweep, the operator's
  re-queue, or a ``BuildBlocked`` raised during a build, with the ``attempt`` it
  ended. In the transaction of the change, inside a savepoint: a receiver that
  raises is logged and the record stays BLOCKED (georiva#847).
- :data:`build_task_failed` is sent when a build task raised out of its body
  and its claim was released by ``ChainedBuildTask`` — most often a failure
  before the build started, which no caller of ``build_attempt`` sees. Sent in
  the chain the task was dispatched in, when its headers carried one, with the
  ``attempt`` that failure is logged on (georiva#845). A failure the task
  catches and settles itself is the task's to report.

Both signals are sent with the model class as ``sender`` and the ``record``.
Connect receivers where the app connects its others (its ``signals`` module,
imported in ``AppConfig.ready``).
"""

from collections.abc import Callable

from django.dispatch import Signal

#: ``record``, ``reason``, ``attempt`` (or None).
build_blocked = Signal()

#: ``record``, ``error``, ``attempt`` (or None, when none is found).
build_task_failed = Signal()

_blocked_reasons: dict[type, Callable] = {}


def blocked_reason_for(model):
    """Register the decorated ``function(record) -> str | None`` as ``model``'s blocked reason."""

    def register(function):
        _blocked_reasons[model] = function
        return function

    return register


def blocked_reason(record) -> str | None:
    """What the function registered for ``record``'s model says, or None when none is."""
    for model in type(record).__mro__:
        function = _blocked_reasons.get(model)
        if function is not None:
            return function(record)
    return None
