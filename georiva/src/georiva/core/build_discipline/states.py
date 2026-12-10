"""How a build status reads on an admin page: its label, colour, icon and rank.

The statuses are core's (``BuildDisciplinedModel.Status``), so how they read is too:
every publication built on the model lists the same way. A state here is what a card
listing's status chip draws (``core/status/_chip.html``); ranked low is worse, so a
listing sorted by it shows what needs a person first.
"""

from dataclasses import dataclass

from .models import BuildDisciplinedModel

Status = BuildDisciplinedModel.Status


@dataclass(frozen=True)
class BuildState:
    #: The status's value, and its key in a listing's ``?status=`` filter.
    key: str
    label: str
    color: str  # critical, warning, positive, info or grey
    icon: str  # a registered Wagtail icon name
    rank: int


#: Worst first: what failed, then what waits on a person, then what waits on data or a build.
BUILD_STATES = {
    Status.FAILED: BuildState(Status.FAILED, Status.FAILED.label, "critical", "cross", 10),
    Status.BLOCKED: BuildState(Status.BLOCKED, Status.BLOCKED.label, "warning", "warning", 20),
    Status.STALE: BuildState(Status.STALE, Status.STALE.label, "warning", "time", 30),
    Status.NO_DATA: BuildState(Status.NO_DATA, Status.NO_DATA.label, "warning", "help", 40),
    Status.BUILDING: BuildState(Status.BUILDING, Status.BUILDING.label, "info", "spinner", 50),
    Status.PENDING: BuildState(Status.PENDING, Status.PENDING.label, "grey", "time", 60),
    Status.READY: BuildState(Status.READY, Status.READY.label, "positive", "check", 70),
}


def build_state(status) -> BuildState:
    """How ``status``, a ``Status`` or its value, reads."""
    return BUILD_STATES[Status(status)]
