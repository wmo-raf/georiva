"""Publishing a product from the admin (ADR 0066 §12): the one path both its Publish page and the wizard's
last step take.

What publishing would do is planned first (``products.plan``): why it cannot be, or how many units run and
how many outputs are withdrawn. More than :data:`CONFIRM_ABOVE` units run only once the user ticks that
they should. The partial ``georivaprocessing/products/_publish_plan.html`` says the plan and asks for that.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from django.contrib import messages
from django.core.exceptions import ValidationError
from django.utils.translation import gettext as _

from georiva.processing import products

#: Above this many units, publishing asks to be confirmed (ADR 0066 §12).
CONFIRM_ABOVE = 100
#: The tick box confirming that many units should run.
CONFIRM = "confirm"


@dataclass
class Publishing:
    """What publishing a product would do, or why it cannot be published."""

    product: object
    plan: products.PublishPlan | None = None
    errors: list = field(default_factory=list)

    @property
    def count(self) -> int:
        return len(self.plan.run) if self.plan else 0

    @property
    def retract_count(self) -> int:
        return len(self.plan.retract) if self.plan else 0

    @property
    def why_none(self) -> str:
        """Why it has nothing to run yet: no unit exists. Empty where its outputs are simply all made."""
        return "" if self.count or self.plan is None else products.why_no_units(products.edited(self.product))

    @property
    def needs_confirming(self) -> bool:
        return self.count > CONFIRM_ABOVE

    def context(self) -> dict:
        return {
            "errors": self.errors,
            "plan": self.plan,
            "count": self.count,
            "why_none": self.why_none,
            "retract_count": self.retract_count,
            "needs_confirming": self.needs_confirming,
            "confirm_above": CONFIRM_ABOVE,
        }


def planned(product) -> Publishing:
    """What publishing ``product`` — its draft, if it has one — would do."""
    try:
        return Publishing(product, plan=products.plan(product))
    except ValidationError as e:
        return Publishing(product, errors=list(e.messages))


def publish(request, publishing: Publishing, *, reason="manual_rerun") -> bool:
    """Publish and run the product as planned, if it may be and, above :data:`CONFIRM_ABOVE` units, the
    user confirmed it. Whether it did; when not, the reason is in ``publishing.errors`` or said."""
    if publishing.errors:
        return False
    if publishing.needs_confirming and not request.POST.get(CONFIRM):
        messages.error(request, _("Confirm that %(count)s units should run.") % {"count": publishing.count})
        return False
    try:
        products.start(publishing.product, reason=reason)
    except (ValidationError, ValueError) as e:
        publishing.errors = list(getattr(e, "messages", [str(e)]))
        return False
    return True
