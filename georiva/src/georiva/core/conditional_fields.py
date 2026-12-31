"""Fields that matter only for what another field holds: shown only then, and judged only then.

A form that mixes in :class:`ConditionalFieldsMixin` says once, per field, what
other fields must hold for it to apply. From that one statement:

- the page hides the field while it does not apply, with Wagtail's own rules
  controller (``w-rules``): the form carries :data:`WATCHES` and draws the field
  with ``{% conditionalfield field %}`` (``conditional_tags``). Without
  JavaScript every field shows;
- the server leaves out what is wrong with a field that does not apply. A
  person cannot mend a fault in a field that is not on their screen, so it must
  never stop a save.

Hiding a field never changes what is saved. A hidden field is still posted, and
what the form or the model makes of it is theirs to say, as before; one that
cannot be read is not saved over what the object holds.

Declare a condition only where the code that reads the field proves it does
nothing otherwise: see "Conditional fields" in ``.claude/docs/ui_patterns.md``.
"""

import json

from django.core.exceptions import ValidationError
from django.forms import CheckboxInput
from wagtail.admin.panels import FieldPanel

#: The attributes of the form, or of the panel, that holds conditional fields.
WATCHES = {"data-controller": "w-rules", "data-action": "change->w-rules#resolve"}

#: What a ticked box posts, and what an unticked one does: nothing at all.
TICKED = ("on",)
UNTICKED = ()


def shown_when(rules, *, disable=False) -> dict:
    """The attributes of an element shown while every field of ``rules``, ``{name: values}``, holds one of
    its values. ``disable`` is for the input itself, in a form the browser checks: out of sight, it is
    neither checked nor posted."""
    said = json.dumps({name: [str(value) for value in values] for name, values in rules.items()})
    return {"data-w-rules-target": "enable" if disable else "show", "data-w-rules": said}


class ConditionalFieldsMixin:
    """A form some of whose fields apply only for what others hold. Put it before the form class.

    ``conditions`` is ``{field: {other field: the values it applies for}}``; every
    other field named must hold one of its values. A tick box is :data:`TICKED`
    or :data:`UNTICKED`. A form that works its conditions out sets them on itself.
    """

    conditions: dict = {}

    def applies(self, name: str) -> bool:
        """Whether the field ``name`` matters, for what the form holds: as posted, else as it was opened."""
        return all(self._holds(other, values) for other, values in self._conditions_of(name).items())

    def rule_attrs(self, name: str) -> dict:
        """The attributes of the element that shows the field ``name``. None where it always shows. For a
        reader the fields are disabled, which ``w-rules`` cannot read, and nothing changes: it is settled here."""
        rules = self._conditions_of(name)
        if not rules:
            return {}
        if all(self.fields[other].disabled for other in rules):
            return {} if self.applies(name) else {"hidden": True}
        return shown_when({self.add_prefix(other): values for other, values in rules.items()})

    def _conditions_of(self, name) -> dict:
        # A form may leave out a field another waits on: there is nothing to follow, so it always shows.
        return {other: values for other, values in self.conditions.get(name, {}).items() if other in self.fields}

    def _holds(self, name, values) -> bool:
        held = self[name].value()
        if isinstance(self.fields[name].widget, CheckboxInput):
            held = TICKED if held else UNTICKED
        elif isinstance(held, list | tuple):
            held = [str(value) for value in held]
        else:
            held = ["" if held is None else str(held)]
        return any(str(value) in held for value in values) if values else not held

    def _clean_fields(self):
        super()._clean_fields()
        for name in [name for name in self.conditions if name in self._errors and not self.applies(name)]:
            # Not cleaned, so not in ``cleaned_data`` either: a model form keeps what the object holds.
            del self._errors[name]

    def _update_errors(self, errors):
        """A model's own cleaning judges every field: a fault in one that does not apply is left out."""
        if hasattr(errors, "error_dict"):
            kept = {
                field: messages
                for field, messages in errors.error_dict.items()
                if field not in self.conditions or field not in self.fields or self.applies(field)
            }
            if not kept:
                return
            errors = ValidationError(kept)
        super()._update_errors(errors)


class ShownWhen(FieldPanel):
    """A Wagtail panel's field, shown while ``other``, another field of its form, holds one of ``values``.

    Worked out per form, which a panel's own ``attrs`` cannot be: in an inline row
    the other field's name carries the row's prefix, which Wagtail renumbers, rule
    included, when it adds a row. A panel around it carries :data:`WATCHES`.
    """

    def __init__(self, field_name, *args, other, values, **kwargs):
        super().__init__(field_name, *args, **kwargs)
        self.other = other
        self.values = values

    def clone_kwargs(self):
        return super().clone_kwargs() | {"other": self.other, "values": self.values}

    class BoundPanel(FieldPanel.BoundPanel):
        @property
        def attrs(self):
            if self.form is None:
                return self.panel.attrs
            return self.panel.attrs | shown_when({self.form.add_prefix(self.panel.other): self.panel.values})
