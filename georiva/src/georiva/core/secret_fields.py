"""A saved key or password is never sent back to a page (#1129).

A field asked with a ``PasswordInput`` shows dots, but a value rendered into it
is in the page's source, for anyone who may open the form. Here its box always
opens empty, and says when a value is saved; left empty, that value is kept.
"""

from django.forms import PasswordInput
from django.utils.text import format_lazy
from django.utils.translation import gettext_lazy as _


class SecretFieldsMixin:
    """A form whose ``PasswordInput`` fields never show what they hold. Put it before the form class.

    What a field holds is its initial value: the object's, or what a wizard kept
    from an earlier visit. It is asked for only while there is none. Whatever the
    widget says of ``render_value``, nothing is rendered.
    """

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        for name in self._secrets():
            field = self.fields[name]
            field.widget.render_value = False
            field.widget.attrs.setdefault("autocomplete", "new-password")
            held = self.get_initial_for_field(field, name)
            typed = self.is_bound and field.widget.value_from_datadict(self.data, self.files, self.add_prefix(name))
            said = None
            if held:
                field.required = False
                said = _("One is saved: leave this empty to keep it.")
            if typed:
                # Drawn again, the form was refused, and the box is empty.
                said = (
                    _("What you typed is not saved yet: type it again, or leave this empty to keep the saved one.")
                    if held
                    else _("What you typed is not saved yet: type it again.")
                )
            if said:
                field.help_text = format_lazy("{} {}", field.help_text, said) if field.help_text else said

    def _secrets(self) -> list[str]:
        return [name for name, field in self.fields.items() if isinstance(field.widget, PasswordInput)]

    def _clean_fields(self):
        super()._clean_fields()
        for name in self._secrets():
            if name in self.cleaned_data and not self.cleaned_data[name]:
                self.cleaned_data[name] = self.get_initial_for_field(self.fields[name], name) or self.cleaned_data[name]
