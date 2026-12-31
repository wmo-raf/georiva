"""Drawing the fields of a form that hides those that do not apply (``core.conditional_fields``)."""

from django import template
from django.forms.utils import flatatt
from wagtail.admin.templatetags.wagtailadmin_tags import formattedfield

from georiva.core.conditional_fields import WATCHES, shown_when

register = template.Library()


@register.simple_tag
def watches_conditions():
    """The attributes of the ``<form>``, or of the element in it, that holds conditional fields."""
    return flatatt(WATCHES)


@register.simple_tag
def shown_with(field):
    """The attributes of an element shown and hidden together with ``field``: a note about it, or a group."""
    return flatatt(_rule_attrs(field))


@register.simple_tag(name="shown_when")
def shown_when_tag(name, *values):
    """In a form drawn by hand: the attributes of an element shown while the field ``name`` holds one of
    ``values``. No values: while it is a box left unticked."""
    return flatatt(shown_when({name: values}))


@register.simple_tag
def enabled_when(name, *values):
    """As ``{% shown_when %}``, for the input inside, in a form the browser checks: hidden, it would stop a save
    with nothing to see, so it is disabled too. Not for one whose value is to be kept."""
    return flatatt(shown_when({name: values}, disable=True))


@register.inclusion_tag("wagtailadmin/shared/formatted_field.html")
def conditionalfield(field):
    """``{% formattedfield %}``, hidden while the field does not apply. Any form's field may be drawn with it."""
    return formattedfield(field, attrs=_rule_attrs(field))


def _rule_attrs(field) -> dict:
    rule_attrs = getattr(field.form, "rule_attrs", None)
    return rule_attrs(field.name) if rule_attrs else {}
