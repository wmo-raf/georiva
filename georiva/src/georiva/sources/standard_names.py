"""What existing Variables measure, filled from their plugin's collection specs (ADR 0066 §19).

A Variable set up before plugins declared a CF ``standard_name`` has none, so no template
matching on it is suggested for it. A Variable provisioned again is filled by the setup
service; :func:`fill_standard_names` fills every other one once, from the spec of the
collection definition its feed links it by, where the plugin declares one. A Variable
with a standard name — an operator's — is left as it is, and so is one whose plugin
declares none or is not installed. Run by a data migration; running it again changes
nothing.
"""

from __future__ import annotations

import logging

from django.utils.text import slugify

logger = logging.getLogger(__name__)


def fill_standard_names(link_model, variable_model, content_type_model) -> int:
    """Fill each blank ``standard_name`` its plugin declares; how many Variables were filled.

    The models are given so a migration passes its historical ones; the feed classes, whose
    collection definitions are code, are the installed ones."""
    from django.apps import apps

    kinds = {ct.pk: (ct.app_label, ct.model) for ct in content_type_model.objects.all()}
    declared_by_kind = {}
    filled = 0
    links = link_model.objects.exclude(definition_key="").values_list(
        "data_feed__polymorphic_ctype_id", "definition_key", "collection_id"
    )
    for kind_id, key, collection_id in links:
        kind = kinds.get(kind_id)
        if kind is None:
            continue
        if kind not in declared_by_kind:
            declared_by_kind[kind] = _definitions(apps, kind)
        definition = declared_by_kind[kind].get(key)
        if definition is None:
            continue
        for var_def in definition.variables:
            if not var_def.standard_name:
                continue
            filled += variable_model.objects.filter(
                collection_id=collection_id, slug=slugify(var_def.key), standard_name=""
            ).update(standard_name=var_def.standard_name)
    return filled


def _definitions(apps, kind) -> dict:
    """The collection definitions of the installed feed class ``kind`` names, by key; none when it is not
    installed or cannot say."""
    try:
        feed_class = apps.get_model(*kind)
        return {d.key: d for d in feed_class.get_collection_definitions()}
    except Exception as e:  # noqa: BLE001 — a plugin gone or broken fills nothing, and says so
        logger.warning("No collection definitions from %s.%s: %s", *kind, e)
        return {}
