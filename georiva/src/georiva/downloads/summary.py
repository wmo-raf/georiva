"""Where a node's download access is changed (ADR 0057 §9).

A page that shows a Catalog's or Collection's download access shows it
read-only; changing anything is done on the Download access page, which
:func:`manage_url` opens at the node. It is the only place download access is
set (ADR 0059).
"""

from __future__ import annotations

from urllib.parse import urlencode

from django.urls import reverse

from .datasets import ref_of


def manage_url(node) -> str:
    """The Download access page with ``node`` selected."""
    return f"{reverse('data_access')}?{urlencode({'node': ref_of(node)})}"
