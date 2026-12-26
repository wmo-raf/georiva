"""Who may do what to a feed: the one answer its addresses and the links to them are gated by.

Wagtail's ``register_admin_urls`` checks only that a person may enter the admin, so every feed view
that changes something asks here. The permissions are Django's model permissions (ADR 0034 §4):

- ``add``: a feed's setup wizard, whatever it creates on the way (its Catalog, Collections, Variables);
- ``change``: the feed's own settings, adding Collections and Variables through it, and running it —
  Run now, retries, uploads, closing a run;
- ``delete``: the feed, with all its data. For a pull feed, on its own kind;
- what removes a Collection, or Variables from one, asks for ``delete`` on Collection
  (:func:`may_delete_collections`). A Collection's own settings ask for ``change`` on it (ADR 0061 §3).

A pull feed's ``add`` and ``change`` are held on its own kind or on ``DataFeed``, which stands for every
kind, installed now or later. Data Managers — every member — hold ``add`` and ``change`` of both
``DataFeed`` and ``PushFeed`` (``sources.0025``), and no ``delete``.

Machine senders have a permission of their own (``manage_push_senders``), and derived products theirs.
``core/tests/test_feed_permissions.py`` fails for a feed route that takes a POST from someone holding none.
"""

from functools import wraps

from django.core.exceptions import PermissionDenied
from wagtail.permission_policies import ModelPermissionPolicy


def _holds(user, model, action) -> bool:
    return ModelPermissionPolicy(model).user_has_permission(user, action)


def _model_of(feed):
    """The feed's own kind; ``DataFeed`` for one whose plugin is gone."""
    from georiva.sources.models import DataFeed

    if isinstance(feed, DataFeed):
        return feed.get_real_instance_class() or DataFeed
    return type(feed)


def _may(user, action, model) -> bool:
    from georiva.sources.models import DataFeed

    return _holds(user, model, action) or (issubclass(model, DataFeed) and _holds(user, DataFeed, action))


def may_add(user, model) -> bool:
    """Whether ``user`` may set up a feed of the kind ``model`` with its wizard."""
    return _may(user, "add", model)


def may_add_any(user) -> bool:
    """Whether "Add data" leads anywhere for ``user``."""
    from georiva.ingestion.models import PushFeed

    return may_add(user, PushFeed) or may_add_pull_feed(user)


def may_add_pull_feed(user) -> bool:
    """Whether ``user`` may set up a pull feed of any kind."""
    from georiva.sources.models import DataFeed
    from georiva.sources.utils import get_all_child_models

    return any(may_add(user, model) for model in (DataFeed, *get_all_child_models(DataFeed)))


def may_change(user, feed) -> bool:
    """Whether ``user`` may change ``feed``'s own settings, add to it, and run it."""
    return _may(user, "change", _model_of(feed))


def may_delete(user, feed) -> bool:
    return _holds(user, _model_of(feed), "delete")


def may_delete_collections(user) -> bool:
    """Whether ``user`` may delete a Collection, or Variables from one, with their data."""
    from georiva.core.models import Collection

    return _holds(user, Collection, "delete")


def require(allowed: bool) -> None:
    """Refuse, as the rest of the admin does: Wagtail answers with its own "no permission" message."""
    if not allowed:
        raise PermissionDenied


def adds_a_feed(get_model):
    """A view of a setup wizard: refused, to read or to post, unless its person may add the kind of
    feed ``get_model()`` returns."""

    def decorate(view):
        @wraps(view)
        def guarded(request, *args, **kwargs):
            require(may_add(request.user, get_model()))
            return view(request, *args, **kwargs)

        return guarded

    return decorate


def read_only(form) -> None:
    """Show ``form`` to someone who may not change it (ADR 0061 §3)."""
    for field in form.fields.values():
        field.disabled = True


def editable_or_read_only(request, feed, form) -> bool:
    """Whether the request's person may change ``feed`` with ``form``, one of its settings pages.

    Someone who may not is shown the form disabled, and refused when posting it.
    """
    editable = may_change(request.user, feed)
    if not editable:
        require(request.method != "POST")
        read_only(form)
    return editable
