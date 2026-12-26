"""What a view needs to stand in for one of Wagtail's own admin routes.

Wagtail's ``register_admin_urls`` hook can only add routes, so a page of its own is
replaced by claiming its address ahead of it, in ``config/urls.py``.
"""

from django.views.decorators.cache import never_cache
from wagtail.admin.auth import require_admin_access
from wagtail.admin.urls import display_custom_404


def as_wagtail_serves_it(view):
    """``view`` wrapped as Wagtail wraps every admin URL: admin access, a Wagtail 404, never cached.

    Claiming a route means standing in for the decorators Wagtail applies to its
    own admin patterns (``wagtail.admin.urls``), or the view would lose them.
    """
    return never_cache(display_custom_404(require_admin_access(view)))
