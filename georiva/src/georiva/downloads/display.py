"""The display address of Shapes (ADR 0067).

A GeoJSON asset kept in our bucket — a product's areas — is drawn by the page
itself, as no tile server draws it. The page fetches it here. This is display,
as a Titiler tile is: it answers anyone who can see the collection, whatever its
Download access, and is logged as no download. Taking the file stays the Download
gate's (ADR 0057).
"""

from django.http import Http404, HttpResponse
from django.utils.cache import patch_cache_control
from django.views.decorators.http import require_GET

from georiva.core.models import Collection
from georiva.core.storage.manager import storage

from .addressing import addressed_asset

#: How long a browser may keep a document: an output is rewritten when its product runs again.
MAX_AGE_SECONDS = 300


@require_GET
def shapes(request, catalog_slug, collection_slug, item_id, asset_key):
    """``GET /api/display/{catalog}/{collection}/{item}/{asset}/``: the document, as it was written."""
    asset = addressed_asset(request, catalog_slug, collection_slug, item_id, asset_key)
    if not asset.is_shapes:
        raise Http404("No such asset.")
    with storage.assets.open(asset.href) as document:
        response = HttpResponse(document.read(), content_type="application/geo+json")
    # A private collection's answer depends on who asks: no shared cache may keep it.
    public = asset.variable.collection.visibility == Collection.Visibility.PUBLIC
    patch_cache_control(response, max_age=MAX_AGE_SECONDS, **({"public": True} if public else {"private": True}))
    return response
