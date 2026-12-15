"""The Download gate (ADR 0057 §5, §7).

Every restricted asset's ``href`` and download button point here. The gate
decides, records, and hands the caller to the bytes: a short-lived presigned URL
on S3, so MinIO moves them and a forwarded link goes stale within minutes; the
file itself on the local storage backend, where there is nothing to presign.

The order of questions is the point:

1. Can the caller *see* the collection? If not it does not exist: 404, exactly as
   on every other plane (ADR 0014). This comes before identity, so a refusal
   never confirms that a private collection is there.
2. May they take the file (:func:`~georiva.downloads.access.may_download`)? If
   not, the refusal is shaped for who is asking: an API client gets JSON (401 for
   "who are you?", 403 for "not allowed"), a browser is sent to sign in or told
   whom to ask.
3. Allowed: the request is logged, then the bytes. One row stands for a caller's
   requests for a file within an hour (#1006). ``HEAD`` is logged as ``GET`` is:
   it is handed the same link, and GDAL may read the file with no ``GET`` here. If
   the log cannot be written, nothing is handed over.

Open assets answer here too, for anyone who can see them, so a link built while a
node was restricted keeps working after it is opened again. Nothing is cached:
revoking access takes effect on the very next request.
"""

import posixpath

from django.conf import settings
from django.contrib.auth.views import redirect_to_login
from django.http import FileResponse, Http404, HttpResponseRedirect
from django.shortcuts import render
from django.urls import reverse
from django.utils.cache import add_never_cache_headers
from rest_framework import exceptions
from rest_framework.authentication import SessionAuthentication
from rest_framework.negotiation import DefaultContentNegotiation
from rest_framework.permissions import AllowAny
from rest_framework.renderers import JSONRenderer
from rest_framework.views import APIView

from georiva.accounts.authentication import ApiKeyAuthentication
from georiva.accounts.models import ApiKey
from georiva.core.models import Asset, Collection
from georiva.core.storage.manager import storage
from georiva.organisations.access import scoped_queryset
from georiva.stac.ids import parse_stac_item_id
from georiva.stac.serializers import data_asset_key

from .access import may_download, owning_organisation
from .models import DownloadLog


def wants_html(request) -> bool:
    """Whether the caller is a browser, judged by what it asked for.

    A script presenting a key is never a browser, whatever it sends: its
    credential is the explicit one and its refusal should be machine-readable.
    """
    if isinstance(request.auth, ApiKey):
        return False
    return "text/html" in request.META.get("HTTP_ACCEPT", "")


class AnswerWhateverIsAccepted(DefaultContentNegotiation):
    """Never refuse with 406 for what the caller accepts.

    The gate's answers are mostly not rendered at all (a redirect, a file, the
    sign-in redirect, an HTML page). Only a refusal to an API client is JSON, and
    such a client is better served a JSON refusal than a 406 about formats.
    """

    def select_renderer(self, request, renderers, format_suffix=None):
        try:
            return super().select_renderer(request, renderers, format_suffix)
        except exceptions.NotAcceptable:
            return renderers[0], renderers[0].media_type


class DownloadGateView(APIView):
    """``GET /api/downloads/{catalog}/{collection}/{item}/{asset}/``."""

    authentication_classes = [ApiKeyAuthentication, SessionAuthentication]
    permission_classes = [AllowAny]
    renderer_classes = [JSONRenderer]
    content_negotiation_class = AnswerWhateverIsAccepted

    def get(self, request, catalog_slug, collection_slug, item_id, asset_key):
        asset = self._visible_asset(request, catalog_slug, collection_slug, item_id, asset_key)

        if not may_download(request.user, asset):
            return self._refuse(request, asset)

        response = self._serve(asset)
        DownloadLog.objects.record(
            asset,
            organisation=owning_organisation(asset),
            user=request.user if request.user.is_authenticated else None,
            api_key=request.auth if isinstance(request.auth, ApiKey) else None,
        )
        return response

    def finalize_response(self, request, response, *args, **kwargs):
        response = super().finalize_response(request, response, *args, **kwargs)
        add_never_cache_headers(response)
        return response

    def _visible_asset(self, request, catalog_slug, collection_slug, item_id, asset_key):
        """The addressed asset, if this caller may see its collection; else 404."""
        collection = (
            scoped_queryset(request, Collection.objects.visible_to(request))
            .filter(catalog__slug=catalog_slug, slug=collection_slug)
            .select_related("catalog__organisation")
            .first()
        )
        if collection is None:
            raise Http404("No such collection.")
        try:
            reference_time, valid_time = parse_stac_item_id(item_id)
        except ValueError as error:
            raise Http404("No such item.") from error
        run = {"reference_time__isnull": True} if reference_time is None else {"reference_time": reference_time}
        assets = Asset.objects.filter(
            item__collection=collection, item__time=valid_time, **{f"item__{k}": v for k, v in run.items()}
        ).select_related("item", "variable__collection__catalog__organisation")
        for asset in assets:
            if data_asset_key(asset.variable, asset.format) == asset_key and not asset.location.is_remote:
                return asset
        raise Http404("No such asset.")

    def _refuse(self, request, asset):
        authenticated = request.user.is_authenticated
        if not wants_html(request):
            if not authenticated:
                raise exceptions.NotAuthenticated("This file is restricted. Present an API key.")
            raise exceptions.PermissionDenied("This file is restricted and your account has no access to it.")
        if not authenticated:
            # The ``/account/`` sign-in, not the admin's: most people refused here
            # are Data users, who have no admin. It returns them here afterwards,
            # following only a safe address on this host.
            return redirect_to_login(request.get_full_path(), reverse("account:login"))
        return render(
            request,
            "downloads/restricted.html",
            {
                "error_base": "georiva/errors/base_public.html",
                "organisation": owning_organisation(asset),
                "collection": asset.variable.collection,
                "variable": asset.variable,
            },
            status=403,
        )

    def _serve(self, asset):
        """The bytes: a presigned redirect on S3, the file itself on local storage."""
        key = asset.location.key
        bucket = storage.assets
        if bucket.is_s3:
            url = bucket.get_download_url(key, expiration=settings.GEORIVA_DOWNLOAD_URL_EXPIRY_MINUTES * 60)
            return HttpResponseRedirect(url)
        if not bucket.exists(key):
            raise Http404("The file is missing from storage.")
        return FileResponse(bucket.open(key), as_attachment=True, filename=posixpath.basename(key))
