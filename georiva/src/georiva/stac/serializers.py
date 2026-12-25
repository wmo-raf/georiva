"""
GeoRiva STAC API Serializers

STAC hierarchy:
- Root Catalog
  └── Catalogs (as STAC Collections)
      └── Variables (as STAC Collections) — one per active variable
          └── Items (filtered to that variable's assets)
              └── Assets (for that variable only)

Each GeoRiva Variable becomes a STAC Collection.
STAC Collection ID = {collection.slug}/{variable.slug}
STAC Collection URL = /collections/{catalog.slug}/{collection.slug}/{variable.slug}

If a GeoRiva Collection has 4 variables, it appears as 4 STAC Collections.
If it has 1 variable, it appears as 1 STAC Collection.

Implements STAC Spec v1.0.0
"""

import calendar
from datetime import timedelta

from rest_framework import serializers

from georiva.core import raster_crs
from georiva.core.grids import several_grids
from georiva.core.lead_times import iso_duration
from georiva.core.machine_plane import titiler_encoded_preview_url, titiler_preview_url
from georiva.core.machine_plane.colour_table import as_colormap, colour_table, encoding_curve, render_expression
from georiva.core.machine_plane.render_contract import render_contract
from georiva.core.models import Asset, Variable, visible_q
from georiva.core.utils import get_base_stac_api_url, get_full_url_by_request
from georiva.downloads.access import is_gated, is_restricted
from georiva.geoprocessing import slots
from georiva.stac.ids import stac_item_id

#: The standard Render extension (ADR 0023): named styles are discovered
#: through `renders`, which STAC Browser and Titiler-based clients already
#: understand, rather than through any bespoke vocabulary. Declared only where
#: a `renders` object actually appears — the extension requires the field.
RENDER_EXTENSION_SCHEMA = "https://stac-extensions.github.io/render/v2.0.0/schema.json"

#: The standard Authentication extension (ADR 0057 §5): a restricted asset's
#: ``href`` is the Download gate, and this is how a STAC client learns to
#: send credentials there. Our STAC Browser supports none of them, so its config
#: links straight to the gate (#999). Declared only where an asset is restricted.
AUTHENTICATION_EXTENSION_SCHEMA = "https://stac-extensions.github.io/authentication/v1.1.0/schema.json"

#: The names a restricted asset's ``auth:refs`` point at in ``auth:schemes``.
API_KEY_HEADER_SCHEME = "georiva_api_key_header"
BEARER_SCHEME = "georiva_api_key"
SESSION_SCHEME = "georiva_session"

#: In the order a client should try them: the header every tool can use first (#1005).
DOWNLOAD_AUTH_REFS = (API_KEY_HEADER_SCHEME, BEARER_SCHEME, SESSION_SCHEME)


def download_auth_schemes() -> dict:
    """The ``auth:schemes`` the Download gate accepts: an API key, or a browser session."""
    from django.conf import settings

    from georiva.accounts.authentication import HEADER

    return {
        API_KEY_HEADER_SCHEME: {
            "type": "apiKey",
            "in": "header",
            "name": HEADER,
            "description": f"A GeoRiva API key (grv_...), as `{HEADER}: <key>`. Works in every tool, "
            "QGIS, rasterio and others built on GDAL included.",
        },
        BEARER_SCHEME: {
            "type": "http",
            "scheme": "bearer",
            "description": "A GeoRiva API key (grv_...), as `Authorization: Bearer <key>`. Fails in tools built "
            f"on GDAL (QGIS, rasterio), which send it on to storage after the redirect: use `{HEADER}` there. "
            "A tool that only takes an address can use `?api_key=<key>`.",
        },
        SESSION_SCHEME: {
            "type": "apiKey",
            "in": "cookie",
            "name": settings.SESSION_COOKIE_NAME,
            "description": "A signed-in GeoRiva browser session.",
        },
    }


#: The context key a list of collections puts their Items' CRSs under, asked in one query.
ITEM_CRS = "_item_crs"

#: The context key telling an asset of an Item on several grids to say its own.
OWN_GRID = "_own_grid"

#: The formats of a data asset: what an Item's data entry and a render can name.
DATA_FORMATS = (Asset.Format.COG, Asset.Format.GEOTIFF, Asset.Format.ZARR)


def data_asset_key(variable, asset_format: str) -> str:
    """The key an Item's asset of ``asset_format`` is served under, and the one
    ``item_assets`` and ``renders`` name it by — the three must agree."""
    return f"{variable.slug}_{asset_format}" if asset_format else variable.slug


def data_asset_formats(variable) -> list[tuple[str, str]]:
    """The (format, media type) of each kind of data asset ``variable`` holds, newest first.

    What the Variable's Items actually carry: a COG ingested here, or an array
    of an Upstream store (ADR 0044). One entry per format, at the media type of
    its newest asset; empty while the Variable holds nothing yet.
    """
    from django.db.models import Max

    rows = (
        Asset.objects.filter(variable=variable, format__in=DATA_FORMATS)
        .values("format", "media_type")
        .annotate(newest=Max("pk"))
        .order_by("-newest")
    )
    seen = {}
    for row in rows:
        seen.setdefault(row["format"], row["media_type"])
    return list(seen.items())


def build_style_renders(variable, *, with_colormap: bool, asset_key: str | None) -> dict:
    """``variable``'s named styles as a Render extension ``renders`` object.

    One entry per style, keyed by slug, rendering the data asset served under
    ``asset_key`` over its encoding range; nothing when there is no data asset
    to name, as a render naming an asset no Item has is wrong. The default carries a marker key — the spec has
    no vocabulary for "served when unnamed", and clients need to know. The
    colormap is included on the collection, where each style appears once,
    and left off items, which list by the hundred; the render name is the
    join back to the collection's entry.
    """
    # A sqrt or log Variable's codes follow its curve (#787): the entry says so
    # with an expression to 0–1, so a client following it encodes as Titiler does.
    has_range = variable.value_min is not None and variable.value_max is not None
    expression = has_range and render_expression(variable.value_min, variable.value_max, encoding_curve(variable))
    rescale = [[0.0, 1.0]] if expression else [[variable.value_min, variable.value_max]]
    if asset_key is None:
        return {}
    renders = {}
    for style in variable.styles.all():
        entry = {
            "title": style.name,
            "assets": [asset_key],
            "rescale": rescale,
        }
        if expression:
            entry["expression"] = expression
        if with_colormap:
            # The style's colour table, as Titiler and the browser colour it (#785).
            entry["colormap"] = as_colormap(colour_table(variable, style))
        if style.is_default:
            entry["georiva:default"] = True
        renders[style.slug] = entry
    return renders


_DEFAULT_MEDIA_TYPES = {
    Asset.Format.COG: "image/tiff; application=geotiff; profile=cloud-optimized",
    Asset.Format.GEOTIFF: "image/tiff; application=geotiff",
    Asset.Format.GEOJSON: "application/geo+json",
}


def _data_asset_words(variable, asset_format: str, media_type: str) -> tuple[str, str]:
    """The (title label, description) an ``item_assets`` data entry says of its format."""
    if asset_format == Asset.Format.ZARR:
        if "icechunk" in (media_type or ""):
            return "Icechunk store", f"{variable.name}, from an Icechunk store; open it at the item's time"
        return "Zarr store", f"{variable.name}, from a Zarr store; open it at the item's time"
    if asset_format == Asset.Format.GEOTIFF:
        return "GeoTIFF", f"{variable.name} GeoTIFF"
    return "COG", f"{variable.name} Cloud-Optimized GeoTIFF"


class STACBaseURLMixin:
    """Mixin to provide base URL from request context."""

    def _get_base_url(self):
        request = self.context.get("request")
        return get_base_stac_api_url(request)


class STACLinkSerializer(serializers.Serializer):
    """STAC Link object."""

    rel = serializers.CharField()
    href = serializers.CharField()
    type = serializers.CharField(required=False)
    title = serializers.CharField(required=False)
    method = serializers.CharField(required=False)


class STACProviderSerializer(serializers.Serializer):
    """STAC Provider object."""

    name = serializers.CharField()
    url = serializers.URLField(required=False, allow_null=True)
    roles = serializers.ListField(child=serializers.CharField(), required=False)


class STACAssetSerializer(serializers.Serializer):
    """Serializes GeoRiva Asset to STAC Asset format."""

    href = serializers.CharField()
    type = serializers.CharField(source="media_type")
    title = serializers.CharField(source="name")
    roles = serializers.ListField(child=serializers.CharField())

    def to_representation(self, instance):
        data = super().to_representation(instance)
        request = self.context.get("request")

        # A Remote asset's href is served exactly as stored, so a consumer's own
        # tools read the upstream bytes directly (ADR 0043 §4); a local one is
        # made absolute.
        if request and not instance.location.is_remote:
            data["href"] = get_full_url_by_request(request, instance.url)
        else:
            data["href"] = instance.url

        # A restricted asset's href is the Download gate; say what opens it (ADR 0057 §5).
        if is_restricted(instance):
            data["auth:refs"] = list(DOWNLOAD_AUTH_REFS)

        # A Store asset's href is a whole store. The array is named beside it,
        # and the slice is the Item's own datetime and forecast reference time,
        # so a consumer's tools can open the same field (ADR 0044 §3).
        # A vector Store asset names no array: the two it is computed from are
        # named in its place, with which quantity of them it is (ADR 0048).
        # An array with extra axes is read at one value of each, named too (#830).
        if instance.location.is_store:
            vector = instance.store_vector
            if vector is None:
                data["georiva:array"] = instance.store_array
            else:
                data["georiva:vector"] = vector.published()
            if instance.store_selection:
                data["georiva:selection"] = dict(instance.store_selection)

        # Raster extension for data assets. The bytes hold the source unit;
        # `scale` and `offset` turn them into the served `unit` (ADR 0046 §18),
        # generated here so they follow the Variable's served unit. Statistics
        # are stored raw and served converted; a spread has no offset.
        if instance.is_data:
            variable = instance.variable
            band = {
                "nodata": instance.nodata,
                "scale": variable.scale,
                "offset": variable.offset,
                "unit": variable.unit.symbol if variable.unit else None,
            }
            if instance.stats_min is not None:
                band["statistics"] = {
                    "minimum": variable.served(instance.stats_min),
                    "maximum": variable.served(instance.stats_max),
                    "mean": variable.served(instance.stats_mean),
                    "stddev": None if instance.stats_std is None else variable.served_spread(instance.stats_std),
                }
            data["raster:bands"] = [band]

        # Projection extension: where the Item's assets are on several grids, each says its own; else the Item does.
        grid = instance.grid if self.context.get(OWN_GRID) else None
        if grid is not None:
            across, down = grid.resolution
            data["proj:epsg"] = raster_crs.epsg(grid.crs)
            data["proj:wkt2"] = raster_crs.wkt(grid.crs)
            data["proj:shape"] = [grid.height, grid.width]
            data["proj:transform"] = [across, 0, grid.bounds[0], 0, -down, grid.bounds[3]]

        # File extension
        if instance.file_size:
            data["file:size"] = instance.file_size
        if instance.checksum:
            data["file:checksum"] = instance.checksum

        return {k: v for k, v in data.items() if v is not None}


# =============================================================================
# Item Serializer
# =============================================================================


class STACItemSerializer(serializers.Serializer, STACBaseURLMixin):
    """
    Serializes GeoRiva Item to STAC Item format.

    Expects context to include 'variable' — only assets for that variable
    are included in the output.
    """

    type = serializers.SerializerMethodField()
    stac_version = serializers.SerializerMethodField()
    stac_extensions = serializers.SerializerMethodField()
    id = serializers.SerializerMethodField()
    geometry = serializers.SerializerMethodField()
    bbox = serializers.SerializerMethodField()
    properties = serializers.SerializerMethodField()
    links = serializers.SerializerMethodField()
    assets = serializers.SerializerMethodField()
    collection = serializers.SerializerMethodField()

    def _get_variable(self):
        return self.context.get("variable")

    def get_type(self, obj):
        return "Feature"

    def get_stac_version(self, obj):
        return "1.0.0"

    def get_stac_extensions(self, obj):
        extensions = [
            "https://stac-extensions.github.io/timestamps/v1.1.0/schema.json",
            "https://stac-extensions.github.io/raster/v1.1.0/schema.json",
            "https://stac-extensions.github.io/file/v2.1.0/schema.json",
            "https://stac-extensions.github.io/projection/v1.1.0/schema.json",
        ]
        if obj.is_forecast:
            extensions.append("https://stac-extensions.github.io/forecast/v0.1.0/schema.json")
        variable = self._get_variable()
        if variable is not None and variable.styles.all():
            extensions.append(RENDER_EXTENSION_SCHEMA)
        if self._has_restricted_asset(obj):
            extensions.append(AUTHENTICATION_EXTENSION_SCHEMA)
        return extensions

    def _served_assets(self, obj):
        """The Item's assets this document carries: the context Variable's, or those of
        every active one. A Variable switched off is offered nowhere (#1080).

        Each is handed the context Variable itself, which arrived with its
        collection and catalog, so asking an asset's Download access reads no row.
        """
        variable = self._get_variable()
        for asset in obj.assets.all():
            if variable is not None:
                if asset.variable_id != variable.id:
                    continue
                asset.variable = variable
            elif not asset.variable.is_active:
                continue
            yield asset

    def _has_restricted_asset(self, obj) -> bool:
        return any(is_restricted(asset) for asset in self._served_assets(obj))

    def get_id(self, obj):
        return stac_item_id(obj)

    def _several_grids(self, obj) -> bool:
        """Whether the Item's assets are on several grids: then none of what it says of one is said here."""
        asked = self.context.setdefault("_several_grids", {})
        if obj.pk not in asked:
            asked[obj.pk] = several_grids(obj)
        return asked[obj.pk]

    def _extent(self, obj) -> list | None:
        """The area of the assets this document carries, where the Item's are on several grids; else the Item's.
        The encoded texture of an asset is laid over it."""
        if not self._several_grids(obj):
            return obj.bounds
        extents = [extent for asset in self._served_assets(obj) if (extent := asset.extent)]
        if not extents:
            return obj.bounds
        west, south, east, north = zip(*extents, strict=True)
        return [min(west), min(south), max(east), max(north)]

    def get_geometry(self, obj):
        if obj.geometry:
            return obj.geometry
        if bounds := self._extent(obj):
            west, south, east, north = bounds
            return {
                "type": "Polygon",
                "coordinates": [
                    [
                        [west, south],
                        [east, south],
                        [east, north],
                        [west, north],
                        [west, south],
                    ]
                ],
            }
        return None

    def get_bbox(self, obj):
        return self._extent(obj)

    def get_properties(self, obj):
        variable = self._get_variable()
        variable_name = variable.name if variable else obj.collection.name
        time_resolution = obj.collection.time_resolution or ""
        slot = obj.calendar_slot
        time_label = obj.display_time(time_resolution)
        if obj.is_forecast:
            ref_label = obj.reference_time.strftime("%d %b %Y %H:%M")
            title = f"{variable_name} (Ref {ref_label}) (Valid {time_label})"
        else:
            title = f"{variable_name} ({time_label})"
        description = (variable.description if variable and variable.description else None) or (
            obj.collection.description or None
        )
        if slot:
            # A normal over a baseline is of no one date: its Item's time is a storage key only (ADR 0066 §17).
            start_dt, end_dt = (moment.isoformat() for moment in slots.baseline_span(slot[1]))
        else:
            start_dt, end_dt = self._get_time_range(obj)
        created = obj.created.isoformat() if obj.created else None
        props = {
            "datetime": obj.time.isoformat() if obj.time and not slot else None,
            "title": title,
            "description": description,
            "start_datetime": start_dt,
            "end_datetime": end_dt,
            "created": created,
            "updated": obj.modified.isoformat() if obj.modified else None,
            "published": created,
        }

        # Forecast extension
        if obj.is_forecast:
            props["forecast:reference_datetime"] = obj.reference_time.isoformat()
            props["forecast:horizon"] = iso_duration(obj.horizon)

        # Projection extension; on each asset instead where they are on several grids (``STACAssetSerializer``).
        if not self._several_grids(obj):
            if obj.width and obj.height:
                props["proj:shape"] = [obj.height, obj.width]
            if obj.crs:
                props["proj:epsg"] = raster_crs.epsg(obj.crs)
                props["proj:wkt2"] = raster_crs.wkt(obj.crs)
            if obj.resolution_x and obj.resolution_y:
                props["proj:transform"] = self._build_transform(obj)

        # Render extension — the same names the parent collection's
        # `renders` enumerates, without repeating its colormaps.
        if variable is not None:
            renders = build_style_renders(variable, with_colormap=False, asset_key=self._data_asset_key(obj, variable))
            if renders:
                props["renders"] = renders

        # Authentication extension: what opens a restricted asset's href (ADR 0057 §5).
        if self._has_restricted_asset(obj):
            props["auth:schemes"] = download_auth_schemes()

        # Merge custom properties
        if obj.properties:
            props.update(obj.properties)

        # STAC's datetime is always there; null when start_datetime and end_datetime say the span.
        return {k: v for k, v in props.items() if v is not None or k == "datetime"}

    def _data_asset_key(self, obj, variable) -> str | None:
        """The key of this Item's own data asset of ``variable``, or None when it has none."""
        for asset in obj.assets.all():
            if asset.variable_id == variable.id and asset.format in DATA_FORMATS:
                return data_asset_key(variable, asset.format)
        return None

    def _get_time_range(self, obj):
        """Return (start_datetime, end_datetime) ISO strings based on time_resolution, or (None, None)."""
        t = obj.time
        TR = obj.collection.TimeResolution
        res = obj.collection.time_resolution

        def day_start(dt):
            return dt.replace(hour=0, minute=0, second=0, microsecond=0)

        def day_end(dt):
            return dt.replace(hour=23, minute=59, second=59, microsecond=0)

        if res == TR.DAILY:
            return day_start(t).isoformat(), day_end(t).isoformat()

        if res == TR.PENTADAL:
            start = day_start(t)
            return start.isoformat(), day_end(start + timedelta(days=4)).isoformat()

        if res == TR.DEKADAL:
            day = t.day
            if day <= 10:
                start = t.replace(day=1)
                end = t.replace(day=10)
            elif day <= 20:
                start = t.replace(day=11)
                end = t.replace(day=20)
            else:
                start = t.replace(day=21)
                last = calendar.monthrange(t.year, t.month)[1]
                end = t.replace(day=last)
            return day_start(start).isoformat(), day_end(end).isoformat()

        if res in (TR.MONTHLY, TR.CLIMATOLOGY):
            start = t.replace(day=1)
            last = calendar.monthrange(t.year, t.month)[1]
            end = t.replace(day=last)
            return day_start(start).isoformat(), day_end(end).isoformat()

        if res == TR.SEASONAL:
            start = day_start(t.replace(day=1))
            end_month = t.month + 2
            end_year = t.year + (end_month - 1) // 12
            end_month = (end_month - 1) % 12 + 1
            last = calendar.monthrange(end_year, end_month)[1]
            end = day_end(t.replace(year=end_year, month=end_month, day=last))
            return start.isoformat(), end.isoformat()

        if res == TR.ANNUAL:
            start = t.replace(month=1, day=1)
            end = t.replace(month=12, day=31)
            return day_start(start).isoformat(), day_end(end).isoformat()

        return None, None

    def _build_transform(self, obj) -> list | None:
        if obj.grid_bounds and obj.resolution_x:
            west, south, east, north = obj.grid_bounds
            return [obj.resolution_x, 0, west, 0, -abs(obj.resolution_y), north]
        return None

    def get_links(self, obj):
        base_url = self._get_base_url()
        variable = self._get_variable()
        catalog_slug = obj.collection.catalog.slug
        collection_slug = obj.collection.slug
        variable_slug = variable.slug if variable else collection_slug
        item_id = self.get_id(obj)

        collection_url = f"{base_url}collections/{catalog_slug}/{collection_slug}/{variable_slug}/"
        item_url = f"{collection_url}items/{item_id}/"

        return [
            {"rel": "self", "href": item_url, "type": "application/geo+json"},
            {"rel": "parent", "href": collection_url, "type": "application/json"},
            {"rel": "collection", "href": collection_url, "type": "application/json"},
            {"rel": "root", "href": base_url, "type": "application/json"},
        ]

    def get_assets(self, obj):
        """Only include assets for the context variable."""
        variable = self._get_variable()
        assets = {}
        context = {**self.context, OWN_GRID: self._several_grids(obj)}

        for asset in self._served_assets(obj):
            key = f"{asset.variable.slug}_{asset.format}" if asset.format else asset.variable.slug
            assets[key] = STACAssetSerializer(asset, context=context).data

        # Computed assets from Titiler — derived on demand, never stored
        # (ADR 0021): the colorized thumbnail and the value-encoded texture
        # WeatherLayers unscales client-side. Drawn from a data asset, so an
        # Item holding none (a product's GeoJSON areas) offers neither.
        if variable and self._data_asset_key(obj, variable):
            request = self.context.get("request")
            thumb_href = self._build_thumbnail_href(obj, variable, request)
            if thumb_href:
                assets["thumbnail"] = {
                    "href": thumb_href,
                    "type": "image/webp",
                    "title": "Thumbnail",
                    "roles": ["thumbnail"],
                }
            visual_href = self._build_visual_href(obj, variable, request)
            if visual_href:
                contract = render_contract(variable)
                assets[f"{variable.slug}_visual"] = {
                    "href": visual_href,
                    "type": "image/png",
                    "title": f"{variable.name} (encoded texture)",
                    "description": (
                        "Value-encoded texture rendered on demand from the data asset; decode pixels through "
                        "georiva:encoding's curve and unscale them with imageUnscale."
                    ),
                    "roles": ["visual"],
                    "imageUnscale": contract.image_unscale,
                    # The curve a pixel was encoded through, over the stored range (#787).
                    "georiva:encoding": contract.encoding,
                }

        return assets

    def _build_thumbnail_href(self, obj, variable, request) -> str | None:
        path = titiler_preview_url(obj, variable)
        if request:
            return get_full_url_by_request(request, path)
        return path

    def _build_visual_href(self, obj, variable, request) -> str | None:
        path = titiler_encoded_preview_url(obj, variable)
        if request:
            return get_full_url_by_request(request, path)
        return path

    def get_collection(self, obj):
        variable = self._get_variable()
        collection_slug = obj.collection.slug
        variable_slug = variable.slug if variable else collection_slug
        return f"{collection_slug}/{variable_slug}"


# =============================================================================
# Variable as STAC Collection
# =============================================================================


class STACVariableCollectionSerializer(serializers.Serializer, STACBaseURLMixin):
    """
    Serializes a GeoRiva (Collection, Variable) pair as a STAC Collection.

    This is the core of the virtual collection approach:
    each Variable becomes its own STAC Collection.

    Expects the object to be a Variable instance with its collection
    and catalog accessible via variable.collection.catalog.
    """

    type = serializers.SerializerMethodField()
    stac_version = serializers.SerializerMethodField()
    stac_extensions = serializers.SerializerMethodField()
    id = serializers.SerializerMethodField()
    title = serializers.SerializerMethodField()
    description = serializers.SerializerMethodField()
    license = serializers.SerializerMethodField()
    extent = serializers.SerializerMethodField()
    summaries = serializers.SerializerMethodField()
    links = serializers.SerializerMethodField()
    providers = serializers.SerializerMethodField()
    keywords = serializers.SerializerMethodField()
    item_assets = serializers.SerializerMethodField()
    renders = serializers.SerializerMethodField()

    def to_representation(self, instance):
        data = super().to_representation(instance)
        # A styleless variable carries neither the field nor the extension
        # URI: `renders` is required wherever the extension is declared.
        if not data.get("renders"):
            data.pop("renders", None)
        # A restricted Variable's items link their files through the Download
        # gate; the collection names what opens it (ADR 0057 §5).
        if is_gated(instance):
            data["stac_extensions"].append(AUTHENTICATION_EXTENSION_SCHEMA)
            data["auth:schemes"] = download_auth_schemes()
        return data

    def get_type(self, obj):
        return "Collection"

    def get_stac_version(self, obj):
        return "1.0.0"

    def get_stac_extensions(self, obj):
        extensions = [
            "https://stac-extensions.github.io/item-assets/v1.0.0/schema.json",
        ]
        if obj.collection.is_forecast:
            extensions.append("https://stac-extensions.github.io/forecast/v0.1.0/schema.json")
        if obj.styles.all():
            extensions.append(RENDER_EXTENSION_SCHEMA)
        return extensions

    def get_renders(self, obj):
        formats = self._data_asset_formats(obj)
        asset_key = data_asset_key(obj, formats[0][0]) if formats else None
        return build_style_renders(obj, with_colormap=True, asset_key=asset_key)

    def _data_asset_formats(self, obj):
        """``data_asset_formats``, asked once per serialization: renders and item_assets both read it."""
        cache = self.context.setdefault("_data_asset_formats", {})
        if obj.pk not in cache:
            cache[obj.pk] = data_asset_formats(obj)
        return cache[obj.pk]

    def get_id(self, obj):
        return f"{obj.collection.slug}/{obj.slug}"

    def get_title(self, obj):
        collection = obj.collection
        # If the collection has multiple active variables, prefix with collection name
        variable_count = collection.variables.filter(is_active=True).count()
        if variable_count > 1:
            return f"{collection.name} - {obj.name}"
        return obj.name

    def get_description(self, obj):
        if obj.description:
            return obj.description
        return f"{obj.name} from {obj.collection.catalog.name}"

    def get_license(self, obj):
        return obj.collection.catalog.license or "proprietary"

    def get_extent(self, obj):
        collection = obj.collection
        spatial_bbox = collection.spatial_extent or [-180, -90, 180, 90]

        temporal_interval = [None, None]
        if collection.time_start:
            temporal_interval[0] = collection.time_start.isoformat()
        if collection.time_end:
            temporal_interval[1] = collection.time_end.isoformat()

        return {
            "spatial": {"bbox": [spatial_bbox]},
            "temporal": {"interval": [temporal_interval]},
        }

    def get_summaries(self, obj):
        collection = obj.collection
        summaries = {
            "georiva:variable": obj.slug,
            "georiva:units": obj.unit.symbol if obj.unit else "",
            # Stored in the source unit, served beside georiva:units (ADR 0046 §15).
            "georiva:value_range": list(obj.served_range),
            "georiva:transform": obj.transform_type,
        }

        if collection.time_resolution:
            summaries["georiva:time_resolution"] = collection.time_resolution

        # Projection extension: what the Items' own fields hold. A CRS with no EPSG code is null there, as the
        # extension has it, and its definition stands beside it. No Items, nothing to summarise.
        several = self._item_crs(collection)
        if several:
            summaries["proj:epsg"] = list(dict.fromkeys(raster_crs.epsg(crs) for crs in several))
            uncoded = [raster_crs.wkt(crs) for crs in several if raster_crs.epsg(crs) is None]
            if any(uncoded):
                summaries["proj:wkt2"] = [definition for definition in uncoded if definition]

        # Forecast metadata
        if collection.is_forecast:
            summaries["forecast:is_forecast"] = True
            if collection.forecast_horizon_hours:
                summaries["forecast:horizon_hours"] = collection.forecast_horizon_hours

        return summaries

    def _item_crs(self, collection) -> list[str]:
        """The CRSs of ``collection``'s Items: from the context where a list asked for all of its own at once."""
        asked = self.context.get(ITEM_CRS)
        if asked is None:
            asked = raster_crs.crs_of_collections([collection.pk])
        return asked.get(collection.pk, [])

    def get_item_assets(self, obj):
        """Declare expected assets for this variable."""
        item_assets = {}

        # The data asset(s) its Items actually carry — a COG, or an array of an
        # Upstream store — under the key the Items serve them by. None is
        # declared before the Variable holds any: guessing COG was the bug.
        for asset_format, media_type in self._data_asset_formats(obj):
            label, description = _data_asset_words(obj, asset_format, media_type)
            entry = {
                "title": f"{obj.name} ({label})",
                "description": description,
                "type": media_type or _DEFAULT_MEDIA_TYPES.get(asset_format, ""),
                "roles": ["data"],
            }
            if not entry["type"]:
                del entry["type"]
            if obj.unit:
                entry["unit"] = obj.unit.symbol
            item_assets[data_asset_key(obj, asset_format)] = entry

        # Visual asset — encoded texture derived on demand by Titiler
        # (ADR 0021), advertised here as a contract, not a stored object.
        # Not for a Variable whose Items hold only what Titiler cannot draw
        # (GeoJSON areas); one holding nothing yet is expected to be a raster.
        if not self._data_asset_formats(obj) and Asset.objects.filter(variable=obj).exists():
            return item_assets
        item_assets[f"{obj.slug}_visual"] = {
            "title": f"{obj.name} (encoded texture)",
            "description": f"{obj.name} visualization",
            "type": "image/png",
            "roles": ["visual"],
        }

        return item_assets

    def get_links(self, obj):
        base_url = self._get_base_url()
        catalog_slug = obj.collection.catalog.slug
        collection_slug = obj.collection.slug

        catalog_url = f"{base_url}collections/{catalog_slug}/"
        collection_url = f"{base_url}collections/{catalog_slug}/{collection_slug}/{obj.slug}/"

        links = [
            {"rel": "self", "href": collection_url, "type": "application/json"},
            {"rel": "parent", "href": catalog_url, "type": "application/json", "title": obj.collection.catalog.name},
            {"rel": "root", "href": base_url, "type": "application/json"},
            {"rel": "items", "href": f"{collection_url}items/", "type": "application/geo+json"},
        ]

        if obj.collection.catalog.provider_url:
            links.append(
                {
                    "rel": "license",
                    "href": obj.collection.catalog.provider_url,
                    "title": "Data Provider",
                }
            )

        return links

    def get_providers(self, obj):
        catalog = obj.collection.catalog
        if catalog.provider:
            return [
                {
                    "name": catalog.provider,
                    "url": catalog.provider_url or None,
                    "roles": ["producer"],
                }
            ]
        return []

    def get_keywords(self, obj):
        keywords = [
            obj.collection.catalog.slug,
            obj.collection.slug,
            obj.slug,
        ]
        if obj.unit:
            keywords.append(obj.unit.symbol)
        return keywords


# =============================================================================
# Catalog as STAC Collection (top-level)
# =============================================================================


class STACCatalogAsCollectionSerializer(serializers.Serializer, STACBaseURLMixin):
    """
    Serializes GeoRiva Catalog as a STAC Collection.

    Child links point to virtual per-variable collections.
    """

    type = serializers.SerializerMethodField()
    stac_version = serializers.SerializerMethodField()
    stac_extensions = serializers.SerializerMethodField()
    id = serializers.SlugField(source="slug")
    title = serializers.CharField(source="name")
    description = serializers.CharField()
    license = serializers.CharField(default="proprietary")
    extent = serializers.SerializerMethodField()
    summaries = serializers.SerializerMethodField()
    links = serializers.SerializerMethodField()
    providers = serializers.SerializerMethodField()
    keywords = serializers.SerializerMethodField()

    def get_type(self, obj):
        return "Collection"

    def get_stac_version(self, obj):
        return "1.0.0"

    def get_stac_extensions(self, obj):
        return [
            "https://stac-extensions.github.io/item-assets/v1.0.0/schema.json",
        ]

    def _served_collections(self, obj):
        """This catalog's collections at the tiers the caller may be served.

        The catalog's advertised extent and summaries are derived from its
        collections, so they have to honour the same audience rule the listing
        does — otherwise a private collection's bounds and variable names leak
        through the parent catalog to a caller who cannot fetch it (#273).
        """
        return obj.collections.filter(
            visible_q(self.context["request"]),
            is_active=True,
        )

    def get_extent(self, obj):
        collections = self._served_collections(obj)

        all_bounds = [c.spatial_extent for c in collections if c.spatial_extent]
        if all_bounds:
            spatial_bbox = [
                min(b[0] for b in all_bounds),
                min(b[1] for b in all_bounds),
                max(b[2] for b in all_bounds),
                max(b[3] for b in all_bounds),
            ]
        else:
            spatial_bbox = [-180, -90, 180, 90]

        time_starts = [c.time_start for c in collections if c.time_start]
        time_ends = [c.time_end for c in collections if c.time_end]

        temporal_interval = [
            min(time_starts).isoformat() if time_starts else None,
            max(time_ends).isoformat() if time_ends else None,
        ]

        return {
            "spatial": {"bbox": [spatial_bbox]},
            "temporal": {"interval": [temporal_interval]},
        }

    def get_summaries(self, obj):
        collections = self._served_collections(obj)

        all_variables = set()
        for collection in collections:
            for var in collection.variables.filter(is_active=True):
                all_variables.add(var.slug)

        summaries = {
            "georiva:file_format": obj.file_format,
        }

        if all_variables:
            summaries["georiva:variables"] = sorted(all_variables)

        return summaries

    def get_links(self, obj):
        base_url = self._get_base_url()
        catalog_url = f"{base_url}collections/{obj.slug}/"

        links = [
            {"rel": "self", "href": catalog_url, "type": "application/json"},
            {"rel": "parent", "href": f"{base_url}collections/", "type": "application/json"},
            {"rel": "root", "href": base_url, "type": "application/json"},
        ]

        # Child links — one per variable across the collections this caller may
        # be served. A link is an address plus a title, so an unfiltered list
        # here announced every internal collection's name and structure and
        # invited a fetch that 404s; private ones would have followed (#273).
        for collection in self._served_collections(obj):
            active_variables = list(collection.variables.filter(is_active=True).order_by(*Variable.display_order()))
            variable_count = len(active_variables)
            for variable in active_variables:
                title = f"{collection.name} - {variable.name}" if variable_count > 1 else variable.name
                links.append(
                    {
                        "rel": "child",
                        "href": f"{base_url}collections/{obj.slug}/{collection.slug}/{variable.slug}/",
                        "type": "application/json",
                        "title": title,
                    }
                )

        # Provider/license link
        if obj.provider_url:
            links.append(
                {
                    "rel": "license",
                    "href": obj.provider_url,
                    "title": obj.provider or "Data Provider",
                }
            )

        return links

    def get_providers(self, obj):
        if obj.provider:
            return [
                {
                    "name": obj.provider,
                    "url": obj.provider_url or None,
                    "roles": ["producer", "licensor"],
                }
            ]
        return []

    def get_keywords(self, obj):
        keywords = [obj.slug]
        if obj.file_format:
            keywords.append(obj.file_format)
        if obj.provider:
            keywords.append(obj.provider.lower().replace(" ", "-"))
        return keywords


# =============================================================================
# Root Catalog
# =============================================================================


class STACRootCatalogSerializer(serializers.Serializer, STACBaseURLMixin):
    """Root STAC Catalog — landing page."""

    type = serializers.SerializerMethodField()
    stac_version = serializers.SerializerMethodField()
    id = serializers.SerializerMethodField()
    title = serializers.SerializerMethodField()
    description = serializers.SerializerMethodField()
    conformsTo = serializers.SerializerMethodField()
    links = serializers.SerializerMethodField()

    def get_type(self, obj):
        return "Catalog"

    def get_stac_version(self, obj):
        return "1.0.0"

    def get_id(self, obj):
        return obj.get("id", "georiva")

    def get_title(self, obj):
        return obj.get("title", "GeoRiva STAC API")

    def get_description(self, obj):
        return obj.get("description", "Geospatial data catalog for Earth observation and meteorological data")

    def get_conformsTo(self, obj):
        return [
            "https://api.stacspec.org/v1.0.0/core",
            "https://api.stacspec.org/v1.0.0/collections",
            "https://api.stacspec.org/v1.0.0/ogcapi-features",
            "https://api.stacspec.org/v1.0.0/item-search",
            "https://api.stacspec.org/v1.0.0/item-search#filter",
            "http://www.opengis.net/spec/ogcapi-features-1/1.0/conf/core",
            "http://www.opengis.net/spec/ogcapi-features-1/1.0/conf/geojson",
        ]

    def get_links(self, obj):
        base_url = self._get_base_url()

        links = [
            {"rel": "self", "href": base_url, "type": "application/json", "title": "This catalog"},
            {"rel": "root", "href": base_url, "type": "application/json", "title": "Root catalog"},
            {"rel": "conformance", "href": f"{base_url}conformance/", "type": "application/json"},
            {"rel": "data", "href": f"{base_url}collections/", "type": "application/json", "title": "Collections"},
            {"rel": "search", "href": f"{base_url}search/", "type": "application/geo+json", "method": "GET"},
            {"rel": "search", "href": f"{base_url}search/", "type": "application/geo+json", "method": "POST"},
            {
                "rel": "service-desc",
                "href": f"{base_url}openapi/",
                "type": "application/vnd.oai.openapi+json;version=3.0",
                "title": "OpenAPI definition",
            },
        ]

        # Child links to each Catalog
        for catalog in obj.get("catalogs", []):
            if catalog.is_active:
                links.append(
                    {
                        "rel": "child",
                        "href": f"{base_url}collections/{catalog.slug}/",
                        "type": "application/json",
                        "title": catalog.name,
                    }
                )

        return links


# =============================================================================
# List serializers
# =============================================================================


class STACCatalogListSerializer(serializers.Serializer, STACBaseURLMixin):
    """
    List of Catalogs (as Collections) — response for /collections/.
    """

    collections = serializers.SerializerMethodField()
    links = serializers.SerializerMethodField()

    def get_collections(self, obj):
        catalogs = obj.get("catalogs", [])
        return [STACCatalogAsCollectionSerializer(c, context=self.context).data for c in catalogs if c.is_active]

    def get_links(self, obj):
        base_url = self._get_base_url()
        return [
            {"rel": "self", "href": f"{base_url}collections/", "type": "application/json"},
            {"rel": "root", "href": base_url, "type": "application/json"},
        ]


class STACVariableCollectionListSerializer(serializers.Serializer, STACBaseURLMixin):
    """
    List of variable collections within a Catalog.
    Response for /collections/{catalog}/collections/.
    """

    collections = serializers.SerializerMethodField()
    links = serializers.SerializerMethodField()

    def get_collections(self, obj):
        variables = list(obj.get("variables", []))
        context = {**self.context, ITEM_CRS: raster_crs.crs_of_collections(v.collection_id for v in variables)}
        return [STACVariableCollectionSerializer(v, context=context).data for v in variables]

    def get_links(self, obj):
        base_url = self._get_base_url()
        catalog = obj.get("catalog")
        catalog_url = f"{base_url}collections/{catalog.slug}/" if catalog else base_url

        return [
            {"rel": "self", "href": f"{catalog_url}collections/", "type": "application/json"},
            {"rel": "parent", "href": catalog_url, "type": "application/json"},
            {"rel": "root", "href": base_url, "type": "application/json"},
        ]


# =============================================================================
# Item Collection (FeatureCollection)
# =============================================================================


class STACItemCollectionSerializer(serializers.Serializer):
    """
    Serializes a list of Items to STAC ItemCollection (FeatureCollection).

    Expects context to include 'variable' for asset filtering.
    """

    type = serializers.SerializerMethodField()
    features = serializers.SerializerMethodField()
    links = serializers.SerializerMethodField()
    context = serializers.SerializerMethodField()
    numberMatched = serializers.IntegerField(source="total_count", required=False)
    numberReturned = serializers.SerializerMethodField()

    def get_type(self, obj):
        return "FeatureCollection"

    def get_features(self, obj):
        items = obj.get("items", [])
        return [STACItemSerializer(item, context=self.context).data for item in items]

    def get_links(self, obj):
        request = self.context.get("request")
        links = []

        if request:
            current_url = get_full_url_by_request(request, request.get_full_path())
            links.append(
                {
                    "rel": "self",
                    "href": current_url,
                    "type": "application/geo+json",
                }
            )

            # Collection link
            variable = self.context.get("variable")
            collection = obj.get("collection")
            if collection and variable:
                base_url = get_base_stac_api_url(request)
                collection_url = f"{base_url}collections/{collection.catalog.slug}/{collection.slug}/{variable.slug}/"
                links.append(
                    {
                        "rel": "collection",
                        "href": collection_url,
                        "type": "application/json",
                    }
                )

            # Pagination
            if obj.get("next_token"):
                next_url = self._build_pagination_url(current_url, obj["next_token"])
                links.append(
                    {
                        "rel": "next",
                        "href": next_url,
                        "type": "application/geo+json",
                    }
                )

            if obj.get("prev_token"):
                prev_url = self._build_pagination_url(current_url, obj["prev_token"])
                links.append(
                    {
                        "rel": "prev",
                        "href": prev_url,
                        "type": "application/geo+json",
                    }
                )

        return links

    def _build_pagination_url(self, base_url: str, token: str) -> str:
        if "?" in base_url:
            return f"{base_url}&token={token}"
        return f"{base_url}?token={token}"

    def get_context(self, obj):
        return {
            "returned": len(obj.get("items", [])),
            "matched": obj.get("total_count"),
            "limit": obj.get("limit", 100),
        }

    def get_numberReturned(self, obj):
        return len(obj.get("items", []))
