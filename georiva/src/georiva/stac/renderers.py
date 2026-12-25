from rest_framework.renderers import JSONRenderer


class GeoJSONRenderer(JSONRenderer):
    """Renderer for application/geo+json content type."""

    media_type = "application/geo+json"
    format = "geojson"


class OpenAPIRenderer(JSONRenderer):
    """Renderer for an OpenAPI document. A client may ask for the type with its version or without."""

    media_type = "application/vnd.oai.openapi+json"
    format = "openapi"


class STACJSONRenderer(JSONRenderer):
    """Renderer for application/json with STAC compatibility."""

    media_type = "application/json"
    format = "json"
