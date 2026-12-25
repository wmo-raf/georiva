"""
GeoRiva STAC API OpenAPI Schema

Generates OpenAPI 3.0 specification for the STAC API.
Access via: GET /stac/openapi/, the landing page's `service-desc` link
"""

from rest_framework.decorators import api_view, renderer_classes
from rest_framework.request import Request
from rest_framework.response import Response

from georiva.core.utils import get_base_stac_api_url

from .filters import GEOMETRY_TYPES
from .renderers import OpenAPIRenderer, STACJSONRenderer


def get_openapi_schema(request: Request) -> dict:
    """Generate OpenAPI 3.0 schema for STAC API."""

    base_url = get_base_stac_api_url(request)

    return {
        "openapi": "3.0.3",
        "info": {
            "title": "GeoRiva STAC API",
            "description": "SpatioTemporal Asset Catalog API for Earth observation and meteorological data",
            "version": "1.0.0",
            "contact": {
                "name": "GeoRiva Support",
            },
            "license": {
                "name": "MIT",
            },
        },
        "servers": [{"url": base_url, "description": "GeoRiva STAC API"}],
        "tags": [
            {"name": "Core", "description": "STAC API core endpoints"},
            {"name": "Collections", "description": "Collection management"},
            {"name": "Items", "description": "Item access (OGC API Features)"},
            {"name": "Search", "description": "Cross-collection search"},
        ],
        "paths": {
            "/": {
                "get": {
                    "tags": ["Core"],
                    "summary": "Landing Page",
                    "description": "Returns the root STAC Catalog",
                    "operationId": "getLandingPage",
                    "responses": {
                        "200": {
                            "description": "STAC Catalog",
                            "content": {"application/json": {"schema": {"$ref": "#/components/schemas/Catalog"}}},
                        }
                    },
                }
            },
            "/conformance/": {
                "get": {
                    "tags": ["Core"],
                    "summary": "Conformance Classes",
                    "operationId": "getConformance",
                    "responses": {
                        "200": {
                            "description": "Conformance declaration",
                            "content": {"application/json": {"schema": {"$ref": "#/components/schemas/Conformance"}}},
                        }
                    },
                }
            },
            "/collections/": {
                "get": {
                    "tags": ["Collections"],
                    "summary": "List Collections",
                    "operationId": "getCollections",
                    "responses": {
                        "200": {
                            "description": "List of STAC Collections",
                            "content": {"application/json": {"schema": {"$ref": "#/components/schemas/Collections"}}},
                        }
                    },
                }
            },
            "/collections/{catalogId}/{collectionId}/{variableId}/": {
                "get": {
                    "tags": ["Collections"],
                    "summary": "Get Collection",
                    "operationId": "getCollection",
                    "parameters": [
                        {"$ref": "#/components/parameters/catalogId"},
                        {"$ref": "#/components/parameters/collectionId"},
                        {"$ref": "#/components/parameters/variableId"},
                    ],
                    "responses": {
                        "200": {
                            "description": "STAC Collection",
                            "content": {"application/json": {"schema": {"$ref": "#/components/schemas/Collection"}}},
                        },
                        "404": {"description": "Collection not found"},
                    },
                }
            },
            "/collections/{catalogId}/{collectionId}/{variableId}/items/": {
                "get": {
                    "tags": ["Items"],
                    "summary": "List Items",
                    "operationId": "getItems",
                    "parameters": [
                        {"$ref": "#/components/parameters/catalogId"},
                        {"$ref": "#/components/parameters/collectionId"},
                        {"$ref": "#/components/parameters/variableId"},
                        {"$ref": "#/components/parameters/ids"},
                        {"$ref": "#/components/parameters/limit"},
                        {"$ref": "#/components/parameters/datetime"},
                        {"$ref": "#/components/parameters/bbox"},
                        {"$ref": "#/components/parameters/intersects"},
                        {"$ref": "#/components/parameters/token"},
                    ],
                    "responses": {
                        "200": {
                            "description": "STAC ItemCollection (GeoJSON FeatureCollection)",
                            "content": {
                                "application/geo+json": {"schema": {"$ref": "#/components/schemas/ItemCollection"}}
                            },
                        },
                        "400": {"description": "A parameter cannot be read or is not supported"},
                    },
                }
            },
            "/collections/{catalogId}/{collectionId}/{variableId}/items/{itemId}/": {
                "get": {
                    "tags": ["Items"],
                    "summary": "Get Item",
                    "operationId": "getItem",
                    "parameters": [
                        {"$ref": "#/components/parameters/catalogId"},
                        {"$ref": "#/components/parameters/collectionId"},
                        {"$ref": "#/components/parameters/variableId"},
                        {"$ref": "#/components/parameters/itemId"},
                    ],
                    "responses": {
                        "200": {
                            "description": "STAC Item (GeoJSON Feature)",
                            "content": {"application/geo+json": {"schema": {"$ref": "#/components/schemas/Item"}}},
                        },
                        "404": {"description": "Item not found"},
                    },
                }
            },
            "/search/": {
                "get": {
                    "tags": ["Search"],
                    "summary": "Search Items (GET)",
                    "operationId": "searchItemsGet",
                    "parameters": [
                        {"$ref": "#/components/parameters/collections"},
                        {"$ref": "#/components/parameters/ids"},
                        {"$ref": "#/components/parameters/limit"},
                        {"$ref": "#/components/parameters/datetime"},
                        {"$ref": "#/components/parameters/bbox"},
                        {"$ref": "#/components/parameters/intersects"},
                        {"$ref": "#/components/parameters/token"},
                    ],
                    "responses": {
                        "200": {
                            "description": "Search results",
                            "content": {
                                "application/geo+json": {"schema": {"$ref": "#/components/schemas/ItemCollection"}}
                            },
                        },
                        "400": {"description": "A parameter cannot be read or is not supported"},
                    },
                },
                "post": {
                    "tags": ["Search"],
                    "summary": "Search Items (POST)",
                    "operationId": "searchItemsPost",
                    "requestBody": {
                        "description": "Search parameters",
                        "content": {"application/json": {"schema": {"$ref": "#/components/schemas/SearchBody"}}},
                    },
                    "responses": {
                        "200": {
                            "description": "Search results",
                            "content": {
                                "application/geo+json": {"schema": {"$ref": "#/components/schemas/ItemCollection"}}
                            },
                        },
                        "400": {"description": "A parameter cannot be read or is not supported"},
                    },
                },
            },
        },
        "components": {
            "parameters": {
                "catalogId": {
                    "name": "catalogId",
                    "in": "path",
                    "required": True,
                    "schema": {"type": "string"},
                    "description": "Catalog identifier (slug)",
                },
                "collectionId": {
                    "name": "collectionId",
                    "in": "path",
                    "required": True,
                    "schema": {"type": "string"},
                    "description": "GeoRiva Collection slug",
                },
                "variableId": {
                    "name": "variableId",
                    "in": "path",
                    "required": True,
                    "schema": {"type": "string"},
                    "description": "Variable slug within the Collection",
                },
                "itemId": {
                    "name": "itemId",
                    "in": "path",
                    "required": True,
                    "schema": {"type": "string"},
                    "description": "Item identifier",
                },
                "limit": {
                    "name": "limit",
                    "in": "query",
                    "required": False,
                    "schema": {"type": "integer", "default": 100, "maximum": 1000},
                    "description": "Maximum number of items to return",
                },
                "datetime": {
                    "name": "datetime",
                    "in": "query",
                    "required": False,
                    "schema": {"type": "string"},
                    "description": (
                        "Datetime filter (RFC 3339). Single datetime or range: start/end. A day with no time "
                        "(2024-01-31) is the whole of that day, in UTC"
                    ),
                    "example": "2024-01-01T00:00:00Z/2024-01-31T23:59:59Z",
                },
                "bbox": {
                    "name": "bbox",
                    "in": "query",
                    "required": False,
                    "schema": {"type": "string"},
                    "description": (
                        "Bounding box filter: west,south,east,north, or six numbers with heights, which are not used. "
                        "A west past the east crosses 180 degrees"
                    ),
                    "example": "-10,35,5,45",
                },
                "token": {
                    "name": "token",
                    "in": "query",
                    "required": False,
                    "schema": {"type": "string"},
                    "description": "Which page, taken from the `next` link; not to be built by hand",
                },
                "collections": {
                    "name": "collections",
                    "in": "query",
                    "required": False,
                    "schema": {"type": "array", "items": {"type": "string"}},
                    "description": (
                        "Collection IDs to search: `{catalog}/{collection}/{variable}`, or a catalog's own id for all "
                        "of its variables"
                    ),
                    "style": "form",
                    "explode": False,
                },
                "ids": {
                    "name": "ids",
                    "in": "query",
                    "required": False,
                    "schema": {"type": "array", "items": {"type": "string"}},
                    "description": "Item IDs to find; one that names no item finds nothing",
                    "style": "form",
                    "explode": False,
                },
                "intersects": {
                    "name": "intersects",
                    "in": "query",
                    "required": False,
                    "content": {"application/json": {"schema": {"$ref": "#/components/schemas/Intersects"}}},
                    "description": "GeoJSON geometry, matched by its bounding box",
                },
            },
            "schemas": {
                "Catalog": {
                    "type": "object",
                    "required": ["type", "stac_version", "id", "description", "links"],
                    "properties": {
                        "type": {"type": "string", "enum": ["Catalog"]},
                        "stac_version": {"type": "string"},
                        "id": {"type": "string"},
                        "title": {"type": "string"},
                        "description": {"type": "string"},
                        "conformsTo": {"type": "array", "items": {"type": "string"}},
                        "links": {"type": "array", "items": {"$ref": "#/components/schemas/Link"}},
                    },
                },
                "Conformance": {
                    "type": "object",
                    "properties": {
                        "conformsTo": {"type": "array", "items": {"type": "string"}},
                    },
                },
                "Collections": {
                    "type": "object",
                    "properties": {
                        "collections": {"type": "array", "items": {"$ref": "#/components/schemas/Collection"}},
                        "links": {"type": "array", "items": {"$ref": "#/components/schemas/Link"}},
                    },
                },
                "Collection": {
                    "type": "object",
                    "required": ["type", "stac_version", "id", "description", "license", "extent", "links"],
                    "properties": {
                        "type": {"type": "string", "enum": ["Collection"]},
                        "stac_version": {"type": "string"},
                        "id": {"type": "string"},
                        "title": {"type": "string"},
                        "description": {"type": "string"},
                        "license": {"type": "string"},
                        "extent": {"$ref": "#/components/schemas/Extent"},
                        "summaries": {"type": "object"},
                        "links": {"type": "array", "items": {"$ref": "#/components/schemas/Link"}},
                        "providers": {"type": "array", "items": {"$ref": "#/components/schemas/Provider"}},
                    },
                },
                "Extent": {
                    "type": "object",
                    "properties": {
                        "spatial": {
                            "type": "object",
                            "properties": {
                                "bbox": {"type": "array", "items": {"type": "array", "items": {"type": "number"}}},
                            },
                        },
                        "temporal": {
                            "type": "object",
                            "properties": {
                                "interval": {
                                    "type": "array",
                                    "items": {"type": "array", "items": {"type": "string", "nullable": True}},
                                },
                            },
                        },
                    },
                },
                "ItemCollection": {
                    "type": "object",
                    "required": ["type", "features"],
                    "properties": {
                        "type": {"type": "string", "enum": ["FeatureCollection"]},
                        "features": {"type": "array", "items": {"$ref": "#/components/schemas/Item"}},
                        "links": {"type": "array", "items": {"$ref": "#/components/schemas/Link"}},
                        "numberMatched": {
                            "type": "integer",
                            "description": "Features matching over all pages, counted when the first was read",
                        },
                        "numberReturned": {"type": "integer"},
                        "context": {
                            "type": "object",
                            "properties": {
                                "returned": {"type": "integer"},
                                "matched": {"type": "integer"},
                                "limit": {"type": "integer"},
                            },
                        },
                    },
                },
                "Item": {
                    "type": "object",
                    "required": ["type", "stac_version", "id", "geometry", "bbox", "properties", "links", "assets"],
                    "properties": {
                        "type": {"type": "string", "enum": ["Feature"]},
                        "stac_version": {"type": "string"},
                        "stac_extensions": {"type": "array", "items": {"type": "string"}},
                        "id": {"type": "string"},
                        "geometry": {"type": "object"},
                        "bbox": {"type": "array", "items": {"type": "number"}},
                        "properties": {"type": "object"},
                        "links": {"type": "array", "items": {"$ref": "#/components/schemas/Link"}},
                        "assets": {"type": "object", "additionalProperties": {"$ref": "#/components/schemas/Asset"}},
                        "collection": {"type": "string"},
                    },
                },
                "Asset": {
                    "type": "object",
                    "required": ["href"],
                    "properties": {
                        "href": {"type": "string", "format": "uri"},
                        "type": {"type": "string"},
                        "title": {"type": "string"},
                        "roles": {"type": "array", "items": {"type": "string"}},
                        "file:size": {"type": "integer"},
                        "raster:bands": {"type": "array", "items": {"type": "object"}},
                    },
                },
                "Link": {
                    "type": "object",
                    "required": ["rel", "href"],
                    "properties": {
                        "rel": {"type": "string"},
                        "href": {"type": "string", "format": "uri"},
                        "type": {"type": "string"},
                        "title": {"type": "string"},
                        "method": {"type": "string", "enum": ["GET", "POST"]},
                        "body": {"type": "object", "description": "What to send, when the method is POST"},
                    },
                },
                "Provider": {
                    "type": "object",
                    "properties": {
                        "name": {"type": "string"},
                        "url": {"type": "string", "format": "uri"},
                        "roles": {"type": "array", "items": {"type": "string"}},
                    },
                },
                "Intersects": {
                    "type": "object",
                    "description": "GeoJSON geometry, matched by its bounding box",
                    "required": ["type", "coordinates"],
                    "properties": {
                        "type": {"type": "string", "enum": list(GEOMETRY_TYPES)},
                        "coordinates": {"type": "array", "items": {}},
                    },
                },
                "SearchBody": {
                    "type": "object",
                    "properties": {
                        "collections": {"type": "array", "items": {"type": "string"}},
                        "ids": {"type": "array", "items": {"type": "string"}},
                        "bbox": {"type": "array", "items": {"type": "number"}, "minItems": 4, "maxItems": 6},
                        "datetime": {"type": "string"},
                        "limit": {"type": "integer", "default": 100, "maximum": 1000},
                        "intersects": {"$ref": "#/components/schemas/Intersects"},
                        "token": {
                            "type": "string",
                            "description": "Which page, taken from the body of the `next` link",
                        },
                    },
                },
            },
        },
    }


@api_view(["GET"])
@renderer_classes([OpenAPIRenderer, STACJSONRenderer])
def openapi_view(request: Request) -> Response:
    """Serve OpenAPI schema."""
    schema = get_openapi_schema(request)
    return Response(schema, content_type="application/vnd.oai.openapi+json;version=3.0")
