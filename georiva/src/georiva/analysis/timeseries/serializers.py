"""
Request and response serializers for the timeseries API.
"""

from __future__ import annotations

from rest_framework import serializers

from georiva.core.utils import whole_day_end

# ---------------------------------------------------------------------------
# Shared fields
# ---------------------------------------------------------------------------


class VariablePathField(serializers.CharField):
    """
    Parses and validates ``catalog_slug/collection_slug/variable_slug``.

    Returns a resolved ``Variable`` instance via ``to_internal_value``.

    The address is bare — no organisation segment — because the analysis root is
    self-contained per host like STAC's and EDR's (#271). The organisation comes
    from the request, so a caller naming another institution's catalog gets
    "not found" rather than that institution's numbers. A serializer built
    without a request in its context therefore cannot resolve anything at all:
    that is the fail-closed half, and it is why the request is not optional.

    Resolution is also where visibility is enforced, and submission is the only
    place it can be. ``/api/jobs/`` is org-agnostic by decision (ADR 0012) and
    its ids are sequential integers, so nothing downstream of a created job
    re-checks who may see what. Anything this field lets through is therefore
    through for good — which is why the same tiers the serving planes honour are
    honoured here, while the caller is still identified (#273).
    """

    def to_internal_value(self, data: str):
        value = super().to_internal_value(data)
        parts = value.strip("/").split("/")
        if len(parts) != 3:
            raise serializers.ValidationError(
                "Must be catalog_slug/collection_slug/variable_slug, "
                f"e.g. chirps/chirps-monthly/precipitation. Got: {value!r}"
            )
        catalog_slug, collection_slug, variable_slug = parts

        from georiva.core.models import Collection, Variable
        from georiva.organisations.access import scoped_queryset

        request = self.context.get("request")
        if request is None:
            raise serializers.ValidationError(
                "This field cannot resolve a variable without a request to take the organisation from."
            )

        variables = scoped_queryset(
            request,
            Variable.objects.filter(
                is_active=True,
                collection__in=Collection.objects.visible_to(request),
            ),
        )
        try:
            return variables.select_related(
                "collection",
                "collection__catalog",
                "unit",
            ).get(
                slug=variable_slug,
                collection__slug=collection_slug,
                collection__catalog__slug=catalog_slug,
            )
        except Variable.DoesNotExist:
            raise serializers.ValidationError(f"Variable not found or inactive: {value!r}") from None


class RangeEndField(serializers.DateTimeField):
    """Where a time range ends: a day with no time is the whole of that day, in UTC (#1082)."""

    def to_internal_value(self, value):
        return whole_day_end(value) or super().to_internal_value(value)


# ---------------------------------------------------------------------------
# Request serializers
# ---------------------------------------------------------------------------

TIME_END_HELP = "The last valid time to read, included (ISO 8601). A day with no time is the whole of that day, in UTC."

REFERENCE_TIME_HELP = (
    "The forecast run to read: its reference time (ISO 8601), or 'latest' for the Collection's newest "
    "complete (closed) run, as the runs API's latest_complete. Omitted: one value per valid time, from "
    "the newest run holding it. A 400 if the Collection has no runs, names no such run, or has no "
    "complete run for 'latest'."
)


class RunSelectionMixin(serializers.Serializer):
    """``reference_time``: which forecast run the series is read from (#903).

    Validated against the resolved Variable's Collection, so it is resolved in
    :meth:`validate` to the run's reference time — a ``datetime``, or None when
    no run was asked for.
    """

    reference_time = serializers.CharField(required=False, allow_blank=True, default="", help_text=REFERENCE_TIME_HELP)

    def validate(self, attrs):
        attrs = super().validate(attrs)
        start = attrs.get("time_start")
        end = attrs.get("time_end")
        if start and end and start > end:
            raise serializers.ValidationError("time_start must not be after time_end.")

        from .service import RunNotSelectable, selected_run

        asked = attrs.get("reference_time") or ""
        if not asked.strip():
            attrs["reference_time"] = None
            return attrs
        try:
            attrs["reference_time"] = selected_run(attrs["variable"].collection, asked)
        except RunNotSelectable as exc:
            raise serializers.ValidationError({"reference_time": str(exc)}) from None
        return attrs


class PointRequestSerializer(RunSelectionMixin, serializers.Serializer):
    variable = VariablePathField(help_text="catalog_slug/collection_slug/variable_slug")
    lat = serializers.FloatField(min_value=-90.0, max_value=90.0)
    lon = serializers.FloatField(min_value=-180.0, max_value=180.0)
    time_start = serializers.DateTimeField(required=False, default=None)
    time_end = RangeEndField(required=False, default=None, help_text=TIME_END_HELP)


class AreaRequestSerializer(RunSelectionMixin, serializers.Serializer):
    AGGREGATIONS = ["mean", "sum", "min", "max", "std"]

    variable = VariablePathField(help_text="catalog_slug/collection_slug/variable_slug")
    geometry = serializers.JSONField(help_text="GeoJSON geometry (Polygon or MultiPolygon)")
    aggregation = serializers.ChoiceField(
        choices=AGGREGATIONS,
        default="mean",
    )
    time_start = serializers.DateTimeField(required=False, default=None)
    time_end = RangeEndField(required=False, default=None, help_text=TIME_END_HELP)

    def validate_geometry(self, value):
        """Check geometry is a valid GeoJSON Polygon or MultiPolygon."""
        if not isinstance(value, dict):
            raise serializers.ValidationError("Must be a GeoJSON geometry object.")

        geom_type = value.get("type")
        if geom_type not in ("Polygon", "MultiPolygon"):
            raise serializers.ValidationError(f"geometry.type must be Polygon or MultiPolygon, got {geom_type!r}.")
        if "coordinates" not in value:
            raise serializers.ValidationError("geometry must have a 'coordinates' key.")

        from shapely.errors import ShapelyError
        from shapely.geometry import shape
        from shapely.validation import explain_validity

        # What shapely raises depends on where in the coordinates it gives up.
        try:
            geom = shape(value)
        except (ValueError, TypeError, LookupError, AttributeError, ShapelyError):
            raise serializers.ValidationError(f"geometry.coordinates are not those of a {geom_type}.") from None
        if geom.is_empty:
            raise serializers.ValidationError("geometry is empty.")
        if not geom.is_valid:
            raise serializers.ValidationError(f"Invalid geometry: {explain_validity(geom)}")

        return value


# ---------------------------------------------------------------------------
# Response serializers
# ---------------------------------------------------------------------------


class TimeseriesValueSerializer(serializers.Serializer):
    time = serializers.DateTimeField()
    value = serializers.FloatField(allow_null=True)


class PointResponseSerializer(serializers.Serializer):
    variable = serializers.CharField()
    units = serializers.CharField()
    lat = serializers.FloatField()
    lon = serializers.FloatField()
    reference_time = serializers.DateTimeField(
        allow_null=True,
        help_text="The forecast run the series was read from, when one was selected; null otherwise.",
    )
    time_start = serializers.DateTimeField(allow_null=True)
    time_end = serializers.DateTimeField(allow_null=True)
    count = serializers.IntegerField()
    data = TimeseriesValueSerializer(many=True)


class AreaResponseSerializer(serializers.Serializer):
    variable = serializers.CharField()
    units = serializers.CharField()
    aggregation = serializers.CharField()
    reference_time = serializers.DateTimeField(
        allow_null=True,
        help_text="The forecast run the series was read from, when one was selected; null otherwise.",
    )
    time_start = serializers.DateTimeField(allow_null=True)
    time_end = serializers.DateTimeField(allow_null=True)
    count = serializers.IntegerField()
    data = TimeseriesValueSerializer(many=True)
