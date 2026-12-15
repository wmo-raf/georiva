"""The area map's request for its statistics: POST /api/analysis/area-statistics/ (ADR 0065)."""

import logging

from django.http import Http404
from django.utils.translation import gettext as _
from drf_spectacular.utils import extend_schema
from rest_framework import serializers, status
from rest_framework.response import Response
from rest_framework.views import APIView

from georiva.core.models import Asset, Collection, Variable
from georiva.organisations.access import scoped_queryset

from .area_map import area_map
from .on_view import Busy, ensure_level_stats
from .service import level_has_values, offered_levels, tiles_version

logger = logging.getLogger(__name__)


class AreaStatisticsRequestSerializer(serializers.Serializer):
    asset = serializers.IntegerField(help_text="The asset drawn on the map, a COG.")
    level = serializers.IntegerField(help_text="A boundary level its collection lists: 1, 2 or 3.")


class AreaStatisticsResponseSerializer(serializers.Serializer):
    computed = serializers.BooleanField(help_text="Whether this request computed them, rather than finding them there.")
    has_values = serializers.BooleanField(help_text="False when no area of the level has a value: its map is blank.")
    version = serializers.CharField(
        help_text="Add it to the tile address as `v`, so an outdated cached tile is not shown."
    )
    statistic = serializers.ChoiceField(
        choices=Variable.AreaStatistic.choices, help_text="The statistic to show: the tiles' property of that name."
    )
    statistic_label = serializers.CharField(help_text="What the statistic is called.")
    unit = serializers.CharField(help_text="The unit of the stops, the legend and the tiles: the served one.")
    stops = serializers.ListField(
        child=serializers.ListField(),
        help_text=(
            "`[[value, [r, g, b, a]], ...]`, ascending, each channel 0–255. Colours blend between stops and the end "
            "ones reach beyond. Where two stops share a value the first colour is the value's own and the second "
            "starts just above it. Empty when there is nothing to draw."
        ),
    )
    legend = serializers.DictField(
        allow_null=True,
        help_text="The bar to draw beside the map, its `title` naming the statistic, with a `note` or an empty one.",
    )


class AreaStatisticsView(APIView):
    """
    Have one asset's area statistics at one boundary level ready to be drawn.

    Answers once the rows are there and up to date, computing them if they are
    not. Whoever may see the collection may ask, anonymous visitors to a public
    one included: the request names an asset and a level, never a geometry, so
    the work there is to ask for is finite and each piece is done once.

    503 when it cannot be computed now and may be asked again.
    """

    @extend_schema(request=AreaStatisticsRequestSerializer, responses={200: AreaStatisticsResponseSerializer})
    def post(self, request):
        serializer = AreaStatisticsRequestSerializer(data=request.data)
        serializer.is_valid(raise_exception=True)
        level = serializer.validated_data["level"]
        asset = self._asset(request, serializer.validated_data["asset"])

        if level not in offered_levels(asset.item.collection):
            return Response(
                {"detail": _("This dataset has no area map at that level.")}, status=status.HTTP_400_BAD_REQUEST
            )
        try:
            computed = ensure_level_stats(asset, level)
        except Busy:
            return Response(
                {"detail": _("Other areas are being computed just now. Try again in a moment.")},
                status=status.HTTP_503_SERVICE_UNAVAILABLE,
                headers={"Retry-After": "5"},
            )
        except Exception:
            logger.exception("Area statistics failed for asset %d at level %d", asset.pk, level)
            return Response(
                {"detail": _("The areas could not be computed.")}, status=status.HTTP_500_INTERNAL_SERVER_ERROR
            )
        return Response(
            {
                "computed": computed,
                "has_values": level_has_values(asset, level),
                "version": tiles_version(asset, level),
                **area_map(asset, level),
            }
        )

    def _asset(self, request, pk):
        # COGs only: area statistics are not computed over a Store asset (ADR 0065 §12).
        assets = scoped_queryset(
            request,
            Asset.objects.filter(
                format=Asset.Format.COG,
                variable__is_active=True,
                item__collection__in=Collection.objects.visible_to(request),
            ),
        )
        assets = assets.select_related("item__collection__catalog", "variable__unit", "variable__area_style__sum_ramp")
        asset = assets.filter(pk=pk).first()
        if asset is None:
            raise Http404
        return asset
