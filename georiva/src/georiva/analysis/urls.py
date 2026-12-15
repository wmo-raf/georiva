from django.urls import include, path

from georiva.analysis.zonal_stats.views import AreaStatisticsView

urlpatterns = [
    path("timeseries/", include("georiva.analysis.timeseries.urls")),
    path("area-statistics/", AreaStatisticsView.as_view(), name="area-statistics"),
]
