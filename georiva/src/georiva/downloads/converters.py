"""``<stacitem:…>`` in an address: registered once, here, for the gate's and the display's routes."""

from django.urls import register_converter

from georiva.stac.ids import StacItemIdConverter

register_converter(StacItemIdConverter, "stacitem")
