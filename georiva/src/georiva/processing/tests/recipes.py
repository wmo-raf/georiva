"""Recipes the engine's tests run: small, real, and storage-free but for one seam."""

from georiva.core.models import Collection, Item, Variable
from georiva.processing.recipe import SOURCE_UNIT, BaseRecipe, OutputAsset, OutputItem, ResolvedInput


class CopyRecipe(BaseRecipe):
    """Copies each Item of a source collection 1:1 into the collection ``tas``:
    the engine's simplest recipe, one unit per input Item. Its one I/O is
    :meth:`read_raster`, which every test patches."""

    type = "copy"
    version = "4"
    input_units = {"source": SOURCE_UNIT}

    def enumerate_units(self, selector):
        items = Item.objects.filter(collection__slug=selector["collection_slug"]).order_by("time")
        for pk in items.values_list("pk", flat=True):
            yield {"item_id": pk}

    def resolve_inputs(self, unit):
        item = Item.objects.filter(pk=unit["item_id"]).first()
        items = [item] if item else []
        assets = list(item.assets.all()) if item else []
        return {"source": ResolvedInput("source", required=True, items=items, assets=assets)}

    def outputs(self, unit):
        item = Item.objects.get(pk=unit["item_id"])
        return OutputItem(
            collection=Collection.objects.get(slug="tas"),
            time=item.time,
            bounds=item.bounds,
            crs=item.crs,
            width=item.width,
            height=item.height,
        )

    def transform(self, unit, resolved):
        data, bounds, crs, width, height = self.read_raster(resolved["source"].assets[0])
        return [
            OutputAsset(
                variable=Variable.objects.get(collection__slug="tas"),
                array=data,
                bounds=bounds,
                crs=crs,
                width=width,
                height=height,
            )
        ]

    def read_raster(self, asset):
        raise NotImplementedError("patched by each test")

    def output_unit(self, unit, resolved):
        return "C"
