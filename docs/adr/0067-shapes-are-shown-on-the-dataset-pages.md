# Shapes are shown on the dataset pages

> Amends ADR 0066 §18: a product's GeoJSON outputs are drawn on the public dataset pages too, not only on the admin's
> item preview. Still no tile server serves them.

## Status

accepted

## Context

A product can write vector outputs: the threshold-areas template writes one GeoJSON asset per Item, a feature per
level (ADR 0066 §18, §20). ADR 0066 drew them only on the admin's item preview. The dataset pages (`/datasets/`), the
generic browser for whatever an instance holds, showed nothing of them: every one of their queries asked
`drawable_q` — what Titiler can draw, a COG or a Store asset — so an Item holding only GeoJSON was never listed, its
variable was "no data", and its item page had no map.

The dataset pages come before any app. An output should be seen there, as data, before a viewer or a warning tool
decides how to present it.

## Decision

1. **Shapes** are a GeoJSON asset in our bucket: a product's areas, drawn by the page itself. An upstream's GeoJSON
   is not Shapes: the page fetches Shapes from our bucket only.

2. **One rule for what a page can show**: what Titiler draws, or Shapes. `AssetLocation.is_shapes` / `shapes_q` and
   `is_showable` / `showable_q` live beside `is_drawable` / `drawable_q` in `core/storage/asset_location.py`, and the
   Python and the database halves must agree. Every dataset-page question that was "can Titiler draw it" and means
   "can the page show it" asks `showable_q`: a variable's coverage, the items listed, the time navigation and the
   default run. `drawable_q` keeps its meaning: what Titiler draws, for textures, thumbnails and area maps.

3. **A display address** serves Shapes to the page:
   `/api/display/<catalog>/<collection>/<stac item id>/<stac asset key>/`, named as the Download gate names a file
   and built only by `downloads.access.display_path`. It answers whoever can see the collection
   (`Collection.objects.visible_to`, the organisation from the host), whatever its Download access, and logs no
   download. Drawing is display, as a Titiler tile is: ADR 0057 restricts *taking the file*, not seeing the data.
   The outlines a page draws are a product's output at its own simplification; the file itself is offered under
   Downloads through `asset_public_url`, so a Restricted one goes through the gate. A private collection's answer
   is `Cache-Control: private`; a public one's may be kept by shared caches, for five minutes.

4. **One drawing module**, `visualization/static/js/shapes.js` (`GeoRivaShapes`): a fill and a line per feature, in a
   each level's own colour, a legend line per level (`≥ 10 mm — 119 areas`, or `Heavy rain (≥ 50 mm) — 23 areas`) and
   the page's opacity. **A level's colour and name are its product's**, chosen in the row its value is written in
   (`DerivedProduct.level_styles`, `products.level_styles`). They are display: not in the product's arguments, digest or
   draft, so a change shows at once over areas already made and makes nothing again; and not in the GeoJSON, which
   would keep the old ones. A level nobody styled, or whose product was deleted, takes the shade of its place among
   the levels. Each legend line switches its level on and off: a level's area holds those of the levels
   beyond it, so any of them stands alone. The levels switched off are remembered for the tab, per variable, as each
   day is a page of its own. The admin's item preview and the dataset item page both use it. A Variable style for Shapes is
   not decided here.

5. **A run's Shapes are listed** at `/api/display/<catalog>/<collection>/?reference_time=<iso>`: each one's valid time,
   the forecast window it covers, what it holds per level with the level's colour and name now, and its display address, under the same visibility rule. It
   is for an app that knows its run already. `/api/runs/` does not answer for a product's output: it lists run records
   (`RunIngestion`), and a derived collection has none, only Items naming the run they were made from.

6. **Which data Shapes outline is asked of their product** (`products.shapes_made_from(collection)`): nothing on the
   output says it.

7. **On the dataset pages**:
    - an item card of Shapes has no thumbnail; it says, per level, how many areas the item holds, from the summary
      its `ProductOutputPublished` event carries (ADR 0066 §15), read for the whole page in one query;
    - the item page draws the Shapes, takes them to "Zoom to data", offers no area map and reads no value at a
      clicked point;
    - the Connect panel offers STAC only for a variable of Shapes: WMTS and XYZ are tiles, and EDR describes rasters.

## Consequences

- An app (a forecast viewer, a CAP tool) can draw the same Shapes from the same display address, under the same
  visibility rule, when it is taught a layer of Shapes. That is not decided here.
- `output_facts` moved out of the admin views into `processing/output_facts.py`, with `area_counts` for a card, so the
  admin and the dataset pages say the same thing about an output.
- A variable whose items hold both a raster and Shapes is drawn as a raster: Shapes are shown where nothing Titiler
  draws is there.
