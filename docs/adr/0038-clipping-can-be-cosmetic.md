# Clipping can be cosmetic: masking moves to the map

## Status

accepted

## Context

A catalog clips its data to a boundary at ingestion, with `clip_mode`: `none`, `bbox` (crop to the boundary's bounding
box) or `mask` (crop, then blank everything outside the geometry). `mask` is the default, and it is the only way to
get a country-shaped map.

It does that by writing NaN into the stored COG. Every consumer then reads the NaN: STAC, EDR, the analysis endpoints,
zonal statistics, virtual Zarr, and a publisher plugin that has to hand a value for every point of an area. A Forti
publication cannot store "no value" — it packs int16 with no missing-value code, so the plugin refuses the whole
publish rather than write a believable wrong number — and a Kenya-shaped WRF run left 39% of its cells NaN. The same
file cannot be both cropped for the map and complete for a point forecast.

In the case that surfaced this, the crop was only ever for how the map looks. Nothing wanted the data outside the
border withheld; it just was not wanted on screen.

## Decision

**A fourth `clip_mode`, `display`, makes the clip cosmetic.**

- At ingestion it is a plain bounding-box crop: the data is stored complete over the boundary's bounding box, with no
  NaN from a mask. `service.py` and the derivation engine already read the mode as "clip unless `none`, mask only
  when `mask`", so no ingestion code changes.
- The catalog's boundary travels to the tile server in the tile config (`boundary`, a simplified GeoJSON geometry, in
  both the Redis payload and the `tile-config` endpoint). Titiler masks each tile to it where it rescales, so the
  colormap draws nothing outside. WMTS `GetTile` re-enters the same tile route and inherits it. The value-encoded
  texture (`encoded-preview.png`, ADR 0021) is cropped the same way, through the same helper, because it is read
  from the COG without going through the tile algorithm and is what WeatherLayers draws and reads hover values from.
- WMTS `GetFeatureInfo` follows the map: a click outside the boundary answers a null value, as it does for any
  point with no data.
- Saving a catalog re-warms, once that commits, the render config of every variable under it, because the outline lives in each.

`none`, `bbox` and `mask` keep exactly their meaning. `display` is opt-in per catalog, and nothing changes for an
install that does not choose it.

**Only the visualization plane is cropped.** EDR, the analysis endpoints, zonal statistics, STAC, virtual Zarr and any
publisher read the stored, uncropped data. If an installation needs values outside a border to be unavailable
everywhere, that is a data rule and not this: it should keep `mask`.

## Alternatives considered

**Redefine `mask` as a render-time crop.** Rejected: it would silently stop every existing deployment from masking its
stored data the next time it ingests.

**A second, unmasked copy of the data for publishers.** Rejected as the answer to a cosmetic need: it stores and
processes every run twice. It remains the way to do it for a catalog that keeps `mask`.

**Let a publisher invent values past the border** (fill from the nearest valid cell). Rejected: a point forecast
outside the model's valid area would carry made-up numbers.

**A `clip_margin` around the bounding box.** Rejected: the data then covers a margin nothing asked for, and the
publisher's own area follows the data extent instead.

## Consequences

- A migration alters `Catalog.clip_mode`'s choices; no data changes.
- Titiler gains `app/boundary.py` (the tile mask) and reads `boundary` from the tile config.
- The outline is simplified to 0.002° before it is cached, which is far finer than any grid a map is drawn from and
  keeps a country outline from being hundreds of kilobytes in every Redis value. A geometry edited in place is not seen
  until the next palette warm; a boundary deleted or loaded again is (see the amendment below).
- The encoded texture is served `immutable` under a `v` token that hashes what is baked into it. That token now
  includes the display boundary's id, so moving a catalog to or from `display` is a different URL while every other
  mode keeps the one it had. Without it a browser would keep the uncropped texture it already fetched.
- Items ingested before a catalog moves to `display` stay masked until they are re-ingested.
- Publisher areas follow the data's extent, so a plugin's area picker no longer pads a country by a margin.

## Amendment (#1074): a boundary that is deleted

Loading a country's boundaries again deletes its rows and inserts new ones, and taking a country out of the boundary
settings deletes them for good. `Catalog.boundary` is `SET_NULL`, so either used to end the clipping of every catalog,
in every organisation, while its settings still said "Precise geometry mask".

- **A catalog that lost its boundary is not one that never chose one.** `mask` is the default, so a clip mode with no
  boundary is ordinary and is not clipped. When a boundary is deleted, by whatever route, each catalog clipped to it
  keeps which it was in `Catalog.lost_boundary`: country, level, the region's own code, and its name.
- **What such a catalog clips is refused, not stored whole.** Ingestion fails the file and derived products fail the
  unit, naming the boundary (`core.boundaries.boundary_to_clip_to`). The source is kept, so it can be reingested.
- **A load made in the admin links the catalogs again**, in its own transaction, across organisations: the load is
  undone if that fails. The match is by code (`KE` and `KEN` are one country), never by name, and two rows with one code
  are no match. A catalog whose region is not in the new file stays without it, and a later load that has it links it.
  The admin is told which catalogs were linked and which lost their boundary. Their maps' outlines are warmed again.
- **Settling the loss revives its files.** A file that ran out of attempts for want of the boundary gets all of them back
  when the catalog is linked again, or its Clipping settings say what to clip to. The Sweep ingests it. One that failed
  for another reason is left.
- **The way out is explicit**: load the boundary again, choose another, or choose "No clipping". The Clipping settings do
  not save a blank boundary under another clip mode for such a catalog.

Refusing a load that has no match for a catalog was rejected: one catalog of one organisation would keep the instance
from ever taking a newer boundary file with redrawn districts.

A newer shape can have another bounding box, and so another grid, than the data already stored. Nothing stored is cut
again; reingest it where one footprint matters.

## Amendment (#1080): a click is answered from the tile's own mask

A pixel the outline crosses is drawn whole, but a click on it was decided by whether the pixel's centre lies inside, so
along the whole outline `GetFeatureInfo` said "no data" where the map showed a colour. A click now asks the mask its
tile is drawn with, and the point-in-polygon test is gone. What is drawn has not changed. Drawing only the pixels whose
centre is inside was rejected: an area smaller than a pixel would vanish from the map.
