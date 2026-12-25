# Encoded textures are derived on demand, never stored

## Status

accepted

> **Amended by [ADR-0049](0049-a-variables-scale-type-is-its-encoding-curve.md) — pixels are encoded through the
> Variable's curve.** A pixel is `int(255 · f(t))`, with `f` chosen by `scale_type` (`linear`, `sqrt`, `log`), not a
> linear rescale; the texture names its curve in `X-Image-Curve` beside `X-Image-Unscale`. The vector texture stays
> linear. Everything else here is untouched.
>
> **Amended (#1080): `v` names the data as well as the render config, and `immutable` is sent only when it names what
> was drawn.** See the last section.

## Context

Every ingested (or derived) variable used to materialize an asset trio: the
COG holding the raw values, a JSON sidecar, and an **encoded PNG** — the raw
values rescaled into the red channel against the variable's
`value_min`/`value_max` and masked through alpha. WeatherLayers GL consumes
that PNG as a texture and unscales it client-side (`imageUnscale`), which is
what makes hover readouts, temporal interpolation and particle layers
possible; Titiler's colorized tiles cannot provide those, because the values
are gone by the time a colored tile reaches the browser.

Baking the range into pixels created a staleness class with no owner. The
moment an admin edits `value_min`/`value_max`, every existing PNG is not
merely outdated but **numerically wrong**: clients decode with the variable's
*current* range, so old pixels unscale to values they never held. Fixing that
honestly would have required regeneration machinery — staleness marking on
every asset, a confirm-then-enqueue admin flow, a sweep backstop, and a
serving story for the mixed old/new window while thousands of items re-encode.

Meanwhile the tile plane already renders **on demand**: `SemanticRescale` in
`titiler-app` resolves the variable's current range from Redis/Django per
request, and no tile response is cached. The encoded PNG was the only
render-config-dependent artifact we persisted.

A prototype (branch `prototype/encoded-preview-endpoint`, commit `8b4b1c5`)
answered the load-bearing question: a Titiler route serving the whole extent
as a single band rescaled to the current range is **pixel-identical** to the
baked PNG (same native grid, max channel difference 1 from rounding, 100%
alpha-mask agreement on `central/chirps/chirps-monthly/precip`), and
WeatherLayers renders it indistinguishably, hover value readout included.
Uncached generation cost ~700 ms for a 1500×1600 COG — the same cost class as
the uncached tiles the platform already serves.

## Decision

**Artifacts that depend on render configuration are derived at request time,
never stored.** Concretely:

1. `titiler-app` gains `GET
   /{org}/{catalog}/{collection}/{variable}/encoded-preview.png` — the full
   extent as one image, single band rescaled to the tile-config's current
   `vmin`/`vmax`, no colormap ever, nodata as alpha. It reuses the exact
   dependencies the tile routes use (`SemanticPathParams`,
   `SemanticTileConfig`), so the range applied is always the current one and
   no tenancy decision is taken in the tile server (ADR 0013/0015 unchanged —
   the endpoint sits behind the same nginx `auth_request` gate).

2. The URL is built **only** by `core/machine_plane/addresses.py` (ADR 0013)
   and carries `v=<short hash of (value_min, value_max, scale_type)>`. The
   endpoint replies `Cache-Control: public, max-age=31536000, immutable`.
   Invalidation is therefore structural: changing the range changes the URL,
   and every cache between the browser and the COG may be maximally
   aggressive without ever serving a wrongly-scaled texture. The token is a
   hash, not a stored counter — identical config always yields the same URL
   and there is no version state to migrate or drift.

3. `AssetMaterializer` stops writing PNGs; the RGBA encoder and its chunked
   plumbing through ingestion are removed. The materialized trio becomes a
   pair (COG + sidecar). No Asset row with `roles=['visual']` is created
   anywhere.

4. The "visual asset" every consumer previously read from the database
   (`asset.url` + `imageUnscale` extra field) becomes **computed**: the STAC
   serializer, the admin item preview and the dataset pages derive the
   encoded-preview URL and its unscale range from the Variable at read time,
   through `addresses.py`. Nothing stored, nothing to invalidate.

With no encode-time state anywhere, the original questions — how to detect
stale assets, how to warn the user about regeneration, how to mark assets for
recreation — are moot by construction. A range change takes effect on the
next texture request.

## Consequences

- Changing `value_min`/`value_max` is an ordinary config edit: instantly
  live, nothing to regenerate, no admin ceremony.
- First-view latency per texture is the on-demand generation cost (~400–700 ms
  for a mid-size grid), paid once per URL *instance-wide*: nginx runs a shared
  body cache (`tile_content` zone) on `/titiler/`, keyed on the full request
  line, header-driven — no `proxy_cache_valid` is set, so only responses that
  declare their own cacheability are stored, and the sole route that does is
  `encoded-preview.png`, whose `v` token makes `immutable` honest. Tiles and
  colorized previews send no cache headers and keep rendering per request
  (their URLs carry no version, so caching them would pin a superseded
  palette). The `auth_request` gate runs on every request, hit or miss, so
  the shared cache does not bypass tenancy (ADR 0015). Cached hits serve in
  single-digit milliseconds; `proxy_cache_lock` collapses concurrent misses
  on one URL into a single upstream render.
- Existing baked PNG objects and their Asset rows are cleaned up manually
  (nothing is deployed yet); no migration or management command exists, and
  none should be added later without revisiting this ADR.
- `Asset.Format.PNG` remains in the model vocabulary but nothing produces it.
- The prototype evidencing pixel-identity is preserved on branch
  `prototype/encoded-preview-endpoint` as the primary source for this
  decision.

## Amendment: two-band vector texture (#593)

A particle layer needs u and v together, so the same on-demand rule serves a
**pair** of existing variables as one RGBA texture (R = u, G = v, B = 0):
`GET /titiler/{org}/{catalog}/{collection}/vector-preview.png?u_variable=&v_variable=&time=[&reftime=]&v=`.

- **The pair is declared in the request**, not on the model. Both variables
  must belong to the one collection in the path, so the nginx gate's existing
  collection-level decision (ADR 0015) covers both and nothing in `scope_of`
  or `auth_view` changed. `titiler_vector_preview_url` refuses a pair from
  two collections. *(Since #1080 the gate also asks that u and v each be an
  active Variable of that collection: ADR 0015's amendment on a variable
  switched off.)*
- **One range for both bands**: the union of the two variables' current
  `vmin`/`vmax`, announced as `X-Image-Unscale`. Per-band ranges would bend
  every decoded angle.
- **Alpha** is 0 where either component is nodata or outside the `display`
  crop (ADR 0038), 255 elsewhere.
- **Grids that differ** (shape or bounds) answer 422; nothing is resampled,
  because resampling would distort direction.
- **The `v=` token** hashes both variables' render-range bases in order, so
  an edit to either component's range is a new URL and `immutable` stays honest.

## Amendment (#1074, #1080): a projected raster's texture is drawn on longitude and latitude

*2026-12-25.* A page lays a texture over an area in longitude and latitude (`Asset.extent`, the STAC `bbox`), and
stretches it evenly between the edges. The rows and columns of a raster in a projected CRS (UTM, Web Mercator) are
even in metres, so its own grid would be drawn in the wrong place.

- **Both textures are warped to EPSG:4326** wherever the source's coordinates are not longitude and latitude as WGS84
  counts them, which every projected CRS is a case of (`_whole_extent` in `titiler-app/app/main.py`). `X-Image-Bounds` is then that same area in longitude and latitude.
- **The warp takes the nearest cell**, so every pixel is a value the data holds. A pixel off the raster has alpha 0.
- **A raster in longitude and latitude is not warped**: its texture is its own grid, as before. *Geographic* does not
  say that much: a CRS counting its longitudes from Paris or Jakarta, or its latitudes from a rotated pole, is
  geographic too. `is_lon_lat` decides, by whether the CRS puts places within half a degree of where WGS84 does. Django
  (`geoprocessing/placement.py`) and Titiler (`app/longitudes.py`) each hold a copy of the rule: change both together.
- **A raster on both sides of the antimeridian, or over a pole, keeps the extent -180..180** that its Asset, the STAC
  `bbox` and the WMTS bounding box record. A box past 180, or one with its west east of its east, was not chosen: map
  clients and the spatial queries would each need to learn it. The texture gets pixels no larger than the raster's
  cells instead, up to the 4096 of any other. Beyond that it is as coarse as any global texture at the cap, 0.09
  degrees a pixel. Most of it is empty, and compresses to little. The cap holds whatever `max_size` a request gives: this is the one
  texture made larger than its raster, so nothing else would bound the memory it takes.
- **The vector texture's 422 stays** for components on different grids. Two on one projected grid are warped alike.
  The warp moves the arrows and does not turn them: components measured along a projected grid's own axes, not
  east and north, still point off by the angle between grid north and true north, as they do wherever they are read.
- **`preview.webp` keeps the raster's own grid.** It is a thumbnail, and nothing lays it over a map.

## Amendment: the token names the data too, and is checked (#1080, 2026-12-25)

Two things were left out above. A range is not all that is baked into a texture: the data is, and a COG keeps its key
when its data is corrected (ADR 0032), so the old texture stayed `immutable` at an unchanged address. And nothing
compared `v` with what was drawn: a page opened before a range edit asked for the old address, was drawn the new range,
and that picture was kept under the old one.

- **`v` has two halves**, `{render token}-{data version}`: what the picture is drawn with, and which data it is drawn
  from (`data_version_token`, of the Asset's `modified` and `checksum`). The vector texture carries u's and v's, joined
  by a dot. `preview.webp` carries the same with its style token (ADR 0023). The two are no longer hashed together, so
  that each can be checked.
- **Django publishes both.** The render tokens ride in the palette payload (`texture_version`, `style_version`). The
  data versions have a hash of their own for each Variable, `georiva:data-versions:{org}:{catalog}:{collection}:{variable}`,
  timestep → version, for every asset Titiler can draw, local or Remote.
- **Titiler says `immutable` only when `v` names both as they were drawn**, and `no-store` otherwise: another range or
  data, a `v` naming only one half, no `v` at all, or a config or timestep Django has published no version of.
- **GDAL is made to forget a COG whose version changed.** It answers from memory once it has opened an address. Each
  worker keeps the version it last read at each address, and drops GDAL's memory when it meets another. That covers
  tiles and point reads too, whose addresses carry no version. A version counts as read only when nothing older is
  still being read in that worker, for such a reader could put old bytes back.
- **A COG is marked before it is overwritten** (`rewriting`), and its new version is published once its row commits. In
  between Titiler reads it afresh each time and no cache keeps what it draws; a picture drawn across the change is not
  kept either, because the version is read again after drawing. The mark is set just before the bytes are sent, and taken
  back where storage answered that it refused them.
- **Otherwise a mark stays until a write of that timestep is recorded.** The write got no answer, or its row was rolled
  back after it: storage may then hold other bytes than the row's version names. No whole publish (a harvest,
  `warm_palette`) puts that version back over them, or a texture kept under it would show one data and the tiles
  another. The timestep is drawn slowly, and right, until its file or unit is tried again. The limit: the mark is
  only in Redis. If Redis loses it before then, or the Variable is renamed, the old version is published over the new bytes.

What it costs: a Redis hash field for each drawable asset, about 100 bytes, and one more Redis read for each tile. A
missing version is always safe and slow, so a release that does not know of versions, or a Redis that lost them, draws
as before without caching until `warm_palette` runs, as it does at each start.

A client that builds a texture address itself, from the render token alone, still gets the right picture, `no-store`.
To have it kept, such a client takes each step's data version from `/api/runs/{catalog}/{collection}/?variable=<slug>`
(`data_versions`, ADR 0026) and writes `v` as above. The forecast viewer does.

Rejected: asking storage for the COG's ETag on every open. It needs nothing published, but costs a request for each
tile, more for a Remote asset, and says nothing about whether `v` is the version drawn.
