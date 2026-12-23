# GeoRiva Data Model Guide

> How to organize your data into Catalogs, Collections, and Variables.
>
> Part of the [GeoRiva documentation](README.md). See also
> the [Architecture Design Document §4](architecture/README.md#4-data-model)
> for the data model's place in the system, the [Format Plugin System](format-plugins.md) for how raw files are read
> into Variables, and [Download Deduplication](architecture/download-dedup.md) for organizing plugin collections.

## The Hierarchy

GeoRiva organizes geospatial data in a hierarchy rooted at the institution that owns it. You configure the first four
levels; GeoRiva writes the last two as data arrives:

```
Organisation
└── Catalog
    └── Collection
        ├── Variable          (what to show; its Source blocks say what to read)
        └── Item              (one per valid time — written by ingestion)
            └── Asset         (one per Variable held at that time)
```

**Organisation** is the institution the data belongs to. GeoRiva is multi-tenant: one deployment can host a regional
centre and several national services, each answering on its own hostname and each seeing its own data. The
organisation is not something you pick per dataset — it is resolved from the host you are working on, and it is the
first segment of every storage key GeoRiva writes:

```
{org}/{catalog}/{collection}/{variable}/{YYYY}/{MM}/{DD}/
```

The first `migrate` of a fresh install creates a central organisation on the base domain (run
`bootstrap_central_org` yourself only if `GEORIVA_BOOTSTRAP_CENTRAL_ORG` is off). Use
`create_organisation <slug> --name "…"` for each additional institution. See
[Architecture §8](architecture/README.md#8-multi-tenancy--access-control).

**Catalog** represents a data provider or product family. It defines how data is ingested: the file format, the
boundary and clip mode (`none`, `bbox`, `mask`, or `display`, which crops only the map), and whether to archive source
files. Loading boundaries again in the admin keeps a catalog clipped to the one with the same codes; if that boundary is
gone, its files fail, naming it, until another is chosen (`lost_boundary`). Think of it as "where does this data come from?" A catalog is fed by one **feed** — a pull feed (a source
plugin's `DataFeed`, which carries the loader), a push feed (files sent to GeoRiva), or a harvest feed (an upstream
catalog indexed in place); the feed, not the catalog, says how data arrives. A catalog's slug is unique within its
organisation, a collection's within its catalog, and a variable's within its collection.

**Collection** represents a specific dataset within a catalog. It groups variables that share the same spatial grid,
temporal resolution, and source file. Think of it as "what file am I processing?"

**Variable** represents a single measurable quantity that users see and interact with. It defines visualization (color
palette, value range, scale type), units, and how to extract the data from the source file. Think of it as "what do I
want to show on the map?"

**Sources** link a Variable to its raw parameter(s) in the source file. A Variable's `sources` is a Wagtail
**StreamField** (not a separate model): each entry is a *Source* block of one of three kinds — `primary`,
`u_component`, or `v_component`. A passthrough variable has exactly one `primary` source; a derived vector variable has
one `u_component` and one `v_component`. Each Source block carries a `source_name` (the exact name in the file) plus
optional `vertical_dimension` / `vertical_value` for level selection.

Sources apply only to a Variable that is **read out of ingested files**. Two kinds of collection are fed otherwise, and
their Variables name no sources: a **harvested** collection, whose Variables are reached through the harvest feed's
Variable mapping (their assets point at the upstream's files, or at an array of an upstream store), and a **derived
product's output** collection, whose Variables the product writes. See [ADR 0042](adr/0042-remote-collections-are-harvested-and-the-mirror-governs-only-what-it-created.md)
and [Derived Products](plugins/derived-products.md).

**Item** is one valid time of a Collection — and, for a forecast, one valid time of one run: an Item is unique on
`(collection, time)`, or on `(collection, time, reference_time)` when it has a reference time. You never create Items;
ingestion, derivation and harvests do.

**Asset** is what an Item holds for one Variable: an Item carries one Asset per Variable that has data at that time
(unique on item, variable and format). An ingested asset is a COG in GeoRiva's storage; a harvested one may point at
the upstream's file or store instead.

### Everything is Published

The hierarchy above is the **Published** data GeoRiva serves, and it is the only kind there is. Every feed ingests
straight to Published, raw data included, and a derived product reads its inputs from Published collections too
(there is no staging tier — ADR 0066 §8). See [Derived Products](plugins/derived-products.md) and
[Architecture §6](architecture/README.md#6-derivation).

### Visibility

Every Published Collection carries a `visibility`:

| Visibility | Who may see it                                              |
|------------|--------------------------------------------------------------|
| `public`   | anyone                                                       |
| `private`  | members of the organisation owning the host, and holders of a live Download grant reaching into the collection |
| `internal` | nobody — read by the derivation engine, never served         |

`internal` is how intermediate products are held: a climatological baseline that exists only to feed an anomaly is
product-shaped (so it belongs in Published) but should never appear in a catalog listing or on a tile.

### Download access

Who may *see* data and who may *take its files* are separate questions. **Download access** is `open` (anyone who can
see the data may download it) or `restricted` (members of the owning organisation and holders of a Download grant). It
is set on a Catalog, Collection or Variable and inherited downwards: a level that says nothing takes the setting of the
level above, and a catalog that says nothing is Open. Restricted data still draws on the map. It is set on the
**Download access** page in the admin, or on a feed's Download access step — see
[ADR 0057](adr/0057-downloads-can-be-restricted-to-grantees-without-hiding-the-data.md).

### How these objects are created and changed

There is no add or edit form for a Catalog, Collection or Variable. They are **created by a wizard** — a feed's
wizard, reached from **Data ▸ Add Data**, sets up the catalog, its collections and their variables together — and
**changed one Settings tab at a time**, from the feed's Settings or the object's own Settings tabs
([ADR 0059](adr/0059-catalog-objects-are-created-by-a-wizard-and-changed-one-settings-tab-at-a-time.md),
[ADR 0061](adr/0061-a-feed-is-where-you-change-what-you-set-up-through-it.md)). The examples in this guide describe
what to choose in those screens, not a form to fill in.

---

> ## Implementation status — read this first
>
> The transforms available today are defined by `Variable.TransformType` in
> [`core/models/variable.py`](../georiva/src/georiva/core/models/variable.py):
>
> | `transform_type`   | Sources required             | Output                                  |
> |--------------------|------------------------------|-----------------------------------------|
> | `passthrough`      | one `primary`                | the source band, read directly          |
> | `vector_magnitude` | `u_component` + `v_component`| wind speed √(u² + v²)                    |
> | `vector_direction` | `u_component` + `v_component`| meteorological wind direction (atan2)   |
>
> A direction can also be a `passthrough`: a file's own wind or wave direction. Give it its CF **standard name**
> (`wind_from_direction`, `sea_surface_wave_from_direction`), so that zoomed-out maps do not average it. With no standard
> name, a variable stored in degrees or radians is taken for a direction (`Variable.holds_direction`).
>
> **Arbitrary band math is not implemented yet.** There is no `band_math` transform and no
> `transform_expression` field, so the NDVI/EVI and other band-arithmetic examples below are included to
> illustrate *how you would structure* such data — they describe a planned capability, not current behavior.
> Likewise, unit handling is done with two `Unit` foreign keys, **`source_unit`** (the unit the data is stored in)
> and **`unit`** (the unit it is served in); there is no `unit_conversion` string field. Values are **stored as
> produced**, in `source_unit`, and converted to `unit` when they are read — tiles, timeseries, statistics — so changing
> `unit` rewrites no data ([ADR 0046](adr/0046-values-are-stored-as-produced-and-converted-when-read.md)). Wherever an
> example shows `transform: band_math` or `unit_conversion: …`, read it as illustrative.

---

## The Key Principle

**Collections should align with source files, not with individual parameters.**

A GRIB file from ECMWF AIFS contains temperature, precipitation, wind components, humidity, and pressure — all in one
file, on the same grid, at the same timestamps. That file should map to one Collection with many Variables, not many
Collections with one Variable each.

This matters because of how the ingestion pipeline works. When a file lands in storage, the pipeline downloads it once,
extracts timestamps once, and then loops through all Variables in the Collection. If you split each parameter into its
own Collection, the pipeline processes the same file multiple times — downloading, parsing, and iterating redundantly.

```
One file → one Collection → many Variables → one processing pass
```

---

## Deciding How to Structure Your Data

### When to use one Collection (most cases)

Use a single Collection when all variables come from the same source file, share the same spatial grid (resolution,
extent, CRS), share the same temporal resolution, and are always produced together.

**Example: ECMWF AIFS**

ECMWF AIFS produces a single GRIB file per model run containing all surface parameters on the same 0.25° global grid at
the same forecast steps.

```
Catalog: ECMWF AIFS
└── Collection: ecmwf-aifs
    ├── Variable: temperature
    │   └── Source: 2t (passthrough; stored in K, served in °C)
    ├── Variable: precipitation
    │   └── Source: tp (passthrough; time statistic: sum since the run started)
    ├── Variable: relative_humidity
    │   └── Source: 2r (passthrough)
    ├── Variable: wind_speed
    │   ├── Source: 10u (role: u_component)
    │   └── Source: 10v (role: v_component)
    │   (transform: vector_magnitude → √(u² + v²))
    └── Variable: wind_direction
        ├── Source: 10u (role: u_component)
        └── Source: 10v (role: v_component)
        (transform: vector_direction → atan2)
```

For GRIB the source name is the message's `shortName` as cfgrib reads it (`2t`, `tp`, `10u`), not a wgrib2-style name
such as `TMP_2maboveground`; add `vertical_dimension` / `vertical_value` where one short name exists at several levels.

Wind speed and wind direction share the same two sources but use different transforms. This is exactly what a
Variable's Source blocks are designed for.

**Example: CHIRPS Rainfall**

CHIRPS is a single-parameter product. One file, one variable.

```
Catalog: CHIRPS
└── Collection: chirps-daily
    └── Variable: precipitation
        └── Source: precip (passthrough)
```

Simple and clean. No need for multiple collections.

**Example: MSG/SEVIRI**

Meteosat produces multiple channels, all on the same grid and timestamp.

```
Catalog: MSG SEVIRI
└── Collection: msg-seviri
    ├── Variable: visible_06
    │   └── Source: VIS006
    ├── Variable: infrared_108
    │   └── Source: IR_108
    ├── Variable: water_vapor
    │   └── Source: WV_062
    └── Variable: cloud_top_temperature
        └── Source: IR_108 (passthrough, with different value range/palette)
```

### When to use multiple Collections

Split into multiple Collections when data comes in **separate files** with different characteristics. The deciding
factors are: different spatial grids, different temporal resolutions, different file formats, or data that is produced
and delivered independently.

**Example: GFS (different forecast horizons)**

GFS produces hourly forecasts for the first 120 hours and 3-hourly forecasts from 120 to 384 hours. These come as
separate files with different temporal spacing.

```
Catalog: GFS
├── Collection: gfs-hourly
│   │   (0–120h, hourly, 0.25° grid)
│   ├── Variable: temperature
│   ├── Variable: precipitation
│   └── Variable: wind_speed
└── Collection: gfs-3hourly
        (120–384h, 3-hourly, 0.25° grid)
    ├── Variable: temperature
    ├── Variable: precipitation
    └── Variable: wind_speed
```

The same variables appear in both collections, but the temporal resolution differs. The Loader stores a GFS plugin's
hourly files under `{org}/gfs/gfs-hourly/` and its 3-hourly files under `{org}/gfs/gfs-3hourly/`.

**Example: ERA5 (different grids)**

ERA5 has pressure-level data (3D, on pressure surfaces) and single-level data (2D, surface only). These are different
files with different dimensionality.

```
Catalog: ERA5
├── Collection: era5-surface
│   │   (single level, 0.25° grid)
│   ├── Variable: temperature_2m
│   ├── Variable: total_precipitation
│   └── Variable: mean_sea_level_pressure
└── Collection: era5-pressure
        (pressure levels, 0.25° grid, with vertical dimension)
    ├── Variable: temperature_500hpa
    │   └── Source: T (vertical_dimension: isobaricInhPa, vertical_value: 500)
    ├── Variable: temperature_850hpa
    │   └── Source: T (vertical_dimension: isobaricInhPa, vertical_value: 850)
    └── Variable: geopotential_500hpa
        └── Source: Z (vertical_dimension: isobaricInhPa, vertical_value: 500)
```

**Example: Sentinel-2 (different processing levels)**

Sentinel-2 imagery comes in processing levels. Level-1C is top-of-atmosphere reflectance; Level-2A is surface
reflectance with atmospheric correction. Different products, different files.

```
Catalog: Sentinel-2
├── Collection: sentinel2-l1c
│   │   (top of atmosphere)
│   ├── Variable: B04_red
│   └── Variable: B08_nir
└── Collection: sentinel2-l2a
        (surface reflectance, atmospherically corrected)
    ├── Variable: ndvi
    │   ├── Source: B04 (role: red)
    │   └── Source: B08 (role: nir)
    │   (transform: band_math → (nir - red) / (nir + red))
    └── Variable: evi
        ├── Source: B02 (role: blue)
        ├── Source: B04 (role: red)
        └── Source: B08 (role: nir)
        (transform: band_math → 2.5 * (nir - red) / (nir + 6*red - 7.5*blue + 1))
```

---

## Decision Flowchart

When setting up a new data source, work through these questions:

**1. Does all the data come from one file (or one file per timestep)?**

If yes → one Collection. If no → consider multiple Collections.

**2. Do all parameters share the same spatial grid?**

Same resolution, same extent, same CRS → same Collection. Different grids → prefer separate Collections. Variables on
different grids do work in one Collection: each Asset records its own grid, and the Item covers them all, but says a
size and a resolution only where its Assets share them. A derived product cannot combine them, a Timeseries store
holds one of the grids, and a wind computed from u and v needs both on one.

**3. Do all parameters share the same temporal resolution?**

Hourly and daily from the same source → separate Collections. All hourly → same Collection.

**4. Are the files always produced together?**

If parameter A always arrives with parameter B in the same file → same Collection. If they arrive independently →
separate Collections.

**5. Would a plugin save them to the same path?**

If a plugin downloads one file and saves it once → one Collection. If it downloads separate files and saves them to
different paths → separate Collections.

```
Does all data come from one file?
    ├── Yes → Same spatial grid?
    │           ├── Yes → Same temporal resolution?
    │           │           ├── Yes → ONE COLLECTION ✓
    │           │           └── No  → MULTIPLE COLLECTIONS
    │           └── No  → MULTIPLE COLLECTIONS
    └── No  → Are they related enough to share a Catalog?
                ├── Yes → MULTIPLE COLLECTIONS under one Catalog
                └── No  → SEPARATE CATALOGS entirely
```

---

## Common Patterns

### Single-parameter product

One file, one variable. The simplest case.

```
Catalog: CHIRPS
└── Collection: chirps-daily
    └── Variable: precipitation
```

Other examples: TAMSAT rainfall, CPC temperature, GPM IMERG.

### Multi-parameter product (single file)

One file containing many parameters on the same grid. The most common pattern for NWP data.

```
Catalog: ICON-EU
└── Collection: icon-eu
    ├── Variable: temperature
    ├── Variable: precipitation
    ├── Variable: cloud_cover
    ├── Variable: wind_speed
    └── Variable: wind_direction
```

Other examples: ECMWF IFS, ECMWF AIFS, GFS (within a single resolution tier), COSMO, HARMONIE.

### Multi-resolution product

Same parameters available at different resolutions or forecast ranges, delivered as separate files.

```
Catalog: ECMWF IFS
├── Collection: ifs-hres (0.1° grid, deterministic)
│   ├── Variable: temperature
│   └── Variable: precipitation
└── Collection: ifs-ens (0.2° grid, ensemble mean)
    ├── Variable: temperature
    └── Variable: precipitation
```

### Derived product with levels

Parameters extracted at specific vertical levels from a 3D dataset.

```
Catalog: ERA5
└── Collection: era5-pressure
    ├── Variable: temperature_500hpa
    │   └── Source: T (vertical_value: 500)
    ├── Variable: temperature_850hpa
    │   └── Source: T (vertical_value: 850)
    ├── Variable: wind_speed_250hpa
    │   ├── Source: U (vertical_value: 250, role: u_component)
    │   └── Source: V (vertical_value: 250, role: v_component)
    │   (transform: vector_magnitude)
    └── Variable: geopotential_500hpa
        └── Source: Z (vertical_value: 500)
```

Each Variable specifies which pressure level to extract via its Source block's `vertical_value`. The pipeline scans the
file once and reads each Variable's level at each valid time. A Variable that names no level of a file holding several is
refused, never given the first. The push feed wizard lists each level of a sample file as a variable of its own and fills
in both fields.

### Satellite imagery with indices

Raw bands and computed indices from the same satellite product.

```
Catalog: MODIS
└── Collection: modis-terra
    ├── Variable: ndvi
    │   ├── Source: sur_refl_b01 (role: red)
    │   └── Source: sur_refl_b02 (role: nir)
    │   (transform: band_math → (nir - red) / (nir + red))
    ├── Variable: lst_day
    │   └── Source: LST_Day_1km (passthrough, scale + offset)
    └── Variable: lst_night
        └── Source: LST_Night_1km (passthrough, scale + offset)
```

---

## How Variables Work

### Simple variable (passthrough)

One source parameter, read directly. Optionally served in a different unit from the one it is stored in.

```python
Variable:
slug: temperature
transform_type: passthrough
source_unit: K  # the unit the data is stored in (Unit FK)
unit: °C  # the unit it is served in (Unit FK)
value_min: -40
value_max: 50

sources:  # StreamField
- primary:
source_name: 2t
```

The pipeline reads `2t` from the file and writes it, still in Kelvin, as a COG. Nothing is converted on the way in:
readers convert Kelvin to Celsius (from `source_unit` → `unit`) when values leave — on a tile, in a timeseries, in a
statistic.

### Derived variable (vector magnitude)

Two source parameters combined with a mathematical operation.

```python
Variable:
slug: wind_speed
transform_type: vector_magnitude
source_unit: m / s
unit: km / h
value_min: 0
value_max: 150

sources:  # StreamField
- u_component:
source_name: 10u
- v_component:
source_name: 10v
```

The pipeline reads both U and V components, computes √(u² + v²) and writes the result in m/s; it is served in km/h.

### Time statistic

A Variable says what one value is over time: `time_statistic` is `instant` (the field at its time — the default),
`sum`, `mean`, `max` or `min`. Anything but `instant` must also say its `statistic_window`: `run_start` (a running
total since the forecast run started), `preceding_interval` (over the interval before each step) or `since_reset` (a
total that starts again every `statistic_reset_hours` of the run, as rain does every 6 hours in GFS and GEFS).

```python
Variable:
slug: precipitation
transform_type: passthrough
time_statistic: sum
statistic_window: run_start

sources:
- primary:
source_name: tp
```

The consequence to remember: a statistic has **no value at a forecast's first step** — its window is empty there, so
step 0 is never written, and the layer's timeline starts one step later than an instantaneous variable's
([ADR 0051](adr/0051-a-variable-declares-its-time-statistic-a-non-instant-field-has-no-step-0.md)).

### Derived variable (band math) — *planned, not yet implemented*

> **Not available today.** There is no `band_math` transform or `transform_expression` field in the current model
> (`transform_type` is limited to `passthrough`, `vector_magnitude`, `vector_direction`). The block below shows the
> *intended* shape of arbitrary band arithmetic for planning purposes only.

Multiple source parameters combined with a custom expression.

```python
# PLANNED — does not work yet
Variable:
slug: ndvi
transform_type: band_math
transform_expression: (nir - red) / (nir + red)
value_min: -1.0
value_max: 1.0

sources:
- red: {source_name: B04}
- nir: {source_name: B08}
```

In the planned design the pipeline would read both bands and evaluate the expression using the role names as variable
identifiers. (Note that today only the `primary`/`u_component`/`v_component` source kinds exist, so generic role names
like `red`/`nir` are part of the proposed extension, not the current StreamField.)

### Pressure level extraction

Same source parameter extracted at a specific vertical level.

```python
Variable:
slug: temperature_850hpa
transform_type: passthrough
source_unit: K
unit: °C
value_min: -60
value_max: 40

sources:
- primary:
source_name: T
vertical_dimension: isobaricInhPa
vertical_value: 850
```

The pipeline reads parameter `T` at the 850 hPa level. The `vertical_dimension` and `vertical_value` fields on the
Source block tell the format plugin exactly which slice to extract.

---

## Relationship to Ingestion

How you structure your data model directly affects how files are processed:

**The Loader stores a fetched file** (a plugin only says what to fetch; it never writes the key itself):

```
georiva-sources/kmd/ecmwf-aifs/ecmwf-aifs/GR--20250115T0600--aifs.grib2
                ↑ org ↑ catalog  ↑ collection
```

Or without a collection in the path (the pipeline processes all collections under the catalog):

```
georiva-sources/kmd/ecmwf-aifs/GR--20250115T0600--aifs.grib2
                ↑ org ↑ catalog
```

The organisation is always the first segment; a key without one is refused.

**Pipeline processes the file:**

```
1. Resolve organisation and catalog: kmd / ecmwf-aifs
2. Resolve collection(s):
   - Path has collection → [ecmwf-aifs]
   - Path has no collection → all active collections under ecmwf-aifs
3. For each collection:
   4. Load active variables: temperature, precipitation, wind_speed, wind_direction
   5. Extract timestamps from file
   6. For each timestamp:
      7. For each variable:
         8. Read source(s) from file using the Variable's Source blocks
         9. Apply transform (passthrough, vector_magnitude, or vector_direction)
         10. Clip to boundary (values stay in the source unit)
         11. Write a COG to georiva-assets (its overviews average the cells under them, except a direction's,
             which take one of them: 350° and 10° average to 180°)
      12. Register one Item for the timestamp, with one Asset per variable
```

With one Collection containing all variables, steps 3–12 happen in a single pass over the file. With multiple
Collections for the same file, the file gets re-read for each Collection.

---

## Summary

The guiding principle is to let the source data structure drive your model organization. If the data arrives as one
file, it should map to one Collection. Variables are the unit of extraction and visualization — they define what to pull
from the file and how to display it. Collections group variables that travel together. Catalogs group collections that
come from the same provider or product.

When in doubt, start with one Collection per Catalog and add more only when the data genuinely arrives in separate files
with different grids or temporal resolutions.
