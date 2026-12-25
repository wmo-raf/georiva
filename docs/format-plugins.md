# GeoRiva Format Plugin System

> Part of the [GeoRiva documentation](README.md). Format plugins are the component the ingestion pipeline uses to read
> raw files; for where they sit in the wider flow see the
> [Storage reference](plugins/storage.md), and for how the data they read maps to
> Variables see the [Data Model Guide](georiva-data-model-guide.md).
>
> Format plugins carry no styling: a variable's `value_range`, `palette` (ramp name), `palette_stops` and `style_template` seeds are
> declared in the **source** plugin contract — see
> [Writing a Source Plugin](plugins/writing-a-source-plugin.md#3-collectiondefinition--the-data-model-declaration).

## Overview

The format plugin system handles reading geospatial data files (GRIB, NetCDF, GeoTIFF) in GeoRiva. Each plugin knows how to open a specific file format, list its variables, and provide access to the data — either lazily for streaming computation or materialized as numpy arrays.

The system follows a **lazy-first** design. The primary interface, `open_variable()`, returns a dask-backed xarray DataArray inside a context manager. No pixel data is loaded into RAM until you explicitly ask for it. This matters when working with large files — a 0.25° global GRIB field is ~1M grid points per variable per timestep, and a high-resolution GeoTIFF can be gigabytes.

## Architecture

```
BaseFormatPlugin (ABC)
├── GRIBFormatPlugin      — GRIB1/GRIB2 via cfgrib + xarray
├── NetCDFFormatPlugin    — NetCDF via xarray
└── GeoTIFFFormatPlugin   — GeoTIFF via rasterio
```

### Data flow

```
list_variables()  →  get_timestamps()  →  open_variable()  →  compute / stats
                                               │
                                               ├── extract_variable()    (numpy array)
                                               └── get_metadata_for_variable()  (bounds/size only)
```

The typical workflow is: discover what's in a file, then open a specific variable for processing.

### Key data structures

**`VariableInfo`** — returned by `open_variable()`. Wraps a lazy DataArray with spatial metadata:

| Field | Type | Description |
|-------|------|-------------|
| `data` | `xr.DataArray` | Dask-backed, lazy. No RAM used until computed. Its last two dimensions are rows, then columns west to east. |
| `bounds` | `(west, south, east, north)` | The grid's own outer cell edges, in `crs`; south < north whichever way up the file is. Never cut to -180..180 or -90..90: a global grid centred on the poles reaches half a cell past them. |
| `crs` | `str` | Coordinate reference system (e.g. `"EPSG:4326"`). |
| `width`, `height` | `int` | Grid dimensions. |
| `resolution` | `(x_res, y_res)` | Pixel size in CRS units. |
| `timestamp` | `datetime` | Valid time for this data. |
| `variable_name` | `str` | The variable identifier. |
| `units` | `str` | Physical units (e.g. `"K"`, `"m/s"`). |
| `needs_flip` | `bool` | Whether data needs vertical flip on materialize. |
| `metadata` | `dict` | Format-specific extras. |

Call `var_info.compute()` to materialize to a numpy array with correct image orientation (row 0 = north).

**`ExtractedVariable`** — returned by `extract_variable()`. Same fields as `VariableInfo` but with `data` as a materialized `np.ndarray` instead of a lazy DataArray.

## Plugin contract

Every plugin must implement four abstract methods. Two concrete methods have defaults worth overriding when the
format can do better, and a few more members matter only to some formats (see [Other members](#other-members)).

### Required (abstract)

**`can_handle(file_path) → bool`**

Detect whether this plugin can read the file. Checks file extension first, then falls back to magic bytes for ambiguous cases.

**`list_variables(file_path) → list[dict]`**

Return metadata for every variable in the file. Each dict must include at minimum: `name`, `long_name`, `units`, `dimensions`, `shape`. Format-specific fields are allowed (e.g. `band_index` for GeoTIFF, `key` for GRIB).

`name` must mean one field a time. Where a file holds several under one name, list each with what tells it apart in the name, built with `formats/field_name.py`: `t (isobaricInhPa=850)`, `tp (run_start)`. `open_variable` and `get_timestamps` must take the names listed. A variable that cannot be read (several ensemble members, say) is still listed, with a `problem` saying why; the push feed wizard shows it and does not offer it.

Where the file declares a variable's time statistic (an accumulation, a mean over a window), add those fields too, so a wizard can propose them: GRIB reads the message's `stepType` and NetCDF the variable's `cell_methods`, both through the helpers in `core/time_statistic.py` ([ADR 0051](adr/0051-a-variable-declares-its-time-statistic-a-non-instant-field-has-no-step-0.md)).

**`get_timestamps(file_path, variable_name, **kwargs) → list[datetime]`**

Return sorted timestamps available for a variable. `variable_name` is always required — different variables in the same file can have different time steps, so unscoped queries are a footgun. `key=VariableKey(...)` says which level of it. GeoTIFF accepts `variable_name` for signature consistency but ignores it (timestamps come from the filename).

Return an empty list for a variable the file does not hold, and only for that: ingestion takes it as no failure, and stores the file's other variables ([what a file does not hold](#what-a-file-does-not-hold)). A file that cannot be read, or a variable whose times cannot be told, must raise, with the reason in an operator's words.

**`open_variable(file_path, variable_name, *, timestamp, window, **kwargs) → ContextManager[VariableInfo]`**

The core method. Opens a variable lazily and yields a `VariableInfo`. Must be a context manager (`@contextmanager`) to ensure file handles are cleaned up. All operations up to the `yield` should be lazy — no `.values` or `.compute()` calls on the field.

`timestamp` is one of `get_timestamps`'s, and is matched exactly. Raise `NotInFileError` when the variable has no field at it: the nearest one is another time's. When several fields answer (levels, members, runs), raise `AmbiguousVariableError` naming them; never take the first. `require_one_grid` does that for any dimension longer than one that is left beside the rows and columns, and `VariableInfo.compute()` calls it too.

`window` is `(x_offset, y_offset, width, height)`, its rows counted **from the north** and its columns from the west, whatever order the file stores them in. See [Window slicing](#window-slicing).

### Optional (concrete, overridable)

**`extract_variable(file_path, variable_name, timestamp, window, **kwargs) → ExtractedVariable`**

Materializes data to numpy. The default implementation calls `open_variable()` then `var_info.compute()`. Every built-in plugin inherits it, so what a sample shows in the wizard is what ingestion stores. Override it only when the format has a more efficient way to materialize, and give the same values.

**`get_metadata_for_variable(file_path, variable_name, *, timestamp, **kwargs) → dict`**

Returns `{width, height, bounds, crs}` without reading pixel data. The default implementation opens the variable lazily and reads only the metadata fields. Override when you can get this information cheaper (e.g. GeoTIFF reads it directly from the rasterio file header).

### Other members

**`holds(file_path, variable_name, **kwargs) → bool`**

Whether the file holds the variable; `True` unless that is sure. Needed only where `get_timestamps` answers for the file and not the variable, as GeoTIFF's does (it counts the bands).

**`time_from_filename: bool = False`**

Set it to `True` for a format with no time of its own (GeoTIFF does). For a push feed on such a format, a file whose name does not give a valid time under the feed's `valid_time_format` is refused when it arrives, before ingestion, and the time the name does give is the one the file is stored at. `get_timestamps` is asked only for a catalog with no push feed; there, read the name without its `GR--` prefix, which is the run's time and not the valid time.

**`get_reference_time(file_path, hint=None) → datetime | None`**, with `reference_time_hints` and `reference_time_auto_checks`

The model run time the file states, as one UTC datetime, or `None`. A forecast push feed's file must state its run: the `GR--` filename prefix is tried first, then the feed's run time source, which ends here ([ADR 0056](adr/0056-a-forecast-push-states-its-run-or-is-refused.md)). `hint` is the feed's `ReferenceTimeSource`; `reference_time_hints` lists the kinds this format can read besides `auto` and `filename` (`ATTRIBUTE`, `VARIABLE`), and `reference_time_auto_checks` says, in an operator's words, where `auto` looks — it is quoted in the message refusing a file whose run time was not found. Raise `AmbiguousReferenceTime` when the file holds more than one run. The default says nothing, which is right for a format with no time of its own.

**`forecast_evidence(file_path) → str`**

Why the file looks like a forecast, in an operator's words, or an empty string. Only a proposal: the push feed wizard pre-ticks "Forecast data?" on it.

**`clear_cache()`**

Closes every dataset the plugin cached in `self._dataset_cache`. Ingestion calls it once it has finished reading a file. If your plugin keeps open handles anywhere else, override it and release them there.


## Existing plugins

### GRIB (`GRIBFormatPlugin`)

Handles GRIB1 and GRIB2 files using cfgrib and xarray.

**Variable identity:** GRIB is the most complex format because a single file contains interleaved messages for different variables, level types, and levels. A variable name alone isn't unique — "temperature" could mean 2m temperature (heightAboveGround=2) or 850hPa temperature (isobaricInhPa=850). The plugin uses a `VariableKey` dataclass to uniquely identify variables:

```python
@dataclass(frozen=True)
class VariableKey:
    short_name: str        # e.g. "2t", "tp"
    type_of_level: str     # e.g. "heightAboveGround", "isobaricInhPa"
    level: Optional[float] # e.g. 2, 850
```

`list_variables()` returns a `key` field in each dict. Pass it back, with the `name`, to `open_variable()` and `get_timestamps()`. Without a key, a variable is found by its shortName or xarray name, or by a name that says its level (`t (isobaricInhPa=850)`).

**One message a field:** the file is scanned once for what each message is (name, level, member, run, valid time, step type, window), and the list is kept until `clear_cache()`. A read opens the one message whose valid time is the one asked for; nothing is stacked into dimensions. A file whose messages cannot all be read (cut short) is refused whole.

**Several messages at one time** are refused with `AmbiguousVariableError`, naming what they differ in, unless the name says which:

| They differ in | Name each |
| --- | --- |
| level | `t (isobaricInhPa=850)`, or a `VariableKey` |
| where the accumulation starts, both ending together (GFS rain since the run started and since its last reset) | `tp (run_start)`, `tp (interval)`: the second is the latest start there is, which up to the first reset is the run's |
| GRIB's `stepType` (a rate and its average) | `prate (instant)`, `prate (avg)` |
| ensemble member, or model run | cannot be named: send one a file |

A message given twice with the same values is one field.

**Longitudes:** a 0..360 longitude axis (common for ERA5 and other global GRIB products) is laid out from -180 to 180,
reordering the columns with the coordinates, so a global grid is not placed 180 degrees off and a window is cut from
the recentred grid. The 180 column of a global grid becomes its -180 one, so it is laid out as a grid stored from -180
is. A regional 0..360 grid that straddles 180 is refused with `UnsupportedGridError`. The NetCDF and GeoTIFF handlers
do the same through the shared helpers in `formats/grid.py`.

**Grid types:** only `regular_ll` and `regular_gg` are placed. Any other (Lambert, polar stereographic, rotated,
reduced Gaussian) is refused with `UnsupportedGridError` naming its type: reproject it onto a latitude-longitude grid.

**Scan order:** a message may scan its points from the south, from the east, or down each column in turn. The values are
put back at the coordinates the message gives them before anything is cut from the grid.

**Usage:**

```python
plugin = GRIBFormatPlugin()
variables = plugin.list_variables("forecast.grib2")
# [{"key": VariableKey("2t", "heightAboveGround", 2.0), "name": "t2m", ...}, ...]

key = variables[0]["key"]
timestamps = plugin.get_timestamps("forecast.grib2", "2t", key=key)

# Lazy: compute stats without loading full array
with plugin.open_variable("forecast.grib2", "2t", key=key, timestamp=timestamps[0]) as var:
    min_temp = float(var.data.min())
    max_temp = float(var.data.max())

# Materialize: get numpy array for a tile
result = plugin.extract_variable("forecast.grib2", "2t", key=key, timestamp=timestamps[0], window=(0, 0, 256, 256))
```

**Inherits from base:** `extract_variable`, `get_metadata_for_variable`.

**Dependencies:** `cfgrib`, `xarray`, `numpy`, `pandas`.


### NetCDF (`NetCDFFormatPlugin`)

Handles NetCDF files (.nc, .nc4) using xarray.

**Variable identity:** NetCDF variables are uniquely identified by name. One with a vertical dimension is listed once a level (`t (level=850)`); that name, or a `VariableKey` naming the dimension and the value, says which level is read.

**Times:** the valid times are taken from the coordinate that holds them (`valid_time`, `time`, `XTIME`, or one whose `standard_name` is `time`), whatever its shape:
- one time (a scalar), an axis, or runs by steps (a 2D `valid_time`, as cfgrib and the CDS write);
- a run's time and a lead-time axis (`step`, `forecast_period`) with no valid time are added up;
- dates of a model calendar (`noleap`, `360_day`, `julian`) are taken as the standard date of the same name. A file with a date the standard calendar does not have (30 February) is refused, naming the calendar;
- two fields at one valid time are refused.

After the time and the level, any other dimension longer than one (ensemble members) is refused by name.

**Format-specific behavior:**
- Places regular grids only: 1D lat/lon axes with even spacing (within 0.1 of a cell, so float jitter passes). A
  curvilinear grid (2D lat/lon, e.g. WRF on Lambert) or an unevenly spaced axis (e.g. WRF on Mercator) is refused with
  `UnsupportedGridError` (from `formats/base.py`, a `ValueError`) naming the problem, which fails the ingestion with
  that reason rather than publishing the data in the wrong place.
- Finds the grid's coordinates by name (`lat`/`latitude`/`y`, `lon`/`longitude`/`x`), preferring 1D dimension
  coordinates over 2D auxiliary ones, then by CF `standard_name` or `units` (`degrees_north`/`degrees_east`, which is
  how raw WRF's `XLAT`/`XLONG` are recognised). A grid with no recognisable coordinates, or with axes outside degree
  range and no declared CRS, is refused rather than placed at a placeholder.
- Takes the rows and columns from the dimensions those coordinates run along, whatever they are called and in whatever
  order the variable has them: `(time, lon, lat)` is read the right way round, and so are columns stored east to west.
  Latitude and longitude along one dimension (a list of points) are refused.
- Lays 0..360 longitudes out from -180 to 180, reordering the columns with the coordinates so a global grid is not
  placed 180 degrees off. A regional 0..360 grid that straddles 180 is refused.
- Detects CRS from the dataset's `crs` attribute or `spatial_ref` variable (not hardcoded to EPSG:4326 like GRIB). A
  grid in a projected CRS is stored in it; its axes must be in metres. A CRS that cannot be read is refused.
- Missing cells are NaN in the lazy DataArray already: xarray applies `_FillValue`, `missing_value`, `scale_factor` and
  `add_offset`. A fill value is of the values as packed, so it is never compared with the values read: a decoded 0.0
  is a value where the packed fill is 0. The plugin sees to the two cases xarray leaves: a missing value written as
  text (`"-9999"`), and whole numbers in a unit of time (hours of sunshine).

**Usage:**

```python
plugin = NetCDFFormatPlugin()
variables = plugin.list_variables("era5.nc")
timestamps = plugin.get_timestamps("era5.nc", "temperature")

with plugin.open_variable("era5.nc", "temperature", timestamp=timestamps[0]) as var:
    mean = float(var.data.mean())
```

**Inherits from base:** `extract_variable`, `get_metadata_for_variable`.

**Dependencies:** `xarray`, `numpy`, `pandas`.


### GeoTIFF (`GeoTIFFFormatPlugin`)

Handles GeoTIFF files using rasterio.

**Variable identity:** Variables are bands, named `"band_1"`, `"band_2"`, etc. The band index is parsed from the name.

**Format-specific behavior:**
- Timestamps come from filename parsing (GeoTIFF has no standard time metadata). Supports patterns: ISO datetime, `YYYYMMDD_HHMM`, `YYYYMMDDHHMMSS`, `YYYYMMDD`, `YYYY-MM-DD`.
- `open_variable()` hands out a dask array whose blocks are rasterio windowed reads. Only the cells of the window are read.
- Cells holding the nodata value, or hidden by the file's mask or alpha band, are NaN, and the scale and offset a band declares are applied to the others.
- A 0..360 grid is recentred, as for GRIB.
- A file stored south up (a positive row step in its geotransform) is read north up. One that is rotated or stored east
  to west is refused with `UnsupportedGridError`.
- `get_metadata_for_variable()` overrides the base to read directly from the rasterio file header — avoids opening an xarray dataset entirely.

**Usage:**

```python
plugin = GeoTIFFFormatPlugin()
variables = plugin.list_variables("dem.tif")
# [{"name": "band_1", "long_name": "Elevation", "band_index": 1, ...}]

# Lazy: compute stats over a large raster
with plugin.open_variable("dem.tif", "band_1") as var:
    min_elev = float(var.data.min())
    max_elev = float(var.data.max())

# Materialize a tile
tile = plugin.extract_variable("dem.tif", "band_1", window=(1024, 1024, 256, 256))
```

**Inherits from base:** `extract_variable`. It overrides `get_metadata_for_variable`.

**Dependencies:** `rasterio`, `dask`, `xarray`, `numpy`.


## Developing a new plugin

### Step 1: Subclass `BaseFormatPlugin`

```python
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Optional, Generator

from .base import BaseFormatPlugin, VariableInfo


class HDF5FormatPlugin(BaseFormatPlugin):
    name = "hdf5"
    display_name = "HDF5"
    extensions = [".h5", ".hdf5", ".he5"]
```

### Step 2: Implement `can_handle`

Check extension first, then magic bytes:

```python
def can_handle(self, file_path):
    file_path = Path(file_path)
    if file_path.suffix.lower() in self.extensions:
        return True
    try:
        with open(file_path, "rb") as f:
            return f.read(4) == b"\x89HDF"
    except Exception:
        return False
```

### Step 3: Implement `list_variables`

Return a list of dicts. Must include `name`, `long_name`, `units`, `dimensions`, `shape`. Add format-specific fields as needed.

```python
def list_variables(self, file_path):
    file_path = Path(file_path)
    results = []
    with h5py.File(file_path, "r") as f:
        for name, dataset in f.items():
            if isinstance(dataset, h5py.Dataset):
                results.append({
                    "name": name,
                    "long_name": dataset.attrs.get("long_name", name),
                    "units": dataset.attrs.get("units", ""),
                    "dimensions": list(dataset.dims) or ["y", "x"],
                    "shape": dataset.shape,
                })
    return results
```

### Step 4: Implement `get_timestamps`

Always scope to a specific variable — `variable_name` is required. Return a sorted list of datetimes.

```python
def get_timestamps(self, file_path, variable_name, **kwargs):
    # ... [] only when the file does not hold the variable; raise when it cannot be read
    return sorted(timestamps)
```

### Step 5: Implement `open_variable`

This is the core method. Must be a `@contextmanager`. Key rules:

1. Open the file/dataset in the try block.
2. Do all selection (time, window) lazily — no `.values` or `.compute()`.
3. Yield a `VariableInfo` with the lazy DataArray.
4. Close the file in the finally block.

```python
@contextmanager
def open_variable(self, file_path, variable_name, *, timestamp=None, window=None, **kwargs):
    file_path = Path(file_path)

    ds = xr.open_dataset(file_path, engine="h5netcdf", chunks={})
    try:
        var = ds[variable_name]

        # Time selection (lazy — just slices the dask graph): exactly this time, never the nearest
        time_dim = ...  # find it
        if timestamp and time_dim:
            at = np.flatnonzero(var[time_dim].values == np.datetime64(naive_utc(timestamp)))
            if len(at) != 1:
                raise NotInFileError(f"{variable_name} has no one field at {timestamp}")
            var = var.isel({time_dim: at[0]})

        # Rows, then columns — a file may store them the other way round
        y_dim, x_dim = ...
        var = var.transpose(..., y_dim, x_dim)
        require_one_grid(var, variable_name)  # no level or member is left to choose

        # Orientation check
        needs_flip = ...  # check if lat is ascending

        # Window slicing (lazy): its rows count from the north
        if window:
            x_off, y_off, w, h = stored_window(window, var.sizes[x_dim], var.sizes[y_dim], south_up=needs_flip)
            var = var.isel({x_dim: slice(x_off, x_off + w), y_dim: slice(y_off, y_off + h)})

        bounds, resolution = ...  # compute from coordinates

        yield VariableInfo(
            data=var,
            bounds=bounds,
            crs="EPSG:4326",
            width=...,
            height=...,
            resolution=resolution,
            timestamp=valid_time,
            variable_name=variable_name,
            units=var.attrs.get("units", ""),
            needs_flip=needs_flip,
            metadata={
                "source_file": str(file_path),
                "full_width": ...,
                "full_height": ...,
            },
        )
    finally:
        ds.close()
```

### Step 6: Optionally override `extract_variable` and `get_metadata_for_variable`

Override `extract_variable` only if your format has a more efficient way to materialize than dask. Override `get_metadata_for_variable` if you can read bounds/size from a file header without opening the full dataset (like GeoTIFF's rasterio header).

If the defaults work well enough for your format, don't override — less code to maintain.

### Step 7: Register it, and add the file format choice

A plugin class does nothing until it is registered. Registration is by decorator, or by a call:

```python
from georiva.formats.registry import FormatRegistry, format_registry


@FormatRegistry.register
class HDF5FormatPlugin(BaseFormatPlugin):
    ...

# or, wherever your app starts up:
format_registry.register(HDF5FormatPlugin)
```

The three built-in plugins are registered in `formats/apps.py` (`FormatsConfig.ready`). There is no discovery of
third-party format plugins: the module that registers yours has to be imported at startup, from an `AppConfig.ready`
of an installed app.

Ingestion finds the plugin by the catalog's format, `format_registry.get(catalog.file_format)`, so the plugin's
`name` must equal a value of `Catalog.FileFormat` (`core/models/catalog.py`). That is a fixed list of choices —
`grib2`, `netcdf`, `geotiff`, and `zarr`, which has no format plugin (a harvested store is read another way). A new
format needs a new choice there, and the migration that goes with it.

### Checklist

- [ ] `name` and `display_name` class attributes set
- [ ] `extensions` list covers all common extensions for the format
- [ ] `can_handle` checks extension then magic bytes
- [ ] `list_variables` returns dicts with `name`, `long_name`, `units`, `dimensions`, `shape`
- [ ] `get_timestamps` scoped to a specific variable, empty only when the file does not hold it
- [ ] `open_variable` selects exactly the time asked for, and refuses what is still several grids
- [ ] `open_variable` is a `@contextmanager` with `try/finally` for cleanup
- [ ] `open_variable` keeps everything lazy until `yield`
- [ ] Missing cells are NaN in `VariableInfo.data`, and any scale and offset the file declares are applied
- [ ] `VariableInfo.needs_flip` set correctly for south-to-north data
- [ ] `VariableInfo.data` has rows before columns, and its columns run west to east
- [ ] Windows turned round with `stored_window` for south-to-north data
- [ ] `bounds` have south < north for south-to-north data
- [ ] `metadata` dict includes `source_file`, `full_width`, `full_height`
- [ ] No `.values` or `.compute()` calls inside `open_variable`
- [ ] 0–360° longitudes recentred with `recentre_longitudes` before windowing
- [ ] `time_from_filename` set if the format has no time of its own
- [ ] `get_reference_time` implemented if files of this format can state a model run
- [ ] Plugin registered, and its `name` added to `Catalog.FileFormat`


## Common patterns

### What a file does not hold

A producer may send one file per variable, or write no field of an average at step 0. Ingestion asks each active
Variable's times, stores each at the steps it is held at, and completes the file. What was not there is listed on the
file's page under "Not in the file" (`FileIngestion.not_held`). A file holding none of what is asked of it fails, and so
does one holding a field that cannot be read or told from another. So a plugin must never answer "not there" for
"could not read".

### Spatial orientation

Geospatial data can store latitude either north-to-south (image order) or south-to-north (math order). The plugin system normalizes to image order (row 0 = north) on materialization:

1. In `open_variable`, check if latitude is ascending: `y_vals[0] < y_vals[-1]`
2. Set `needs_flip=True` on `VariableInfo` if so
3. `VariableInfo.compute()` calls `np.flipud()` automatically

Only the row flip waits for materialize: lazy operations on `data` see the rows as the file stores them. Columns are put
west to east, and rows before columns, in `open_variable` itself (`formats.grid.recentre_longitudes` orders the columns
of a geographic grid, `west_to_east` those of a projected one).

### Window slicing

The `window` parameter is `(x_offset, y_offset, width, height)` in pixel coordinates, on the north-up grid that
`get_metadata_for_variable` describes: row 0 is the northernmost and column 0 the westernmost, whatever order the file
stores them in. A file stored south to north holds those rows counted from its other end, so its window is turned round
before the cut — cutting first and flipping after reads the mirrored latitudes:

```python
from georiva.formats.grid import stored_window

x_off, y_off, w, h = stored_window(window, full_width, full_height, south_up=needs_flip)
var = var.isel({x_dim: slice(x_off, x_off + w), y_dim: slice(y_off, y_off + h)})
```

Slicing is applied lazily via `xr.DataArray.isel()` — it adjusts the dask task graph without reading data. The GeoTIFF handler works out the file's rows and columns first, and reads only those.

### Each variable's own grid

A file's variables may be on different grids, and so may the files that fill one Item. Ingestion asks
`get_metadata_for_variable` of every Variable, and cuts and places each by its own answer. Only the two components of a
vector must share one: with other cells, another CRS, or more than 0.1 of a cell between them, the Variable is not stored,
and the file fails with a message naming it.

### Longitude normalization

Files may use 0–360° longitude. Wrapping the coordinate values alone is not enough: the columns
would stay in their stored order, and a global grid that starts at Greenwich would be placed 180° off. Call
`formats.grid.recentre_longitudes` in `open_variable`, on the whole grid and before any window is cut from it:

```python
from georiva.formats.grid import recentre_longitudes

var = recentre_longitudes(var, lon_name)   # reorders the columns with their coordinates
```

It leaves a grid already within -180–180° alone, drops a repeated seam column, puts a global grid's 180 column at
-180, and raises `UnsupportedGridError` for a regional grid that straddles 180°. Bounds are then computed from the
recentred axis. A reader without an xarray axis asks `formats.grid.recentred` for the order of the columns, as the
GeoTIFF handler does.

### Where the raster is, and what the catalog says of it

A plugin hands out the grid's true edges in its own CRS, and the COG is written with them. Its Asset records them
(`raster_bounds`, `crs`, `width`, `height`): read `Asset.grid` for where the cells are, and `Asset.extent` for the area in
longitude and latitude, cut to -180..180 and -90..90 (`geoprocessing.placement.wgs84_extent`). The Item sums up its Assets:
its `bounds` cover them all, and its `crs`, `width`, `height` and `grid_bounds` describe their grid only where they share one
(`core/grids.py`). `Collection.crs` is
the CRS of the collection's extent, not of its rasters: ask `core/raster_crs.py`, which reads the Items. Derived products do not
read a projected grid; they refuse it.

Ask `geoprocessing.placement.is_lon_lat(crs)` whether a grid's `x` and `y` are longitude and latitude, never rasterio's
`is_geographic`: longitudes counted from Paris and those of a rotated pole are geographic too, and lie elsewhere.
A GeoTIFF counted from another meridian is stored in its own CRS, as a projected one is. A rotated pole cannot be: a
GeoTIFF has no way to declare it. The NetCDF handler refuses both, whether a declared CRS or the variable's
`grid_mapping` says so.

### Bounds computation

Bounds are computed as the outer edges of the grid, expanded by half a pixel from the coordinate centers:

```
west  = min(lon) - lon_res / 2
east  = max(lon) + lon_res / 2
south = min(lat) - lat_res / 2
north = max(lat) + lat_res / 2
```
