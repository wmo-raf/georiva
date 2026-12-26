# Area statistics are computed when viewed, unless a Collection asks for them ahead

> Refines ADR 0037: `compute_boundary_zonal_stats` stays on `georiva-bookkeeping`, but only for Collections that ask
> for it.

## Status

accepted

## Context

Area statistics (the zonal statistics of `analysis/zonal_stats`) summarise one field over every administrative
boundary of a level. A new Collection computes levels 1 and 2 by default (`Collection.boundary_stats_levels`), no
wizard asks about it, and every COG saved then queues a task, wherever boundaries are loaded.

One forecast fetch makes a COG per variable per step. ADR 0025 recorded about 1,300 such tasks from the first fetch
of an ECMWF feed, and ADR 0037 measured about eleven completed a minute. ADR 0037 gave them their own queue and
worker, which stopped them delaying publishes but did not make them fewer: they still take CPU, database and storage
from everything else, and delay the Timeseries store updates that share the queue.

Two things add to the load:

- **The recovery sweep.** It dispatches up to 500 assets without rows per pass and claims each for 30 minutes, so a
  backlog that takes longer than that to drain is given the same assets again, and each duplicate is computed in full.
- **The computation.** Each boundary masks the whole grid, and each task loads every shape from the database.
  Measured with Kenya's boundaries (47 at level 1, 300 at level 2) on synthetic fields, excluding the read of the COG
  and the writing of rows:

  | Grid | Masking, as built | Masking, cropped to each boundary | Loading shapes, per task |
  |---|---|---|---|
  | 1500 × 1500 at 0.05° | 7.0 s | 1.9 s | 2.4 s |
  | 1440 × 721 at 0.25° | 5.0 s | 2.1 s | 2.4 s |

  Cropping gave the same counts and means for every boundary.

Only one surface in GeoRiva reads the rows: the area map on the public item page, through Martin. It shows one
Variable at one time and one level. Tiles, STAC, EDR, downloads and timeseries, area timeseries included, do not use
them. So most of what is computed is never looked at.

## Options considered

- **(A) Opt-in, computed as data arrives.** Stops the flood where nobody opts in. A Collection without it has no area
  map at all, and opting in late leaves the archive without one until it is backfilled.
- **(B) Computed when viewed.** Costs nothing until someone looks, and works for any age of data. The first viewer
  waits, and the rows have gaps, so nothing that reads them in bulk can rely on them.
- **(C) Computed by hand, for a period an admin names.** Predictable, but somebody has to remember.

We take (B) and (A) together, chosen per Collection, with (B) filling whatever (A) has not computed. ADR 0058 makes
the same arrangement for timeseries. (C) remains as the `compute_boundary_stats` command.

## Decision

1. **The choice is made per Collection, with a switch per Variable**, beside the levels on its Area statistics tab. When
   statistics are computed, and for which levels, is the Collection's alone:
   - **Off**: no area map is offered and nothing is computed.
   - **When someone views it** (*on view*): computed on first view, saved, and reused by every later viewer.
   - **As data arrives** (*on arrival*): computed for every COG saved, on `georiva-bookkeeping`.

   Each Variable has an area map or not (#995). Every Variable starts with one. One turned off is offered no area map,
   and nothing computes its statistics: not a viewer, arriving data, the recoveries of §9 nor the command. GeoRiva
   turns none off by itself, though averages of directions are misleading: 350° and 10° average to 180°. Unless the
   Collection is Off, at least one of its Variables keeps its area map.

2. **A new Collection starts Off.** An existing Collection with levels moves to *on view*, whoever chose the levels:
   the default cannot be told from a choice, and *on view* keeps its area map. One without levels becomes Off. An
   admin who needs the rows ahead of time switches to *on arrival*. The wizards do not ask.

3. **Picking a level is the trigger**, not opening the page or a Variable: many viewers only want the raster. The item
   page offers the levels the Collection lists that have boundaries loaded, rather than the levels that have rows.

4. **On view also fills the gaps of an *on arrival* Collection**: a lost task, or data older than the choice. Switching
   to *on arrival* therefore starts no backfill: the recoveries of §9 leave out what was written before the switch.
   Nor does turning a Variable on: they leave out what was written of it before that, and of no other Variable.

5. **It is computed in the web request**, for the one asset and level asked for, as area timeseries are, while the map
   says it is computing. On a worker the viewer would queue behind work nobody is waiting for. Two limits protect the
   web server:
   - one computation per asset and level at a time; a second viewer waits for the first one's rows;
   - a cap on computations running at once across the instance, 2 by default and configurable.

   When the cap is reached or the computation fails, the raster stays on the map and the viewer can retry.

   A virtual forecast has a cap of its own, also 2 by default, and is read under a time limit (§12).

   One request asks for more than one level: fitting an area style's range to an Item (#993) needs every level
   the Collection offers. They are computed one after another, each under both limits, and the fit gives no range
   unless all of them could be.

6. **Whoever may see the Collection may trigger it**, anonymous visitors to a public one included. The request names
   an asset and a level, never a geometry, so the work available is finite and each piece is done once. So may whoever
   styles the Variable, for one Item at a time: the Styling surface previews and fits the area style on real areas,
   under the same limits and keeping the same rows (#993). Choosing the surface's Area map view is the trigger there,
   for the latest Item, as picking a level is on the item page; so is each press of its arrows to another time, which
   wait until that time is drawn. Its Raster view computes nothing. A fit works whatever the Collection's visibility.
   The preview map needs the area map's tiles, which an internal or inactive Collection has served to nobody, nor has a
   Variable switched off (#1080), so it is offered none.

7. **Rows older than their asset do not count.** An asset rewritten since its rows were computed is computed again when
   next viewed, as a harvest's recovery already judges them (#717).

8. **Both ways write the same rows** in `BoundaryZonalStats`, through the same computation. Martin is unchanged.

9. **The sweep for missing statistics and a harvest's recovery act only on *on arrival* Collections.** Both ask whether
   an asset has a row for the boundary loaded last at each level (#1074). Any row at the level used to do, so a country
   loaded again, whose rows went with its old boundaries, stayed without them beside a country that had its own. A load
   that replaces boundaries also starts `restore_boundary_stats`, which goes once through the whole archive of those
   Collections, newest first, a batch at a time: the sweep looks back 7 days only. It computes what was owed before
   (§4), so it is no backfill.

10. **Switching Off hides the area map and keeps the rows**, so switching back is immediate. Rows still go with their
    Items, and forecast retention still prunes them. Work already queued for a Collection that has left *on arrival*
   computes nothing when its turn comes. Turning a Variable off does the same for it, and keeps its statistic and area
   style too.

11. **The computation is made cheaper first.** It crops to each boundary, keeps a level's shapes in memory between
    computations, skips an asset whose rows are up to date, and the sweep adds nothing to a queue already deep. *On
    view* relies on this to feel quick.

12. **Virtual forecasts have them *on view* only (#984).** Computing every Store asset (ADR 0044) is out of the
    question; computing the one being viewed is not. *On arrival*, the recoveries of §9 and the command stay
    COG-only, and the Area statistics tab says so. Such a Collection on *on arrival* is computed when viewed (§4).

    Nearly all of the wait is the Upstream's. A first read took 9 to 28 s on four real stores, and the statistics of a
    level 0.04 s. So:
    - **The web request waits**, for at most 60 s, and the map says why it may be long. Then the raster stays and the
      viewer is told that the source did not answer, and can retry. A time the source no longer has, and data the
      feed's pinned locations do not cover, are each said for what they are. A read given up on cannot be stopped, only
      left to end: until it does, that process starts no other read of that store. A viewer who waited for another's
      read that failed is told so, rather than made to wait for one of their own.
    - **Each web process keeps the stores it opened** for a while (ADR 0046 §12), so a map after the first takes
      1 to 7 s. Each process pays for its own first read.
    - **One read computes every level the Collection lists.** Switching level then waits for nothing.
    - **The cap is a separate one**, `GEORIVA_AREA_STATISTICS_MAX_CONCURRENT_UPSTREAM`, so a slow Upstream turns away
      nobody viewing a file.

    A virtual Collection already on *on view* starts offering its area maps with this; nothing is migrated.

13. **An area too small for the grid has the value of the cell it lies in, marked as such (#985).** An area's
    statistics are those of the grid cells whose centre lies inside it. One that holds no centre used to be blank: 124
    of Kenya's 300 level 2 boundaries on a 0.25° grid, and 1,079 of its 1,442 at level 3.
    - Its mean, min and max are the value of the one cell holding a point inside it, and its **cell count is 0**, which
      is what marks it, in the rows and the tiles. It has no sum and no spread: no cell is its own. Where that cell has
      no value, or is off the grid, it stays blank. No cell is borrowed for an area that holds centres, all without a
      value.
    - The map's hover box says that the area is too small for the grid. A map of the sum leaves it out.
    - The Area statistics tab says how many areas of each level loaded are too small, ticked or not, so that a level can
      be judged before it is chosen. It stops nothing. It counts them on the grid of the Collection's newest Item, each
      time the tab is opened (0.2 s for Kenya's three levels). A harvested Item, virtual ones included, does not record
      its grid, so there it counts the statistics computed, and says nothing of a level that has none yet. Where that
      Item's Assets are on several grids, it counts on the coarsest (#1074).
    - Rows computed before this stay blank until they are computed again: the command's `--overwrite` does it for COGs.
      A virtual forecast's are computed again only when its Asset changes; its later times are right from the start.

    Averaging every cell touched was rejected: it draws on more ground outside the area, and counts a sliver as much
    as a full cell. So was leaving it blank with a note: most of a level 3 map would be empty.

## Consequences

- A fetch queues no area statistics unless an admin asked for them, so `georiva-bookkeeping` is mostly left to
  Timeseries store updates.
- The first viewer of a map and level of a COG waits for the read of the COG and little else: with §11 built (#981), computing
  any of Kenya's levels takes 0.2 s or less, and a process loading a level's shapes for the first time 0.3 s more.
- A reader outside GeoRiva that asks Martin for a map nobody has viewed gets an empty tile. One that needs complete
  rows needs *on arrival*.
- A `BoundaryZonalStats` row missing no longer means something went wrong, except in an *on arrival* Collection.
- A web request now writes rows. It is a POST, and what it may write is bounded by §6.
- A pruned forecast row may be computed again if its Item is still there and is viewed. The next sweep prunes it again.
- A cell count of 0 beside a mean is not an error: it is an area too small for the grid (§13). Whoever reads the rows or
  the tiles in bulk decides whether to count such areas.

## Alternatives considered

- **Switch off every existing Collection**: rejected because it takes area maps away from people using them.
- **Compute on a worker while the page polls**: rejected for §5's reason. A queue for viewers alone would need another
  worker.
- **A timing or levels per Variable**: rejected. A switch meets both needs a choice per Variable had: hiding an area
  map that makes no sense, and leaving out of *on arrival* what nobody needs ahead of time (#995).
- **Backfill when switched to *on arrival***: rejected because it brings the flood back in one go; the command does it
  deliberately.
