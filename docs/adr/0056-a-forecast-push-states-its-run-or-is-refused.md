# A forecast push states its run or is refused

> Amends [ADR 0034](0034-push-feeds-replace-manual-upload.md) (how a forecast push feed's files get their run time).

## Status

accepted

## Context

A forecast push feed's files must each belong to one model run: Items are keyed on
`(collection, valid_time, reference_time)`, and run tracking (ADR 0026) opens and closes a
`RunIngestion` per reference time, including the push feed's `files_per_run` closer.

Until now the only place a pushed file's run time came from was a `GR--YYYYMMDDTHHMM--`
prefix on its name. The upload page writes one, from the time an operator types in. A
machine sender (`georiva_push.py`) sends each file under its own name, so KMD's
`wrf_daily_20261104T06Z.nc` was ingested with no reference time:

- its Items were written as observations, though the feed says it is a forecast;
- the `FileIngestion` row had no reference time, so no run opened and `files_per_run`
  never closed anything;
- nothing said so.

The file did state its run, twice: a scalar `forecast_reference_time` variable
(CF `standard_name`) and a global attribute of the same name. Other producers state it
elsewhere: WRF's `SIMULATION_START_DATE`, a GRIB message's `dataDate`/`dataTime`, or only
in the file name, each in its own pattern.

## Decision

1. **A push feed says where its files state their run.** `PushFeed.reference_time_source`
   is one of `auto` (the default), `attribute:<name>`, `variable:<name>` or
   `filename:<pattern>`. A pattern matches the whole name: `*` is anything, `YYYY` `MM`
   `DD` `HH` are required, `mm` is minutes, everything else is itself
   (`*_YYYYMMDDTHHZ.nc`). The feed refuses a source its format cannot have: a GRIB file
   has no attributes; a GeoTIFF states a run only in its name.

2. **A format plugin reads the run a file states.** `get_reference_time(path, hint)`
   returns one UTC datetime or None, and raises when the file holds more than one
   distinct run time. Under `auto`, NetCDF looks at a variable whose `standard_name` is
   `forecast_reference_time`, then a variable of that name, then that global attribute,
   then `SIMULATION_START_DATE` and `START_DATE`. It never reads `time:units`, whose
   "hours since …" is usually an epoch. GRIB reads its messages' run time (cfgrib's
   `time`).

3. **Precedence.** A `GR--` prefix wins: it is an explicit statement, by the sender or by
   the upload page. Otherwise the feed's source. `auto` is used only when the feed's
   source is `auto`: a source the feed names is never followed by a guess elsewhere,
   which could read the wrong time without anyone knowing.

4. **It is resolved while the file is ingested.** `IngestionService.process_file` resolves
   it after downloading the file and before writing any Item, and writes it to the
   `FileIngestion` row, where run tracking reads it as it would a `GR--` time. Every
   ingestion re-derives it — first arrival, Sweep, retry, re-ingest — since the job runs
   `process_file` with no `reference_time` of its own (the Celery task's argument is
   unused); there is nothing to carry between them.

5. **Only forecast push feeds.** A non-forecast push feed, and every pull feed (whose
   Loader always writes `GR--`), behave as before.

6. **A forecast file stating no run is refused.** The `FileIngestion` ends `refused`, its
   message naming everything that was tried, and its retries used up, so the Sweep leaves
   it. The file stays in `incoming`: the fault is usually the feed's setting, not the
   file, so the operator fixes the setting and retries it. A sender's new write to the
   key is ingested without anyone pressing Retry — by its notification, or by the Sweep
   when that was lost, which compares the stored write with the one the refusal read —
   so a corrected file is never held behind an old refusal. A feed setting that names a
   kind of place the file's format does not have is refused the same way, never read as
   `auto`.

## Consequences

- A forecast push whose file states its run needs nothing from its sender; KMD's WRF files
  ingest as forecasts under `auto`.
- A forecast push that used to be ingested without a run time is now refused until its
  feed says where the run is. That is the point: it was being written as the wrong kind
  of data.
- Items ingested before this, with no reference time, stay as they are. Re-ingesting one
  of their files writes new Items beside them, keyed with the run.
- A new convention for stating a run is configuration while it fits a source kind, and a
  change to the plugin's `auto` checks only when it is common enough to be a default.

## Alternatives considered

- **Requiring senders to add the `GR--` prefix.** It works today, but every sender has to
  get it right, and a sender that forgets is silently ingested as observations.
- **Falling back to `auto` after a named source.** Friendlier when the named place is
  missing, but `auto` can find a different time, and the feed said where to look.
- **Reading `time:units`.** Sometimes it is the run; often it is 1970.
- **Quarantining a refused file.** Consistent with refusals at the door (ADR 0034), but
  the sender would have to send again for what is usually a setting on GeoRiva's side.
