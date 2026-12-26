# A file not published yet is not a failure

## Status

accepted. Amends [ADR 0031](0031-fetch-runs-stop-on-source-failures-and-retry-their-own-plan.md) §1, which deferred
a source-plugin override of how a failed fetch is classified "until a plugin needs one".

## Context

CHIRPS publishes a month's final data, monthly, pentadal and dekadal alike, about three weeks after the month ends.
The CHIRPS source plans a month as soon as the month is over, so every run in that window asks for a file the
upstream has not put out yet and gets a 404.

Core read that 404 as it reads every 404: a `file` failure. The run failed, was retried four times over three hours,
was parked, and the feed showed **Failed**, then **Retrying**, then **Gaps**: "Needs attention" for weeks of every
month, while nothing was wrong. An operator learns to ignore the chip, and then misses the month CHIRPS really is late,
or the release that moved its files.

Only the source knows when its upstream publishes. Core cannot tell "not out yet" from "the URL is wrong": both are a 404.

## Decision

1. **A source can say a failed fetch is not published yet.** `BaseDataSource.not_published(request, fetch_result)`
   answers a `NotPublished` (with an optional `due_by` date) or `None`. The default is `None`: every failure stays a
   failure, and no other source changes behaviour.

2. **Only a `file` failure can be one.** The Loader asks only when the failure's scope is `file`; a source refusing
   us, a timeout or a broken transfer is never the upstream not having the file. A hook that raises, or answers
   anything but a `NotPublished`, leaves the failure a failure: a bug in the plugin must not hide one.

3. **The source answers only while the file is expected to be missing.** Before the upstream's release date, a 404 is
   "not published yet"; after it, the source returns `None` and the same 404 is a failure, with the whole path
   ADR 0031 gives one (retry, park, Gaps). A missing file never goes quiet forever.

4. **What core does with it.** The row is `not_published` (shown "Not published yet", its reason in `skip_reason`), and
   is counted in `FetchRun.files_not_published`, not `files_failed`. It is not retried: the next scheduled run plans
   the period again, because the collection still does not hold it. A run whose files were all not published yet is
   `empty` ("nothing new"), so the feed stays **OK**; one that also stored files is a success. The feed's last-run
   message says what it waits on, as a count (`4 files not published yet, due by <date>`; each file's own date is on
   its row), and its card shows that as a note; the
   run's mark on the history strip and its row on the Runs tab are grey, "Waiting on upstream".

## Considered

- **The source plans only what is due**, so the 404 never happens. It works for CHIRPS, but it needs the release date
  to be right in both directions: a release earlier than planned is fetched late, and a source with no predictable
  release cannot do it at all. With the hook a source keeps asking, and a file is fetched the first run after it
  appears.
- **A new `FailureScope`.** A scope says what a *failure* means for the rest of its run; this is not a failure, and
  counting it as one would put it in `files_failed`, the retry lineage and health.
- **Reusing `skipped`.** Skipped means the bytes are in the bucket (the run closer counts on that); these are not.

## Consequences

- A source with a publication lag implements `not_published` with its own release rule, CHIRPS first.
- The "what happens next" band on a feed's page does not yet say when a file is due; the run's message does.
