# The home page says how feeds are doing now

## Status

accepted. Supersedes [ADR 0033](0033-dashboard-failures-roll-up-by-failure-group.md). Narrows the exception
[ADR 0030](0030-domain-events-beside-run-rows.md) made to
[ADR 0019](0019-retire-the-monitoring-menu-and-acquisition-feed.md): the org-wide Failures page stays, reached from
the Feed health panel, and the home page itself lists no events.

## Context

The admin home page reported feeds three ways: a Vue ingestion dashboard (#963 removed it), a Feeds summary item,
and Recent failures (ADR 0033): the failed and refused events of the last seven days, one line per failure group.

Recent failures is history. A feed that failed once on Monday and has succeeded every run since is listed until the
next Monday, so an operator reads a problem that is already gone, while the Feeds listing calls the same feed OK.
Two answers to "is anything wrong?" is the confusion the home page exists to prevent.

A feed's health, which the listing, a feed's page and its card share, already says what is wrong *now*: Failed is
the last run, Gaps lasts 48 hours. But it saw only the run. A run can complete while a file it brought fails to
ingest, a model run stays open for good, or a derived product's attempts fail, and the feed reads OK.

## Decision

1. **One Feed health panel replaces Recent failures and the Feeds summary item** (`core/views/feed_health.py`). A
   `gr-panel`: five groups (Needs attention, Healthy, Running, New, Inactive), each a count and one square per
   feed, on a muted tint of its colour; a switched-off feed's square is dashed, as its chip is; then the feeds needing attention, worst first, each with one line saying why;
   then a footnote naming the collections no feed fills whose latest ingestion failed. A state needs attention when
   it ranks below Running.

2. **It reads the listing's own rows and health**, so the panel, the listing and a feed's page cannot disagree.
   Each group opens the listing filtered to it. Needs attention, several states, is a `?health=` key and a chip of
   its own; a pull feed's Never run and a push feed's No deliveries share one
   key and one chip, New (which also matches No completed run, ADR 0031 §11, a chip of its own too), while their
   cards keep their own words. A feed page's reason band says what the panel's row says.

3. **Feed health gains three states**, each clearing on the next success, as Failed does:
   - **Ingestion failing** (rank 12, after Failed): the latest file into one of the feed's collections failed; for a
     push feed, its latest accepted delivery's.
   - **Stuck** (rank 17, after Gaps): one of its collections has a Stuck model run (ADR 0062).
   - **Derivation failing** (rank 25, after Partial): the latest finished attempt of one of its derived products
     failed.

   A time step that failed and was never retried is no longer flagged once a later one succeeds: missing data is
   Gaps and Stuck's to say, and the Failures page keeps the history.

4. **The Failures page stays, as history**, linked as "Failure history" from the panel, which is its only way in.
   Its `?type=&group=` filter and the failure group key (ADR 0033 §2) are kept; the roll-up that grouped on it for
   the home page is gone.

## Consequences

- The home page answers "is anything wrong now?" once, and that answer clears itself.
- Health is a little dearer to compute: three more `EXISTS` subqueries per feed, over tens of feeds. The panel reads
  in a fixed number of queries whatever the number of feeds.
- A failure with no feed behind it, other than a feedless collection's ingestion, is on the Failures page only.
