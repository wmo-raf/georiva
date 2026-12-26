# A task killed mid-run is recovered once, not repeated

> Amends ADR 0068: the tasks of a feed's tick are acknowledged as they start, and a tick reaches its least recently run
> collection first. Amends ADR 0031 §9: an interrupted run counts in its collection's schedule.

## Status

accepted (#1076)

## Context

Every Celery task is acknowledged when it ends (`CELERY_TASK_ACKS_LATE`), and one whose process is killed goes back to
the **head** of its queue (`CELERY_TASK_REJECT_ON_WORKER_LOST`), as often as it is killed. The settings applied to tasks
that were meant to do without them, and three things followed.

- A feed's fetch that exhausts the worker's memory started again at once, without end, in front of everything else on
  `georiva-ingestion`, which runs one process. Each pass was a new, unlinked `FetchRun`, so the limit of four retries
  (ADR 0031 §7) never applied.
- A derivation unit that does the same was sent out again by the sweep every 20 minutes for ever, never failed, and so
  never on the Failures page.
- A worker asked to stop waits for its tasks, but Docker kills it after 10 seconds. A message a killed worker held is
  only delivered again after the broker's `visibility_timeout`, 7 hours, and a task no sweep recovers (deleting a model
  run) was silently undone until then. Every deploy could do this.

## Decision

1. **A fetch is acknowledged as it starts.** `run_data_feed_loader`, `continue_data_feed_tick` and task-ferry's
   `run_async_job` ("Run now" and a run's retry) are never brought back by the broker. The recovery sweep interrupts
   the run once its heartbeat has been quiet for 5 minutes, and retries it within the limit of its lineage.

2. **A killed collection does not keep the rest of its feed from running.** The sweep stamps an interrupted run's start
   on its collection's link, unless the run was a retry, so the collection waits its interval like any other. A tick
   takes its due collections least recently run first, so the ones a killed tick never reached come before the one that
   killed it. The sweep also ends the run's job, which otherwise counted against its user's quota for 6 hours.

3. **Three more tasks are not sent back when their process is killed**, as nothing would end the loop: a file retried on
   its own (the sweep fails a record left Fetching for 2 hours, so it offers Retry again), a harvested asset's
   materialization (it stays due; the lane opens again when its lease lapses), and a product's preview (its page gives
   up on it after 20 minutes). They are still handed back when their worker stops (5). Every other task keeps the
   settings' behaviour: extraction, units, builds and harvests hold a lock that ends a second run at once.

4. **A unit whose worker is lost three times in a row is failed**, by the sweep, with an attempt event for the Failures
   page. `DerivationRun.workers_lost` counts the times the lock was taken over from a dead worker; an attempt that ends,
   however it ends, starts it again. A failed unit is run again as any other: by an arrival or by `run_product`.
   Since #1078 the sweep retries failed units (ADR 0066 §13), but not one that failed this way, until its inputs or
   its product change.

5. **A worker asked to stop gives its tasks 4 minutes, then hands them back.** `config/celery.py` sends the worker
   Celery's cold shutdown after `GEORIVA_CELERY_WORKER_STOP_SECONDS` (240), which stops the running tasks and puts
   their messages back on the queue. A task that does not hear it, in a native call or waiting on the database, is
   killed 10 seconds later. A worker with nothing left to do stops at once.

   A stopped task hears it as `SystemExit`, raised wherever it is, which no `except Exception` sees. A fetch or a harvest
   ends its run `interrupted` there, its retry due and its files settled, ends its job, and lets the exit go on. (Before,
   the run ended `completed`: while it was still planning, with no retry, so that scheduled run was lost.) A harvest's
   message that comes back harvests the window at once, which makes the retry unnecessary; one that was itself a retry
   finds its run already retried and does nothing, the stopped run being due a retry of its own. A materialization keeps
   its feed's lane for its message instead of passing it on, which would put two in one lane.

6. **Docker waits for that.** The worker services have `stop_grace_period: 5m`, in both compose files;
   `check-compose-drift.sh` fails if it is not at least 30 seconds longer than (5). They also have `init: true`: a
   process that is PID 1 ignores a signal it has no handler for, so a worker stopped while still starting would now
   have taken the whole 5 minutes. An installation may set (5) in its environment; one longer than 4 minutes 30 needs
   `stop_grace_period` raised with it.

7. **In dev the wait is 1 second.** A code change restarts the workers, and `watchfiles` kills a worker 5 seconds after
   the container is stopped whatever it is told.

## Alternatives considered

- **Celery's soft shutdown** (`worker_soft_shutdown_timeout`). It sleeps its whole time even when the tasks finish
  sooner, so every deploy that caught a worker busy would take the full 4 minutes.
- **A longer grace period alone.** A task longer than it still waits 7 hours.
- **Turning `CELERY_TASK_REJECT_ON_WORKER_LOST` off for every task.** A task with no sweep behind it, such as
  `delete_run_items`, would be lost instead of repeated.
- **Counting lost workers from the events.** They are recorded by the sweep only, and are pruned.

## Consequences

- A deploy or a restart can take up to 5 minutes more while workers finish. The first deploy of this version stops the
  old workers in the old way.
- "Run now" for several collections whose worker dies in one of them retries that one; those after it wait for their
  own schedule.
- A unit or an extraction handed back finds its own lock still held and does nothing; the sweep takes it up once the
  lock has expired (20 and 30 minutes). Only one longer than the 4 minutes meets this.
- A worker killed with its whole container (the grace period passed, a power cut) still leaves the messages it held for
  7 hours.
- A plugin's tasks are handed back in the same way, and may therefore be started twice: they must be safe to repeat, as
  they already had to be. One that can exhaust the worker's memory and holds no lock sets
  `reject_on_worker_lost=False`.
