# SSE for the Ingestion Activity Feed

## Status

accepted. [ADR 0019](0019-retire-the-monitoring-menu-and-acquisition-feed.md) later removed the Acquisition Feed and its SSE endpoint; the Ingestion Activity stream this ADR
decided stays.

The Ingestion Activity Feed needs real-time push from server to browser. We chose Server-Sent Events (SSE)
over polling and over WebSockets.

Polling was rejected because it loses intermediate `progress_state` steps — the step-by-step log accumulates
values between polls, so any state emitted and replaced before the next poll is silently dropped. SSE pushes
every event as it happens.

WebSockets were rejected because the data flow is strictly one-way (server → browser). Actions like cancel/retry
are standard HTTP POSTs; no bidirectional socket is needed. WebSockets would require Django Channels + ASGI
channel layer for a problem SSE solves with a plain async Django view.

## Consequences

- The web service must run under the ASGI entrypoint, `gunicorn` (not `gunicorn-wsgi`). The `gunicorn` entrypoint already
  exists in `docker-entrypoint.sh`; this is a config switch, not new infrastructure.
- The ingestion pipeline must publish typed events to a Redis pub/sub channel (`ingestion:events`) at key
  transitions. Model-level events use Django signals on `DataArrival` and `FileIngestion`. Job-level progress
  events use a `PublishingProgress` wrapper (a `Progress` subclass) created in `FileIngestionJobType.run()`
  and threaded through `IngestionService` and `IngestionHandler` — this is how intermediate steps reach the
  browser without modifying the task_ferry package.

## Amendment: every transition publishes, and a cancel is ours (#1075)

- `FileIngestion`'s transitions are bulk `update()`s, which send no `post_save`. Each publishes for itself through
  `live_updates.publish_file_status`, after commit. A new transition must call it, or go through `_record_finished`.
- Every event carries `org`, progress events included; one without it reaches nobody. File events carry what a card
  needs (`bucket`, `file_path`, `catalog`, `created_at`, `updated_at`, `error`, `cancelled`, `partial`). `job.state_changed` carries `error` and `file_ingestion_id`,
  which is set only once the job holds the file, so a second job skipped on the lock is not followed. The feed's
  Upload page reads the same stream: add fields, never rename or remove them.
- Cancel posts to `ingestion/jobs/<id>/cancel/` in the admin, not task_ferry's `/api/jobs/<id>/cancel/`, which finds
  only the jobs its caller started, and ingestion jobs belong to no user. It keeps to the active organisation by the
  job's key and asks for permission to change the feed that fills the catalog.
- A cancelled file stops before its next timestep. Items already written stay and are announced, and the source file is
  kept. The file ends `failed`, "Cancelled by operator", with its retries used up, so the Sweep leaves it; a Retry
  or a new write ingests it again. Its event and the snapshot say `cancelled`, so the page labels it so. A cancel after the last timestep is too late, and the file completes.
