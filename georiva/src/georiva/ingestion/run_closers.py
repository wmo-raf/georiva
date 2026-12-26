"""
When a model run has finished arriving (ADR 0026).

A ``RunIngestion`` opens on its first completed file. Closing it is the hard
half: nothing in the pipeline announces "that was the last file". Each arrival
route is asked for the strongest evidence it actually has, and they differ in
strength:

- **DataFeed** — the Loader enumerates every ``FileRequest`` up front and
  persists one ``FetchedFile`` per request, so the run's expected set is
  declared before any of it arrives. This closer can be exact, and cannot close
  early. It is asked when a file arrives and when a fetch ends
  (``close_runs_fetched_by``): the last file of a plan may never arrive.
- **Manual upload** — an ``UploadSession`` completing proves *that batch*
  finished, not that the run did. An operator uploading 20 of 68 steps today and
  48 tomorrow completes twice and means "run complete" neither time.
- **MinIO drop / sweep** — no declaration and no batch. All that is left is
  quiet: nothing in flight for the catalog, and nothing new for a settle window.

Only the first is a proof. That is why closing is optimistic everywhere and any
later arrival reopens the row at a higher revision — the weakness is absorbed by
the reopen, not papered over here.
"""

import logging
from datetime import timedelta

import pytz
from django.conf import settings
from django.db.models import F, Min, Q
from django.db.models.functions import Coalesce
from django.utils import timezone as dj_timezone

from georiva.events.context import new_chain

logger = logging.getLogger(__name__)

#: How long a collection must go without a new file before the quiet-period
#: closer will call a run finished. Only ever the last resort — the other two
#: closers fire on evidence, not on a clock.
DEFAULT_SETTLE_MINUTES = 20


def settle_minutes() -> int:
    return int(getattr(settings, "GEORIVA_RUN_SETTLE_MINUTES", DEFAULT_SETTLE_MINUTES))


def _reftime_stamp(reference_time) -> str:
    """The ``GR--{stamp}--`` fragment naming this reference time in a key."""
    from georiva.core.storage.filename import GEORIVA_REFTIME_FORMAT

    return reference_time.astimezone(pytz.utc).strftime(GEORIVA_REFTIME_FORMAT)


def _collection_prefix(collection) -> str:
    return f"{collection.catalog.storage_prefix}/{collection.slug}/"


# ---------------------------------------------------------------------------
# Route 1 — the declared expected set (DataFeed)
# ---------------------------------------------------------------------------


def _declared_files(collection, reference_time):
    """Every plan row, of every fetch, for this run of this collection.

    The collection is recovered from the key: ``FetchRun.collection`` is null on
    runs that predate it. That is sound rather than incidental:
    ``Loader._get_storage_path`` builds every key as
    ``{org}/{catalog}/{collection}/{filename}`` from the collection's own
    catalog chain, and stamps the reference time into the filename via the
    ``GR--`` convention. Both segments are therefore the Loader's own output,
    not anything a source plugin or remote server chose.
    """
    from georiva.sources.models import FetchedFile

    return FetchedFile.objects.filter(
        file_path__startswith=_collection_prefix(collection),
        file_path__contains=f"GR--{_reftime_stamp(reference_time)}--",
    )


def _in_the_bucket() -> Q:
    """Plan rows whose bytes are in the bucket: skipped only means they were already there."""
    from georiva.sources.models import FetchedFile

    return Q(status__in=[FetchedFile.Status.STORED, FetchedFile.Status.SKIPPED])


def _being_fetched() -> Q:
    """Plan rows a fetch has still to settle. Only a running fetch settles any: a
    row left waiting or fetching under one that has ended brings nothing."""
    from georiva.sources.models import FetchedFile, FetchRun

    return Q(
        status__in=[FetchedFile.Status.PENDING, FetchedFile.Status.FETCHING],
        fetch_run__status=FetchRun.Status.RUNNING,
    )


def declared_expected_paths(collection, reference_time) -> set[str]:
    """Every key the Loader said this run would produce for this collection and
    that can still arrive, or has.

    The Loader writes its whole plan before it fetches anything (#474), so the
    files it has not reached yet are declared too. FAILED and NOT_PUBLISHED files
    are excluded: this fetch will not bring them, so waiting for them would hold
    the run open forever.
    """
    return set(
        _declared_files(collection, reference_time)
        .filter(_in_the_bucket() | _being_fetched())
        .values_list("file_path", flat=True)
    )


def runs_closed_without_declared_files(collection, closings) -> set:
    """Which closed model runs of ``collection`` closed without a file a fetch declared: one that
    no fetch, of any, has brought to the bucket, or that first came after the close. ``closings``
    is ``{reference_time: closed_at}``. A run nothing was declared for is without none.

    One that came since reopens the run once ingested, and the next close settles it; until
    then the data is not there. One a fetch found in the bucket and skipped is not late.

    Closing does not ask this: a run is not held open for a file that may never come. It is
    for whoever must not take a closed run for a whole one. One query, however many runs.
    """
    from georiva.core.storage.filename import parse_path
    from georiva.sources.models import FetchedFile

    # When a row began, not when it ended: a file may be ingested, and close the run, before
    # the Loader has marked its row.
    began = Coalesce("started_at", "fetch_run__started_at")
    never_came = Q(stored__isnull=True, skipped__isnull=True)
    stored_first = Q(stored__isnull=False) & (Q(skipped__isnull=True) | Q(skipped__gte=F("stored")))
    closed_at = {_reftime_stamp(reference_time): closed for reference_time, closed in closings.items()}
    earliest = min((closed for closed in closed_at.values() if closed is not None), default=None)
    wanted = never_came if earliest is None else never_came | (stored_first & Q(stored__gt=earliest))
    suspects = (
        FetchedFile.objects.filter(
            fetch_run__data_feed__catalog_id=collection.catalog_id,
            file_path__startswith=_collection_prefix(collection),
        )
        .order_by()
        .values("file_path")
        .annotate(
            stored=Min(began, filter=Q(status=FetchedFile.Status.STORED)),
            skipped=Min(began, filter=Q(status=FetchedFile.Status.SKIPPED)),
        )
        .filter(wanted)
        .values_list("file_path", "stored")
    )
    without = set()
    for path, stored in suspects:
        # By the stamp of the key, which is what a run's files are found by.
        reference_time = parse_path(path)["reference_time"]
        stamp = reference_time and _reftime_stamp(reference_time)
        if stamp not in closed_at:
            continue
        closed = closed_at[stamp]
        if stored is None or (closed is not None and stored > closed):
            without.add(stamp)
    return {reference_time for reference_time in closings if _reftime_stamp(reference_time) in without}


def was_whole_at_a_close(run) -> bool:
    """Whether ``run`` has closed, now or before, when it lacked no file declared until then.

    What it lacked at an earlier close cannot be read off its rows as they stand: a retry
    brings the file since, or a later plan declares more of them.
    """
    from georiva.ingestion.models import RunIngestionClosed

    closes = list(RunIngestionClosed.objects.filter(run=run).values_list("occurred_at", flat=True))
    if not closes:
        return False
    declared, brought = {}, {}
    rows = _declared_files(run.collection, run.reference_time)
    arrived = set(rows.filter(_in_the_bucket()).values_list("pk", flat=True))
    for pk, path, started_at, planned_at in rows.values_list("pk", "file_path", "started_at", "fetch_run__started_at"):
        declared[path] = min(planned_at, declared.get(path, planned_at))
        if pk in arrived:
            # Its start and not its end: a file may be ingested, and close the run, before
            # the Loader has marked its row. One skipped was there when its fetch planned it.
            began = started_at or planned_at
            brought[path] = min(began, brought.get(path, began))
    return any(
        all(path in brought and brought[path] <= closed for path, planned in declared.items() if planned <= closed)
        for closed in closes
    )


def has_files_to_come(collection, reference_time) -> bool:
    """Whether a running fetch has still to bring a file of this run.

    A file an earlier fetch already brought counts again while a later one
    fetches it anew, so a run published again closes once more and not once per
    file. A file is ingested as soon as it is stored, which may be before the
    Loader has marked its row: one that completed since its fetch began has come.
    """
    from georiva.ingestion.models import FileIngestion
    from georiva.sources.models import FetchedFile

    fetching = {}
    rows = _declared_files(collection, reference_time).filter(_being_fetched())
    for path, status, started_at in rows.values_list("file_path", "status", "started_at"):
        if status == FetchedFile.Status.PENDING or started_at is None:
            return True
        fetching[path] = max(started_at, fetching.get(path, started_at))
    if not fetching:
        return False

    completed = dict(
        FileIngestion.objects.filter(
            collections=collection, file_path__in=fetching, status=FileIngestion.Status.COMPLETED
        ).values_list("file_path", "completed_at")
    )
    return any(completed.get(path) is None or completed[path] < began for path, began in fetching.items())


def arrived_paths(collection, reference_time) -> set[str]:
    """Every key that has actually completed into this collection for this run."""
    from georiva.ingestion.models import FileIngestion

    return set(
        FileIngestion.objects.filter(
            collections=collection,
            reference_time=reference_time,
            status=FileIngestion.Status.COMPLETED,
        )
        .distinct()
        .values_list("file_path", flat=True)
    )


def close_if_declared_set_complete(run) -> bool:
    """Close ``run`` iff every declared key has arrived and no fetch is bringing more.
    No declaration, no close.

    Compares key *sets*, not counts: a re-ingest of one file and a missing other
    file produce the same count, and only the set notices.
    """
    from georiva.ingestion.models import RunIngestion

    if not run.is_open:
        return False

    expected = declared_expected_paths(run.collection, run.reference_time)
    if not expected:
        return False

    if run.expected_file_count != len(expected):
        run.expected_file_count = len(expected)
        run.save(update_fields=["expected_file_count", "updated_at"])

    if not expected.issubset(arrived_paths(run.collection, run.reference_time)):
        return False
    if has_files_to_come(run.collection, run.reference_time):
        return False

    return run.close(RunIngestion.Closer.DECLARED_SET)


def close_runs_fetched_by(fetch_run) -> int:
    """Ask again about each open model run ``fetch_run`` planned files of; return how many closed.

    For a fetch that has just ended, however it did: when the last file of its plan failed,
    was not published yet or was never reached, no file arrives to ask. Call it once the
    fetch's end is committed, or a file completing at the same moment and this could each
    miss the other.
    """
    from georiva.core.storage.filename import parse_path
    from georiva.ingestion.models import RunIngestion

    planned = set()
    for path in fetch_run.fetched_files.values_list("file_path", flat=True):
        parsed = parse_path(path)
        if parsed["collection"] and parsed["reference_time"]:
            planned.add((parsed["collection"], parsed["reference_time"]))
    if not planned:
        return 0

    candidates = RunIngestion.objects.filter(
        status=RunIngestion.Status.OPEN,
        collection__catalog_id=fetch_run.data_feed.catalog_id,
        reference_time__in={reference_time for _, reference_time in planned},
    ).select_related("collection__catalog__organisation")

    closed = 0
    for run in candidates:
        if (run.collection.slug, run.reference_time) not in planned:
            continue
        # A chain of the run's own: what ended the fetch may be a sweep that spans organisations.
        with new_chain(organisation_id=run.collection.catalog.organisation_id, actor="system:run_closer"):
            if close_if_declared_set_complete(run):
                closed += 1
    return closed


# ---------------------------------------------------------------------------
# Route 1b — a push feed's declared file count (ADR 0034)
# ---------------------------------------------------------------------------


def close_if_files_per_run_reached(run) -> bool:
    """Close ``run`` iff its catalog's push feed has had ``files_per_run`` machine
    deliveries for this reference time finish ingesting.

    A machine delivery is one attributed to a ``PushSender``. The feed declares how
    many files make up a run, so this is the push-side counterpart of the DataFeed's
    declared set. A person's upload never counts: a batch proves the batch, not the
    run, and keeps closing as ``upload_session``. Short of the count, the quiet
    period still closes the run.
    """
    from georiva.ingestion.models import Delivery, PushFeed, RunIngestion

    if not run.is_open:
        return False

    feed = PushFeed.objects.filter(catalog_id=run.collection.catalog_id).first()
    if feed is None:
        return False

    arrived = arrived_paths(run.collection, run.reference_time)
    delivered = (
        Delivery.objects.filter(
            push_feed=feed,
            file_path__in=arrived,
            push_sender__isnull=False,
            status=Delivery.Status.ACCEPTED,
        )
        .values("file_path")
        .distinct()
        .count()
    )
    if delivered < feed.files_per_run:
        return False

    if run.expected_file_count != feed.files_per_run:
        run.expected_file_count = feed.files_per_run
        run.save(update_fields=["expected_file_count", "updated_at"])

    return run.close(RunIngestion.Closer.DECLARED_SET)


# ---------------------------------------------------------------------------
# Route 2 — an upload session completing
# ---------------------------------------------------------------------------


def close_if_upload_batches_complete(run) -> bool:
    """Close ``run`` iff every upload batch that fed it has finished landing.

    A session completing is not enough. It completes when its files reach a
    terminal *upload* state — the bytes are in MinIO — and ingestion of those
    bytes happens afterwards, asynchronously; closing on that alone would close
    a run before a single file of it had been ingested. The two conditions that
    actually matter are: the session is closed to new files, and every file it
    stored has finished ingesting. Either can become true last, so this is asked
    when a file arrives and when a session settles (``close_runs_fed_by``).

    ``Delivery`` carries no ``reference_time`` of its own — unlike
    ``FetchedFile``, whose ``request_payload`` persists one — so the link runs
    through the ``FileIngestion`` rows the uploaded keys produced, which is also
    the only place the collection was resolved.

    Optimistic by construction: a session declares its own batch size, never the
    run's. Twenty of sixty-eight steps today and forty-eight tomorrow completes
    twice and means "run complete" neither time — so this closes, and tomorrow's
    arrival reopens at a higher revision.
    """
    from georiva.ingestion.models import Delivery, FileIngestion, RunIngestion, UploadSession

    if not run.is_open:
        return False

    arrived = arrived_paths(run.collection, run.reference_time)
    if not arrived:
        return False

    session_ids = set(
        Delivery.objects.filter(file_path__in=arrived, session__isnull=False).values_list("session_id", flat=True)
    )
    if not session_ids:
        return False

    still_active = UploadSession.objects.filter(pk__in=session_ids, status=UploadSession.Status.ACTIVE).exists()
    if still_active:
        return False

    stored = set(
        Delivery.objects.filter(
            session_id__in=session_ids,
            status=Delivery.Status.ACCEPTED,
        ).values_list("file_path", flat=True)
    )
    ingested = set(
        FileIngestion.objects.filter(
            file_path__in=stored,
            status=FileIngestion.Status.COMPLETED,
        ).values_list("file_path", flat=True)
    )
    if not stored.issubset(ingested) or _never_to_be_whole(run):
        return False

    return run.close(RunIngestion.Closer.UPLOAD_SESSION)


def close_runs_fed_by(session) -> int:
    """Ask again about each open run ``session``'s ingested files belong to; return how many closed.

    For a session that has just settled: when its last file is rejected after the
    others were ingested, no file arrives to ask. Call it once the session's end is
    committed, or a file completing at the same moment and this could each miss the other.
    """
    from georiva.ingestion.models import Delivery, FileIngestion, RunIngestion

    fed = (
        FileIngestion.objects.filter(
            file_path__in=session.deliveries.filter(status=Delivery.Status.ACCEPTED).values("file_path"),
            status=FileIngestion.Status.COMPLETED,
            reference_time__isnull=False,
        )
        .order_by()
        .values_list("collections", "reference_time")
        .distinct()
    )
    closed = 0
    for collection_id, reference_time in fed:
        run = (
            RunIngestion.objects.filter(
                collection_id=collection_id, reference_time=reference_time, status=RunIngestion.Status.OPEN
            )
            .select_related("collection__catalog__organisation")
            .first()
        )
        if run is None:
            continue
        # A chain of the run's own: what settled the session may span organisations, or be another file's.
        with new_chain(organisation_id=run.collection.catalog.organisation_id, actor="system:run_closer"):
            if close_if_upload_batches_complete(run):
                closed += 1
    return closed


# ---------------------------------------------------------------------------
# Route 3 — quiet period (MinIO drop, sweep, and anything else)
# ---------------------------------------------------------------------------


def has_files_in_flight(collection) -> bool:
    """Whether anything is still being ingested that could land in ``collection``.

    Deliberately catalog-wide rather than collection-wide. A ``FileIngestion``
    gets its collections only once resolution succeeds, so a PENDING row has
    none yet — and a key with no collection segment fans out to *every* active
    collection of its catalog. Scoping to the catalog prefix is the only test
    that sees those; it errs toward holding a run open, which is the safe side.

    A failed file with tries left counts: the Sweep takes it up again. One with
    none left never lands, so it does not.
    """
    from georiva.ingestion.models import FileIngestion

    unfinished = Q(status__in=[FileIngestion.Status.PENDING, FileIngestion.Status.PROCESSING])
    to_retry = Q(status=FileIngestion.Status.FAILED, retry_count__lt=FileIngestion.MAX_RETRIES)
    return FileIngestion.objects.filter(
        unfinished | to_retry, file_path__startswith=f"{collection.catalog.storage_prefix}/"
    ).exists()


def _never_to_be_whole(run) -> bool:
    """Whether a harvest has seen every step of ``run`` pass without its ever having been complete. Files
    that came with it do not make it so: its harvest closes it if they fill what it lacked, or a person does.
    One that was complete once, and a file opened again, closes as any run; so does one no harvest judged."""
    from georiva.harvest.drops import over_runs

    if run.revision or run.expected_file_count is None:
        return False
    return run.reference_time in over_runs(run.collection, [run.reference_time])


def close_quiet_runs(minutes: int | None = None) -> int:
    """Close open runs that have gone quiet. Returns how many closed.

    The universal safety net: it runs for every route, so a DataFeed run whose
    declared set can never complete — a file the source stopped publishing — is
    eventually closed too, just on weaker evidence and with ``closed_by``
    recording which. A fetch slower than the window is not quiet: a run waits
    for the files a running fetch has still to bring.
    """
    from georiva.ingestion.models import RunIngestion

    minutes = settle_minutes() if minutes is None else minutes
    cutoff = dj_timezone.now() - timedelta(minutes=minutes)

    candidates = RunIngestion.objects.filter(
        status=RunIngestion.Status.OPEN,
        last_file_at__lt=cutoff,
    ).select_related("collection__catalog__organisation")

    closed = 0
    for run in candidates:
        if has_files_in_flight(run.collection) or has_files_to_come(run.collection, run.reference_time):
            continue
        if _never_to_be_whole(run):
            continue
        # One chain per run: this task spans organisations, a chain does not.
        with new_chain(organisation_id=run.collection.catalog.organisation_id):
            if run.close(RunIngestion.Closer.QUIET_PERIOD):
                closed += 1
    return closed
