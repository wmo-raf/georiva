"""A collection's model runs over HTTP: which are complete, and which is the latest (ADR 0026, ADR 0036).

``GET /api/runs/{catalog}/{collection}/`` answers the one question every forecast
client asks — "which run do I open?" — without that client having to infer a run's
boundary from ``forecast:reference_datetime`` on items, which cannot tell a finished
run from one still arriving.

**Complete means closed.** A run is complete when its ``RunIngestion`` row is
``closed`` and incomplete while ``open``. The ``closed_by`` field says on what
evidence: ``declared_set``, ``upload_session`` and ``store_held`` (a harvested
Upstream store holds every step it expects of the run, ADR 0044 §6) are strong
claims, ``quiet_period`` and ``manual`` are weaker. The route reports every closed run as complete and leaves
a client that wants only the strong claims to filter on ``closed_by``.

``?closed_by=declared_set,upload_session`` narrows ``latest_complete`` to runs closed on
that evidence (the values of ``RunIngestion.Closer``); an unknown value is a 400. It does
not change the ``runs`` listing or each run's ``complete`` flag.

**A reopened run is incomplete again.** A late file reopens a closed run and bumps
``revision`` (ADR 0026), so it drops out of ``latest_complete`` — the client falls
back to the run before it — until it closes again. ``version`` and ``revision`` let a
client that already loaded the run notice it was republished.

**Valid times are opt-in, per run.** ``?valid_times=1`` adds each listed run's
``valid_times`` — the item times carried by that reference time, oldest first —
and ``?reference_time=<iso>`` narrows the listing to one run, which is what a
forecast viewer actually needs once the user has picked a run (issue #600).
They are opt-in *and* bounded tighter than a plain listing — asking for them
caps ``limit`` at ``MAX_LIMIT_WITH_VALID_TIMES``, because every run carries its
every lead time and that product is the unbounded body this answers.
``reference_time`` narrows the ``runs`` listing only, never ``latest_complete``,
the same way ``closed_by`` touches only ``latest_complete``. An unparseable ``reference_time`` is a 400; one that
matches no run is a 200 with an empty listing.

**A variable's own times.** ``?variable=<slug>`` narrows each run's ``valid_times`` to
the steps holding an asset Titiler can draw for that variable — a COG or a Store
asset — which are the steps a map of it can show (#896). They differ from the run's:
a run-total accumulation has no step 0. Naming a variable implies ``valid_times``
and its tighter ``limit``. A run holding none of it is listed with an empty list, not
dropped; completeness stays the run's, never the variable's. A slug that is not an
active variable of the collection is a 400, so a typo never reads as "no data yet".

**A variable's data versions.** With ``variable``, each run also has ``data_versions``:
for each of its ``valid_times``, in the same place, which data that step holds (#1080).
A client that writes its own texture addresses puts it in ``v=`` after the variable's
render token, ``{render token}-{data version}``, and joins u's and v's with a dot for the
vector texture. The tile server lets caches keep a texture only under such a ``v``
(ADR 0021); one with the render token alone draws the same picture, kept nowhere. Data
that is corrected gets another version, so the response is ``no-store``: kept, it would
name the one before.

**Visibility is the collection's.** The collection is resolved through
``Collection.objects.visible_to`` under the active organisation, so a collection the
caller may not see is a 404, never an empty list.
"""

from datetime import datetime

from django.utils.dateparse import parse_datetime
from drf_spectacular.utils import OpenApiParameter, extend_schema
from rest_framework import serializers
from rest_framework.renderers import JSONRenderer
from rest_framework.request import Request
from rest_framework.response import Response
from rest_framework.views import APIView

from georiva.core.models import Collection, Item, Variable
from georiva.ingestion.models import RunIngestion
from georiva.organisations.access import get_org_object_or_404

DEFAULT_LIMIT = 20
MAX_LIMIT = 200
# A listing that carries valid times is bounded tighter than one that does not:
# each run drags its every lead time along, so 200 runs of a 48-step model is
# ~9,600 timestamps — the body issue #600 is about. Runs alone stay cheap.
MAX_LIMIT_WITH_VALID_TIMES = 20

TRUE_VALUES = {"1", "true", "yes", "on"}


def _limit(request: Request) -> int:
    ceiling = MAX_LIMIT_WITH_VALID_TIMES if _wants_valid_times(request) else MAX_LIMIT
    try:
        value = int(request.query_params.get("limit", DEFAULT_LIMIT))
    except ValueError:
        value = DEFAULT_LIMIT
    return max(1, min(value, ceiling))


def _wanted_variable(request: Request) -> str:
    """The ``variable`` slug asked for, or ``""`` — read here only, so every check agrees."""
    return (request.query_params.get("variable") or "").strip()


def _wants_valid_times(request: Request) -> bool:
    # Naming a variable is asking for its times: answering with run times only
    # would answer a different question than the one asked (#896).
    if _wanted_variable(request):
        return True
    return (request.query_params.get("valid_times") or "").strip().lower() in TRUE_VALUES


class RunSerializer(serializers.Serializer):
    """One run, for the OpenAPI description; :func:`serialize_run` writes it."""

    reference_time = serializers.DateTimeField()
    complete = serializers.BooleanField(help_text="The run is closed. A late file makes it false again.")
    status = serializers.ChoiceField(choices=RunIngestion.Status.choices)
    revision = serializers.IntegerField()
    version = serializers.IntegerField()
    closed_by = serializers.ChoiceField(choices=RunIngestion.Closer.choices, allow_null=True)
    closed_at = serializers.DateTimeField(allow_null=True)
    file_count = serializers.IntegerField()
    expected_file_count = serializers.IntegerField(allow_null=True)
    last_file_at = serializers.DateTimeField(allow_null=True)
    valid_times = serializers.ListField(
        child=serializers.DateTimeField(),
        required=False,
        help_text="Oldest first. Only with `valid_times` or `variable`.",
    )
    data_versions = serializers.ListField(
        child=serializers.CharField(),
        required=False,
        help_text=(
            "Only with `variable`: which data each of `valid_times` holds, in the same order. A texture address "
            "carries it as `v={render token}-{data version}`, which lets caches keep the texture. "
            "It changes when the data is corrected."
        ),
    )


class RunListSerializer(serializers.Serializer):
    catalog = serializers.CharField()
    collection = serializers.CharField()
    latest_complete = RunSerializer(allow_null=True)
    runs = RunSerializer(many=True)


def serialize_run(
    run: RunIngestion,
    valid_times: dict[datetime, list[str]] | None = None,
    drawn_steps: dict[datetime, dict[str, str]] | None = None,
) -> dict:
    """``drawn_steps`` is one variable's steps, each with its data version, in place of the run's ``valid_times``."""
    data = {
        "reference_time": run.reference_time.isoformat(),
        "complete": run.is_complete,
        "status": run.status,
        "revision": run.revision,
        "version": run.version,
        "closed_by": run.closed_by or None,
        "closed_at": run.closed_at.isoformat() if run.closed_at else None,
        "file_count": run.file_count,
        "expected_file_count": run.expected_file_count,
        "last_file_at": run.last_file_at.isoformat() if run.last_file_at else None,
    }
    if valid_times is not None:
        data["valid_times"] = valid_times.get(run.reference_time, [])
    if drawn_steps is not None:
        steps = drawn_steps.get(run.reference_time, {})
        data["valid_times"] = list(steps)
        data["data_versions"] = list(steps.values())
    return data


class RunListView(APIView):
    """GET /api/runs/{catalog_slug}/{collection_slug}/ — newest first, plus ``latest_complete``."""

    renderer_classes = [JSONRenderer]

    @extend_schema(
        parameters=[
            OpenApiParameter("limit", int, description="Runs listed: 20, at most 200, or 20 with valid times."),
            OpenApiParameter("closed_by", str, description="Narrow `latest_complete` to runs closed on this evidence."),
            OpenApiParameter("reference_time", str, description="List this run only. ISO 8601."),
            OpenApiParameter("valid_times", bool, description="Add each run's `valid_times`."),
            OpenApiParameter(
                "variable",
                str,
                description=(
                    "A variable's slug: narrow each run's `valid_times` to the steps a map of it can show, "
                    "and add each step's data version as `data_versions`."
                ),
            ),
        ],
        responses={200: RunListSerializer},
    )
    def get(self, request: Request, catalog_slug: str, collection_slug: str) -> Response:
        collection = get_org_object_or_404(
            request,
            Collection.objects.visible_to(request),
            catalog__slug=catalog_slug,
            slug=collection_slug,
        )
        closers = request.query_params.get("closed_by")
        wanted = None
        if closers:
            wanted = {c.strip() for c in closers.split(",") if c.strip()}
            unknown = wanted - set(RunIngestion.Closer.values)
            if unknown:
                return Response(
                    {
                        "detail": f"Unknown closed_by: {', '.join(sorted(unknown))}.",
                        "allowed": RunIngestion.Closer.values,
                    },
                    status=400,
                )
        latest = RunIngestion.latest_closed(collection, closed_by=wanted)
        runs = RunIngestion.objects.filter(collection=collection)

        wanted_reference_time = request.query_params.get("reference_time")
        if wanted_reference_time:
            try:
                parsed = parse_datetime(wanted_reference_time)
            except ValueError:  # written as a time, but no date has it: 2026-13-40
                parsed = None
            if parsed is None:
                return Response(
                    {"detail": f"Unparseable reference_time: {wanted_reference_time}. Expected ISO 8601."},
                    status=400,
                )
            runs = runs.filter(reference_time=parsed)

        variable = None
        wanted_variable = _wanted_variable(request)
        if wanted_variable:
            variable = Variable.objects.filter(collection=collection, slug=wanted_variable, is_active=True).first()
            if variable is None:
                return Response(
                    {"detail": f"Unknown variable: {wanted_variable}. Not an active variable of {collection_slug}."},
                    status=400,
                )

        listed = list(runs.order_by("-reference_time")[: _limit(request)])

        valid_times = drawn_steps = None
        if _wants_valid_times(request):
            references = [run.reference_time for run in listed]
            if latest and latest.reference_time not in references:
                references.append(latest.reference_time)
            if variable is None:
                valid_times = Item.objects.valid_times_by_run(collection, references)
            else:
                drawn_steps = Item.objects.drawn_steps_by_run(variable, references)

        response = Response(
            {
                "catalog": catalog_slug,
                "collection": collection_slug,
                "latest_complete": serialize_run(latest, valid_times, drawn_steps) if latest else None,
                "runs": [serialize_run(run, valid_times, drawn_steps) for run in listed],
            }
        )
        # Kept by a cache, it would name the data version from before a correction (#1080), and offer
        # one caller's private runs to another: the URL carries no audience (ADR 0029).
        response["Cache-Control"] = "no-store"
        return response
