"""Catalogs stay clipped to a boundary when boundaries are loaded again (ADR 0038).

Boundaries come from ``adminboundarymanager``, a third-party package. Loading a country's
file deletes that country's rows and inserts new ones, and taking a country out of the
boundary settings deletes them for good. ``Catalog.boundary`` is ``SET_NULL``, so either
would leave a catalog that still says "Precise geometry mask" storing whole grids.

Two halves:

- Whatever deletes a boundary, each catalog clipped to it remembers which it was, by its
  codes (:func:`remember_lost_boundary` writes ``Catalog.lost_boundary``). Such a catalog
  has *lost* its boundary, which is not the same as never having chosen one: what it
  clips is refused (:func:`boundary_to_clip_to`), not stored whole.
- A load made in the admin (:func:`keeping_catalogs_clipped`) ends by linking every
  catalog that lost its boundary to the row with the same codes, in the load's own
  transaction, and says which it linked and which it could not.

Boundaries are shared by every organisation (ADR 0011), and only the instance admin loads
them, so both halves reach every organisation's catalogs.
"""

import logging
from dataclasses import dataclass, field
from functools import partial, wraps

from django.conf import settings
from django.db import transaction
from django.shortcuts import redirect
from django.utils import translation
from django.utils.translation import gettext as _
from django.utils.translation import ngettext

logger = logging.getLogger(__name__)


class BoundaryLost(ValueError):
    """A catalog clips its data to a boundary that is no longer loaded."""

    def __init__(self, catalog):
        self.catalog = catalog
        super().__init__(
            _(
                "The catalog '%(catalog)s' clips its data to %(boundary)s, which is no longer loaded. Load that "
                "boundary again, or choose another (or 'No clipping') in the catalog's Clipping settings."
            )
            % {"catalog": catalog.name, "boundary": described(catalog.lost_boundary)}
        )


def boundary_to_clip_to(catalog):
    """The boundary ``catalog``'s data is cut to, or ``None`` where it is not cut.

    A catalog with a clip mode and no boundary chosen is not cut: the mode has a
    default, so it says nothing by itself. One whose boundary was deleted raises
    :class:`BoundaryLost`: stored whole, its data would be another footprint than the
    one its settings and its earlier data have.
    """
    if catalog.clip_mode == "none":
        return None
    if catalog.boundary is None and catalog.lost_boundary:
        raise BoundaryLost(catalog)
    return catalog.boundary


def clipping_of(catalog) -> str:
    """Whether what is written to ``catalog`` is cut, and to what, for a person: "clipped to Kenya"."""
    try:
        boundary = boundary_to_clip_to(catalog)
    except BoundaryLost:
        return _("its boundary is no longer loaded")
    if boundary is None:
        return _("not clipped")
    name = getattr(boundary, f"name_{boundary.level}", None) or " ".join(str(boundary).split())
    return _("clipped to %(boundary)s") % {"boundary": name}


def revive_files_of(catalog) -> None:
    """Give the files that ran out of attempts only because ``catalog`` had lost its boundary all of them back.

    Called as the loss is settled, with ``catalog`` still saying what it lost. The Sweep takes
    them up. They are known by their error, which a worker writes in the instance's language.
    """
    from georiva.ingestion.models import FileIngestion

    with translation.override(settings.LANGUAGE_CODE):
        error = str(BoundaryLost(catalog))
    revived = FileIngestion.give_attempts_back(f"{catalog.storage_prefix}/", error)
    if revived:
        logger.info("%s has a boundary to clip to again: %d file(s) will be tried again", catalog, revived)


# -- which boundary a row is ---------------------------------------------------------


def identity_of(boundary) -> dict:
    """What ``boundary`` is, whatever row holds it: its country, level and own code."""
    return {
        "country": _country(boundary.gid_0),
        "level": boundary.level,
        "code": _own_code(boundary),
        "name": str(boundary),
    }


def described(identity: dict) -> str:
    """``identity`` for a person: "Kenya - Level  1 - Nairobi (KE047)"."""
    name = " ".join(identity["name"].split())
    return f"{name} ({identity['code']})" if identity["code"] else name


def _country(code) -> str:
    """One spelling of a country: COD-AB files say ``KE`` and GADM files ``KEN``."""
    from django_countries import countries

    code = (code or "").strip()
    return countries.alpha2(code) or code


def _own_code(boundary) -> str:
    """The boundary's own code at its level. A country's is the country's."""
    if boundary.level is None:
        return ""
    if boundary.level == 0:
        return _country(boundary.gid_0)
    return (getattr(boundary, f"gid_{boundary.level}", None) or "").strip()


def _rows_of(identity: dict) -> list:
    """The boundaries loaded now that are ``identity``."""
    from adminboundarymanager.models import AdminBoundary

    if not identity["code"]:
        return []
    rows = AdminBoundary.objects.filter(level=identity["level"])
    if identity["level"]:
        rows = rows.filter(**{f"gid_{identity['level']}__startswith": identity["code"]})
    codes = rows.defer("geom").only("pk", "level", "gid_0", f"gid_{identity['level']}")
    return [row for row in codes if (_country(row.gid_0), _own_code(row)) == (identity["country"], identity["code"])]


# -- losing one ------------------------------------------------------------------------


def remember_lost_boundary(sender, instance, **kwargs):
    """Before a boundary is deleted, by whatever route: each catalog clipped to it keeps what it was."""
    from .models import Catalog

    catalogs = Catalog.objects.filter(boundary=instance)
    pks = list(catalogs.values_list("pk", flat=True))
    if not pks:
        return
    catalogs.update(lost_boundary=identity_of(instance))
    logger.warning("Boundary %s deleted: %d catalog(s) lost what they clip to", instance, len(pks))
    _redraw(pks)


def _redraw(catalog_pks):
    """Once this commits, the tile server draws these catalogs by the boundary they then have."""
    transaction.on_commit(partial(_warm, catalog_pks), robust=True)


def _warm(catalog_pks):
    from .machine_plane.palette_cache import warm_catalog

    for catalog_pk in catalog_pks:
        warm_catalog(catalog_pk)


def catalogs_without_theirs():
    """The catalogs of every organisation that lost their boundary."""
    from .models import Catalog

    lost = Catalog.objects.filter(boundary=None, lost_boundary__isnull=False)
    return lost.select_related("organisation").order_by("organisation__name", "name")


# -- a load, and what it did to the catalogs --------------------------------------------


@dataclass
class Relinked:
    """What a load did to the catalogs that had lost their boundary."""

    linked: list = field(default_factory=list)
    #: Those whose codes are not among the boundaries now loaded, or are there more than once.
    unmatched: list = field(default_factory=list)


def relink_catalogs() -> Relinked:
    """Link each catalog that lost its boundary to the one row with the same codes.

    By code only. A name that looks alike is not proof of the same region, and a wrong
    guess would cut a national archive to its neighbour.
    """
    from .models import Catalog

    outcome = Relinked()
    for catalog in catalogs_without_theirs():
        rows = _rows_of(catalog.lost_boundary)
        if len(rows) != 1:
            outcome.unmatched.append(catalog)
            continue
        revive_files_of(catalog)
        Catalog.objects.filter(pk=catalog.pk).update(boundary=rows[0], lost_boundary=None)
        outcome.linked.append(catalog)
    if outcome.linked:
        _redraw([catalog.pk for catalog in outcome.linked])
    return outcome


class _NotRelinked(Exception):
    """Linking the catalogs failed, so the load is undone with it."""


def keeping_catalogs_clipped(view):
    """The package's load view, ending with the catalogs linked to what it loaded.

    One transaction: a load whose catalogs could not be linked for an error leaves the
    boundaries, and the catalogs, as they were. A region the new file does not have is
    no error: the load stands, and the admin is told who lost it.
    """

    @wraps(view)
    def load(request, *args, **kwargs):
        if request.method != "POST":
            return view(request, *args, **kwargs)
        try:
            with transaction.atomic():
                return _load(view, request, *args, **kwargs)
        except _NotRelinked:
            logger.exception("Boundaries not loaded: the catalogs clipped to them could not be linked")
            return _undone(request)

    return load


def _load(view, request, *args, **kwargs):
    from adminboundarymanager.models import AdminBoundary

    from georiva.analysis.zonal_stats.tasks import enqueue_restore

    before = dict(AdminBoundary.objects.values_list("pk", "level"))
    lost_already = set(catalogs_without_theirs().values_list("pk", flat=True))
    response = view(request, *args, **kwargs)
    after = dict(AdminBoundary.objects.values_list("pk", "level"))
    if before == after:
        return response  # the form again: nothing was loaded

    try:
        outcome = relink_catalogs()
    except Exception as exc:
        raise _NotRelinked from exc
    replaced = {before[pk] for pk in before.keys() - after} & {after[pk] for pk in after.keys() - before}
    enqueue_restore(sorted(level for level in replaced if level is not None))
    _tell(request, outcome.linked, [c for c in outcome.unmatched if c.pk not in lost_already])
    return response


def _undone(request):
    from django.contrib.messages import get_messages
    from wagtail.admin import messages

    # The package has already said that the data was loaded; reading a message is what drops it.
    list(get_messages(request))
    messages.error(
        request,
        _(
            "The boundaries were not loaded: the catalogs clipped to them could not be linked to the new ones. "
            "Nothing was changed. The server's log says why."
        ),
    )
    return redirect("adminboundarymanager_load_boundary")


def _tell(request, linked, lost):
    from wagtail.admin import messages

    if linked:
        messages.success(
            request,
            ngettext(
                "%(count)d catalog was linked to the new boundary it is clipped to: %(names)s.",
                "%(count)d catalogs were linked to the new boundaries they are clipped to: %(names)s.",
                len(linked),
            )
            % {"count": len(linked), "names": "; ".join(map(_named, linked))},
        )
    if lost:
        messages.warning(
            request,
            ngettext(
                "%(count)d catalog lost the boundary it is clipped to: %(names)s. Unless its clip mode is "
                "'No clipping', files arriving for it fail until the boundary is loaded again or another is "
                "chosen in its Clipping settings.",
                "%(count)d catalogs lost the boundary they are clipped to: %(names)s. Unless their clip mode is "
                "'No clipping', files arriving for them fail until the boundary is loaded again or another is "
                "chosen in their Clipping settings.",
                len(lost),
            )
            % {
                "count": len(lost),
                "names": "; ".join(f"{_named(c)}, clipped to {described(c.lost_boundary)}" for c in lost),
            },
        )


def _named(catalog) -> str:
    return f"{catalog.name} ({catalog.organisation.name})"


# -- the boundary settings, where a country is taken out ---------------------------------


def before_boundary_settings(request, setting):
    """``before_edit_setting``: which catalogs are without their boundary before the save."""
    if _is_boundary_settings(setting) and request.method == "POST":
        request._catalogs_without_boundary = set(catalogs_without_theirs().values_list("pk", flat=True))


def after_boundary_settings(request, setting):
    """``after_edit_setting``: say which catalogs the save took the boundary from.

    Someone who is not the instance admin is told of their own organisation's only.
    """
    from georiva.organisations.ownership import scope_rows

    already = getattr(request, "_catalogs_without_boundary", None)
    if already is None or not _is_boundary_settings(setting):
        return
    lost = catalogs_without_theirs().exclude(pk__in=already)
    if not request.user.is_superuser:
        lost = scope_rows(request, lost)
    _tell(request, [], list(lost))


def _is_boundary_settings(setting) -> bool:
    from adminboundarymanager.models import AdminBoundarySettings

    return isinstance(setting, AdminBoundarySettings)
