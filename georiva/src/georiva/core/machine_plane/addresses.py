"""The addresses of the services that answer without a Host.

Titiler and Martin read object storage and the database directly. Neither sees a
usable Host header — the browser dials them through nginx on whatever hostname
the portal happens to run on, and Titiler dials Django back on an internal
container name that belongs to no organisation at all. So neither can resolve a
tenant the way ``OrganisationMiddleware`` does, and neither should try:
tenancy logic copied into a second and third service is tenancy logic that
drifts out of step with the first.

The organisation therefore travels *in the address*. Titiler's routes open with
an ``{org}`` segment, Martin's function takes an ``org`` parameter, and both stay
purely conventional — they read the org they were handed and join or concatenate
with it, deciding nothing. Deciding is Django's job, and this module is where it
happens: every machine-plane URL on the instance is built here, from an object
whose organisation was already established by the request that fetched it. Host
and path then agree because the same request produced both.

The grammar mirrors the storage grammar deliberately (``{org}/{catalog}/…``, see
``core.storage.path_resolution``): a Titiler tile URL and the COG key behind it differ
only by prefix, so an operator reading one can find the other.

Since #274 the grammar is read as well as written: the nginx gateway hands
Django a tile URL it did not build and asks whose collection it addresses.
:func:`scope_of` is that reader, and it lives here rather than beside the gate
for one reason — it is the exact inverse of the builders above, and an inverse
that drifts from its function is a gate that authorises one collection while the
tile server reads another.
"""

import hashlib
import json
from collections import namedtuple
from urllib.parse import parse_qs, unquote, urlencode

from georiva.core.models import OutOfRange

TITILER_PREFIX = "/titiler"
MARTIN_PREFIX = "/martin"

#: Martin's function source, mounted under its own tile path.
MARTIN_BOUNDARY_STATS_SOURCE = "boundary_stats"

#: The path segment closing the org-scoped KVP WMTS endpoint,
#: ``/titiler/{org}/wmts`` — three segments exactly, so it can never be read
#: as the ``{org}/{catalog}/{collection}/{variable}`` tile grammar.
WMTS_KVP_SEGMENT = "wmts"

#: The leaf of a two-band vector texture, which stands where a variable slug
#: stands in every other tile URL: its two variables are named in the query.
VECTOR_PREVIEW_LEAF = "vector-preview.png"

#: The organisation, catalog, collection and variables a machine-plane URL
#: addresses — everything needed to decide whether it may be served, and nothing
#: more. ``visibility`` is the collection's, but a variable can be switched off
#: on its own (#1080), so every variable drawn from is named: one, or a vector
#: texture's u and v. A WMTS GetCapabilities scopes to the organisation alone —
#: catalog and collection are ``None``, and there are no variables — because
#: discovery addresses no collection: the document itself filters per layer
#: inside Django (#354).
MachineScope = namedtuple("MachineScope", "org catalog collection variables", defaults=((),))


def _named_once(query, *names):
    """The value of each of ``names`` in ``query``, or ``None`` if any is missing,
    blank or given twice.

    Which of two duplicates the service behind the proxy reads is not something
    this side can see, so a request that leaves it a choice is refused rather
    than authorised against a guess. A blank one counts: it is a duplicate too.
    """
    params = parse_qs(query, keep_blank_values=True)
    values = [params.get(name, []) for name in names]
    if not all(len(v) == 1 and v[0] for v in values):
        return None
    return tuple(v[0] for v in values)


def _titiler_scope(segments, query):
    """The scope of ``/titiler/{org}/{catalog}/{collection}/{variable}/…``.

    Every Titiler route on the instance sits under the four-segment prefix
    (``TILE_ROUTE_PREFIX`` in ``titiler-app/app/main.py``), so a URL that does
    not reach a variable addresses no data and gets no scope — which the gate
    reads as a denial. The service's own ``/docs`` and ``/openapi.json`` fall
    under that too, and being unreachable through the proxy is the correct
    answer for them.

    The one exception is the vector texture, ``…/{collection}/vector-preview.png``,
    whose two variables are in its query (:func:`titiler_vector_preview_url`).
    """
    if len(segments) < 5:
        return None
    variables = (segments[4],)
    if segments[4:] == [VECTOR_PREVIEW_LEAF]:
        variables = _named_once(query, "u_variable", "v_variable")
        if variables is None:
            return None
    return MachineScope(*segments[1:4], variables)


def _martin_scope(query):
    """The scope of Martin's zonal-stats tile, carried in its query parameters.

    ``georiva_boundary_stats`` already requires the triple and the variable, and
    answers an empty tile for one that names nothing (ADR 0013). This reads the
    same four, each of which must be given once (:func:`_named_once`).
    """
    named = _named_once(query, "org", "catalog", "collection", "variable")
    if named is None:
        return None
    *triple, variable = named
    return MachineScope(*triple, (variable,))


def _wmts_scope(org, query):
    """The scope of a KVP request on ``/titiler/{org}/wmts``.

    KVP parameter *names* are case-insensitive (OGC 06-121r3, and legacy
    clients exercise that), so ``layer`` and ``LAYER`` are one parameter — and
    two spellings of it are a repetition, refused for the same reason Martin's
    duplicates are: which one the shim would read is not visible from here.

    ``GetTile`` and ``GetFeatureInfo`` name their data in ``LAYER`` as
    ``catalog:collection:variable`` — the organisation stays in the path, never
    in the identifier (#354). ``GetCapabilities`` names no collection at all
    and scopes to the organisation alone; anything else, or anything
    half-spelt, scopes to nothing.

    Unlike path slugs, ``LAYER`` percent-decodes here (``parse_qs``), exactly
    as Martin's query triple does: the shim on the other side of the proxy
    reads the same decoded value, so the collection this authorises is still
    the collection that will be read.
    """
    params = {}
    for name, values in parse_qs(query, keep_blank_values=True).items():
        params.setdefault(name.lower(), []).extend(values)

    requests = params.get("request", [])
    if len(requests) != 1:
        return None
    operation = requests[0].lower()
    if operation == "getcapabilities":
        return MachineScope(org, None, None)
    if operation not in ("gettile", "getfeatureinfo"):
        return None

    layers = params.get("layer", [])
    if len(layers) != 1:
        return None
    parts = layers[0].split(":")
    if len(parts) != 3 or not all(parts):
        return None
    return MachineScope(org, parts[0], parts[1], (parts[2],))


def _is_rewritten_by_the_proxy(path):
    """Whether ``path`` has other segments once nginx has normalised it for proxying.

    True of one with a dot segment, an encoded separator, a backslash or a ``#``.
    The address judged here is the one the tile server reads, so such a path is
    not an address. ``$rewritten_tile_address`` in
    ``deploy/nginx/nginx.conf`` refuses the same paths; change them together.
    Any other encoding (``/point/37%2C0``) moves no segment and is fine.
    """
    if "#" in path:
        return True
    segments = [unquote(segment) for segment in path.split("/")]
    return any(segment in (".", "..") or "/" in segment or "\\" in segment for segment in segments)


def scope_of(uri):
    """The collection and variables a machine-plane ``uri`` addresses, or ``None``.

    Takes the original request line as nginx received it — path and query, still
    percent-encoded — and returns the scope that decides whether it may be
    served. Anything this does not recognise returns ``None``, and the caller
    treats that as "no". Encoded *path* slugs are left encoded on purpose: they
    then match no row and are denied, which is the right answer for an address
    whose spelling is trying to be two things at once. Query values — Martin's
    four, a vector texture's pair, the WMTS ``LAYER`` — decode instead, because the service behind the
    proxy decodes them identically before reading.

    A path the proxy would rewrite on its way to the tile server scopes to
    nothing: what is judged here must be what is read there.

    Recognising is all this does. Whether the collection exists, and who may see
    it, is :mod:`georiva.core.machine_plane.auth_view`'s question.
    """
    path, _, query = (uri or "").partition("?")
    if _is_rewritten_by_the_proxy(path):
        return None
    segments = [segment for segment in path.split("/") if segment]
    if not segments:
        return None
    if segments[0] == TITILER_PREFIX.strip("/"):
        if len(segments) == 3 and segments[2] == WMTS_KVP_SEGMENT:
            return _wmts_scope(segments[1], query)
        return _titiler_scope(segments, query)
    if segments[:2] == [MARTIN_PREFIX.strip("/"), MARTIN_BOUNDARY_STATS_SOURCE]:
        return _martin_scope(query)
    return None


def org_slug_of(collection) -> str:
    """The slug of the organisation owning ``collection``'s catalog.

    Takes a ``Collection`` and nothing else. An earlier version accepted
    anything with a ``.collection`` attribute, which quietly did the wrong thing
    for an ``Asset`` (whose ``.collection`` route runs through ``.item``) — and
    the wrong thing here is a URL under another institution's prefix. Callers
    holding an item or a variable pass ``obj.collection``; it is one attribute,
    and it says which chain is being walked.

    Deliberately not defensive beyond that: a missing link is a broken row, and
    a blank org segment would address nothing or somebody else.
    """
    return collection.catalog.organisation.slug


def titiler_collection_root(org_slug, catalog_slug, collection_slug) -> str:
    """The Titiler route prefix identifying one collection of one organisation."""
    return f"{TITILER_PREFIX}/{org_slug}/{catalog_slug}/{collection_slug}"


def titiler_variable_root(org_slug, catalog_slug, collection_slug, variable_slug) -> str:
    """The Titiler route prefix identifying one variable of one organisation."""
    return f"{titiler_collection_root(org_slug, catalog_slug, collection_slug)}/{variable_slug}"


def titiler_preview_url(item, variable, style=None) -> str:
    """A rendered preview of ``item``'s ``variable`` band.

    The organisation comes from the item rather than from the caller, so a page
    cannot hand Titiler a catalog of one tenant under the org segment of
    another: the two segments are read from the same row.

    ``style`` (a ``VariableStyle`` row) pins a non-default style as a query
    param — a rendering parameter, never a path segment (ADR 0023). Omission
    deliberately names nothing: a URL that spelled out the default's slug
    would survive a default flip still pointing at the old default.

    ``variable`` is the ``Variable`` row where the caller holds one, and the
    URL then carries the version token that makes a colorized response
    honestly cacheable — an edited style or range, or re-ingested data, is a
    different URL. A bare slug is accepted for callers holding nothing more
    (the page templatetag): the variable is then read off the item's own
    drawable asset for that slug — its COG or its Store asset. Only an item with no such asset goes out untokened,
    and Titiler declares nothing cacheable for an untokened URL.
    """
    collection = item.collection
    params = {"time": item.time_iso}
    if item.reference_time:
        params["reftime"] = item.reference_time_iso
    asset = None
    if isinstance(variable, str):
        # A pinned style knows its own variable, so even a slug-only caller
        # gets the token then — a styled-but-untokened URL would undo the
        # honesty the token exists for.
        variable_slug = variable
        asset = _drawable_asset(item, slug=variable_slug)
        variable = style.variable if style else (asset.variable if asset else None)
    else:
        variable_slug = variable.slug
        asset = _drawable_asset(item, variable_id=variable.pk)
    if style is not None:
        params["style"] = style.slug
    if variable is not None:
        params["v"] = preview_version_token(
            variable,
            style if style is not None else variable.default_style,
            asset,
        )
    root = titiler_variable_root(
        org_slug_of(collection),
        collection.catalog.slug,
        collection.slug,
        variable_slug,
    )

    return f"{root}/preview.webp?{urlencode(params)}"


def _drawable_asset(item, *, slug=None, variable_id=None):
    """The item's asset Titiler draws for one variable — its COG or its Store
    asset (``Asset.is_drawable``) — or ``None``.

    Filtered in Python over ``item.assets.all()`` so a caller that prefetched
    ``assets__variable`` pays no query per item."""
    for asset in item.assets.all():
        if not asset.is_drawable:
            continue
        if variable_id is not None and asset.variable_id == variable_id:
            return asset
        if slug is not None and asset.variable.slug == slug:
            return asset
    return None


def texture_bounds(item, variable) -> list | None:
    """The area, in longitude and latitude, that :func:`titiler_encoded_preview_url`'s picture is laid over: that of
    the asset it is drawn from (``core.grids``)."""
    asset = _drawable_asset(item, variable_id=variable.pk)
    bounds = item.bounds if asset is None else asset.extent
    return list(bounds) if bounds else None


def data_version_token(modified, checksum: str) -> str:
    """A short hash of which stored bytes an asset is, from its row.

    ``modified`` moves whenever the asset row is rewritten (re-ingest, a
    corrected forecast run) and ``checksum`` — when the ingest path supplied
    one — pins the content itself. Together they keep an ``immutable``
    picture from outliving the data under its URL. Titiler is told the same
    token for each timestep (``data_versions``)."""
    basis = f"{modified.isoformat() if modified else ''}:{checksum}"
    return hashlib.sha1(basis.encode()).hexdigest()[:8]


def _versioned(render_token: str, asset) -> str:
    """The ``v=`` of one Variable's picture: what it is drawn with, then the data it is drawn from.

    Written so that Titiler can hold each half against what it drew: it answers
    ``immutable`` only where both match (``titiler-app/app/middleware.py``).
    With no asset there is no data to name, and the answer is kept nowhere."""
    if asset is None:
        return render_token
    return f"{render_token}-{data_version_token(asset.modified, asset.checksum)}"


def preview_version_token(variable, style=None, asset=None) -> str:
    """The ``v=`` of a colorized preview: style token, plus the data version
    when the asset is known."""
    return _versioned(style_version_token(variable, style), asset)


def texture_version_token(variable, asset=None) -> str:
    """The ``v=`` of an encoded texture: render-config token, plus the data
    version when the asset is known."""
    return _versioned(render_config_token(variable), asset)


def render_config_token(variable) -> str:
    """A short hash of everything baked into an encoded texture's pixels.

    The first half of the ``v=`` on :func:`titiler_encoded_preview_url`, so a
    change to the variable's render range is a *different URL* (ADR 0021). It
    is published in the palette payload too, where Titiler checks it.
    A hash rather than a stored counter: identical config always yields the
    same URL, and there is no version state to migrate or drift.
    """
    return hashlib.sha1(_render_range_basis(variable).encode()).hexdigest()[:8]


def _render_range_basis(variable) -> str:
    """The hash basis both tokens share: everything a rescale bakes in.

    One spelling for the two token schemes, so a change to what "the render
    range" means cannot move one token and not the other."""
    basis = f"{variable.value_min}:{variable.value_max}:{variable.scale_type or 'linear'}"
    # The served unit changes no pixel, but it changes the numbers a client
    # unscales a texture into and labels it with (ADR 0046 §16). Only when it
    # differs from the source unit, so an unconverted variable keeps its URLs.
    if variable.unit_id != variable.source_unit_id:
        basis += f":unit={variable.unit.symbol}:{variable.scale}:{variable.offset}"
    # A catalog that crops its maps to a boundary (ADR 0038) bakes that crop into
    # every texture and preview, so moving to or from it must be a different URL.
    # Only when it applies, so every other catalog keeps the URLs it already has.
    catalog = variable.collection.catalog
    if catalog.clip_mode == "display" and catalog.boundary_id is not None:
        basis += f":display={catalog.boundary_id}"
    return basis


def style_version_token(variable, style=None) -> str:
    """A short hash of everything baked into a *colorized* output's pixels.

    Extends :func:`render_config_token` with the style's stops snapshot
    (ADR 0023): a colorized preview or tile renders range, scale *and*
    palette, so any of the three changing must change the URL for its
    responses to be honestly cacheable. ``style`` is the one being rendered —
    the default for a styleless URL — or ``None`` for a still-grayscale
    variable, whose empty basis segment keeps the token stable until a first
    style appears. Encoded textures deliberately keep the styleless token:
    encoding bakes no palette in, and sharing this hash would churn every
    cached texture on a palette edit.
    """
    stops = json.dumps(style.stops, sort_keys=True) if style is not None else ""
    basis = f"{_render_range_basis(variable)}:{stops}"
    # A transparent under or over is baked in too (#788). Only when one is set,
    # so a clamping style, every style before it, keeps the URLs it has.
    if style is not None and (style.under, style.over) != (OutOfRange.CLAMP, OutOfRange.CLAMP):
        basis += f":under={style.under}:over={style.over}"
    return hashlib.sha1(basis.encode()).hexdigest()[:8]


def titiler_encoded_preview_url(item, variable, asset=None) -> str:
    """The value-encoded texture of ``item``'s ``variable`` band (ADR 0021).

    The whole extent as one image, pixels rescaled to the variable's current
    ``value_min``/``value_max`` — the machine texture WeatherLayers unscales
    client-side. Derived at request time from the COG; the ``v`` token turns
    a render-config edit, and corrected data, into a new URL (#1080).
    ``asset`` is the one drawn, for a caller that holds it; else it is found
    among the item's, at no query where ``assets`` was prefetched.
    The org comes from the item's own row, as in :func:`titiler_preview_url`.
    """
    collection = item.collection
    params = {"time": item.time_iso}
    if item.reference_time:
        params["reftime"] = item.reference_time_iso
    params["v"] = texture_version_token(variable, asset or _drawable_asset(item, variable_id=variable.pk))
    root = titiler_variable_root(
        org_slug_of(collection),
        collection.catalog.slug,
        collection.slug,
        variable.slug,
    )

    return f"{root}/encoded-preview.png?{urlencode(params)}"


def vector_render_config_token(u_variable, v_variable) -> str:
    """A short hash of everything baked into a two-band vector texture's pixels.

    Both components are encoded over the union of their ranges, so a change to
    *either* variable's range moves every pixel of both bands: the basis is the
    two single-band bases in order (u, then v). Order matters because the
    bands are not interchangeable. It says nothing of the data, so an address
    carrying it alone is kept by no cache; :func:`titiler_vector_preview_url`
    carries each component's own token instead (#1080).
    """
    basis = f"{_render_range_basis(u_variable)}|{_render_range_basis(v_variable)}"
    return hashlib.sha1(basis.encode()).hexdigest()[:8]


def titiler_vector_preview_url(item, u_variable, v_variable) -> str:
    """The two-band (u, v) encoded texture for ``item``'s time (#593).

    Addressed on the *collection* — ``/{org}/{catalog}/{collection}/vector-preview.png`` —
    with the pair named in the query. The leaf stands where a variable slug
    stands in every other tile URL, so :func:`scope_of` authorises it against
    the collection like any tile route, and one visibility decision covers both
    components, each of which must be active. That only holds while both variables live in that one
    collection, so a pair from elsewhere has no address.
    """
    collection = item.collection
    for variable in (u_variable, v_variable):
        if variable.collection_id != collection.pk:
            raise ValueError(f"{variable.slug!r} is not a variable of the item's collection")
    params = {"u_variable": u_variable.slug, "v_variable": v_variable.slug, "time": item.time_iso}
    if item.reference_time:
        params["reftime"] = item.reference_time_iso
    # One token per component, u's first: the bands are not interchangeable.
    params["v"] = ".".join(
        texture_version_token(variable, _drawable_asset(item, variable_id=variable.pk))
        for variable in (u_variable, v_variable)
    )
    root = titiler_collection_root(org_slug_of(collection), collection.catalog.slug, collection.slug)
    return f"{root}/{VECTOR_PREVIEW_LEAF}?{urlencode(params)}"


def martin_boundary_stats_url(collection, base) -> str:
    """Martin's zonal-stats tile URL for ``collection``, less the varying params.

    Carries the ``org``/``catalog``/``collection`` triple that pins the tile to
    one organisation's rows; the caller drawing the map appends the parameters
    that change as it is driven (``variable``, ``time``, ``admin_level``,
    ``reference_time``). Those name nothing outside the triple, so a client
    editing them can only ever move within the collection it was given.

    ``base`` is required rather than defaulted to :data:`MARTIN_PREFIX`: the map
    fetches these cross-origin in some deployments, so every real caller builds
    an absolute URL from the request, and a default would only ever be a wrong
    answer that looked like a working one.
    """
    params = urlencode(
        {
            "org": org_slug_of(collection),
            "catalog": collection.catalog.slug,
            "collection": collection.slug,
        }
    )
    return f"{base.rstrip('/')}/{MARTIN_BOUNDARY_STATS_SOURCE}/{{z}}/{{x}}/{{y}}?{params}"


def wmts_kvp_endpoint(organisation, api_key=None) -> str:
    """The org-scoped KVP WMTS endpoint under the Titiler proxy (#354).

    The one paste-able URL a legacy client needs: GetCapabilities, GetTile and
    GetFeatureInfo all answer here, addressed by KVP parameters rather than
    path segments. Org-level rather than variable-level on purpose — the whole
    point of WMTS is that one URL per organisation discovers everything — so
    the argument is the ``Organisation`` row itself, not something to walk an
    org out of.

    ``api_key`` keys the address exactly as it keys the tile templates and the
    capabilities URL (#360): a keyed document advertises this endpoint as the
    one its reader should keep asking on, and a bare spelling there would drop
    a legacy client — which appends parameters but cannot edit the ones it was
    given — back to the public-only view on its very next request.
    """
    return keyed(f"{TITILER_PREFIX}/{organisation.slug}/{WMTS_KVP_SEGMENT}", api_key)


def wmts_layer_identifier(variable) -> str:
    """The WMTS layer identifier a capabilities document advertises (#354).

    ``catalog:collection:variable`` — the organisation stays in the URL path,
    never in the identifier, because the document is already per-organisation
    and a second spelling of the tenant could disagree with the first. Not a
    URL, but machine-plane grammar all the same: :func:`_wmts_scope` splits a
    KVP ``LAYER`` parameter back into this triple, and a writer living
    anywhere else is an inverse waiting to drift.
    """
    collection = variable.collection
    return f"{collection.catalog.slug}:{collection.slug}:{variable.slug}"


#: The WMTS dimension identifiers the capabilities document may advertise
#: (#358). Named here, beside the template builder that turns them into
#: placeholders, so the document's writer imports them rather than spelling
#: them again.
WMTS_TIME_DIMENSION = "Time"
WMTS_REFTIME_DIMENSION = "Reftime"

#: The tile-route query parameter each advertised WMTS dimension drives —
#: identifier as the capabilities document spells it, parameter as the tile
#: route reads it (and as the KVP shim forwards it). One mapping, because the
#: document's ``{Time}``/``{Reftime}`` placeholders and the route's
#: ``time``/``reftime`` are two spellings of the same axis and may not drift.
WMTS_DIMENSION_PARAMS = {
    WMTS_TIME_DIMENSION: "time",
    WMTS_REFTIME_DIMENSION: "reftime",
}

#: The WMTS ``{Style}`` placeholder and the tile-route query parameter it
#: fills (#359) — the same ``?style=`` every styled machine-plane URL carries
#: (ADR 0023), paired here for the same no-drift reason as the dimensions.
WMTS_STYLE_PLACEHOLDER = "Style"
WMTS_STYLE_PARAM = "style"


def _api_key_pair(api_key):
    """The ``api_key=…`` query pair a keyed WMTS document writes, encoded.

    The parameter is the one credential transport the tile gate reads from a
    URL (``accounts.authentication.QUERY_PARAM``, forwarded onto the nginx
    auth subrequest, ADR 0015). Imported late: this module is a leaf the model
    layer loads early, and the authentication module reaches back into models.
    """
    from georiva.accounts.authentication import QUERY_PARAM

    return urlencode({QUERY_PARAM: api_key})


def keyed(url, api_key):
    """``url`` with the caller's credential opening its query, or unchanged.

    The two org-level WMTS addresses a keyed document advertises — where to
    refresh capabilities, and where to ask everything else — carry the key the
    same way and must keep carrying it the same way, so they say it once here. The
    Connect panel's STAC and EDR addresses are keyed here too (#1084).
    Only for addresses with no query of their own; the tile template appends
    to one it is already building.
    """
    return f"{url}?{_api_key_pair(api_key)}" if api_key else url


def _wmts_rest_template(variable, leaf, dimensions, styled, api_key) -> str:
    """A REST ``ResourceURL`` template addressing ``variable``'s tile grid.

    The shared trunk of the two templates a Layer advertises (#354, #379): the
    per-variable route down to ``{TileMatrix}/{TileCol}/{TileRow}``, then
    ``leaf`` — ``.png`` for the tile itself, the clicked pixel for an identify
    — and then the query both spell identically. Written once because the two
    templates must name the same layer at the same instant in the same style,
    or a client would identify a pixel of a tile it is not looking at.
    """
    collection = variable.collection
    root = titiler_variable_root(
        org_slug_of(collection),
        collection.catalog.slug,
        collection.slug,
        variable.slug,
    )
    template = f"{root}/tiles/WebMercatorQuad/{{TileMatrix}}/{{TileCol}}/{{TileRow}}{leaf}"
    params = (
        [
            (WMTS_STYLE_PARAM, WMTS_STYLE_PLACEHOLDER),
        ]
        if styled
        else []
    )
    params += [(WMTS_DIMENSION_PARAMS[identifier], identifier) for identifier in dimensions]
    parts = [f"{param}={{{placeholder}}}" for param, placeholder in params]
    if api_key:
        parts.append(_api_key_pair(api_key))
    query = "&".join(parts)
    return f"{template}?{query}" if query else template


def wmts_rest_tile_template(variable, dimensions=(), styled=False, api_key=None) -> str:
    """The REST ``ResourceURL`` template a capabilities Layer advertises (#354).

    The existing per-variable tile route, spelt as a WMTS template: the
    ``{TileMatrix}``/``{TileCol}``/``{TileRow}`` placeholders are the client's
    to fill, everything around them is the grammar the rest of this module
    writes — org read from the variable's own row, ``WebMercatorQuad`` because
    it is the only TileMatrixSet the document advertises.

    ``dimensions`` names the layer's advertised dimension identifiers (#358):
    each becomes a ``{Identifier}`` placeholder on the query parameter the tile
    route reads, so a client's time slider fills ``{Time}`` and a
    dimension-ignorant client substitutes the document's defaults — either way
    landing on the same route the gate authorises. A layer with no items
    advertises no dimensions and gets a bare template: there is no honest time
    to name, and a layer without data cannot serve tiles under any spelling.

    ``styled`` adds a ``{Style}`` placeholder on the ``style`` query parameter
    (#359) — set only when the layer advertises real named styles, because the
    placeholder invites the client to substitute an advertised identifier and
    the no-styles placeholder entry names no slug the tile route knows: a
    styleless request already renders the default (ADR 0023).

    ``api_key`` writes the caller's own credential into the template (#360) —
    the transport a legacy client needs, because it can fill placeholders but
    cannot append parameters. Only a document already personal to that caller
    may pass it, and such documents never enter a shared cache.
    """
    return _wmts_rest_template(variable, ".png", dimensions, styled, api_key)


def wmts_rest_featureinfo_template(variable, dimensions=(), styled=False, api_key=None) -> str:
    """The REST identify template a capabilities Layer advertises (#379).

    The tile template with the clicked pixel spliced in: ``{J}`` and ``{I}``
    are WMTS 1.0's names for the row and column of a pixel *within* the tile,
    and a client fills them from the same click that named the tile. The
    answer comes back as the one ``InfoFormat`` the document offers, so the
    leaf is ``.json`` rather than a format placeholder — there is no second
    rendering to choose between.

    Without this a Layer declares an ``InfoFormat`` no REST client can reach:
    identify was KVP-only, discoverable through ``OperationsMetadata`` alone
    (#363). ``dimensions``, ``styled`` and ``api_key`` mean exactly what they
    mean on the tile template, and are passed through unchanged, because an
    identify that named a different time or style than the tile beside it
    would explain a pixel nobody is looking at.
    """
    return _wmts_rest_template(variable, "/{J}/{I}.json", dimensions, styled, api_key)


def wmts_capabilities_url(organisation, api_key=None) -> str:
    """The REST capabilities document on the metadata plane (#354).

    What Titiler itself fetches when proxying a KVP GetCapabilities, and what
    API tooling reads without speaking KVP. Org-in-path on a Django plane for
    the same reason ``tile_config`` is: Titiler dials it on an internal
    hostname that belongs to no organisation, so the path is the only copy of
    the tenant (ADR 0013).

    ``api_key`` keys the address as it keys the tile templates (#360): a keyed
    document advertises this as its own refresh URL, and a bare spelling there
    would silently drop the caller back to the public-only view.
    """
    return keyed(
        f"/api/{WMTS_KVP_SEGMENT}/{organisation.slug}/WMTSCapabilities.xml",
        api_key,
    )
