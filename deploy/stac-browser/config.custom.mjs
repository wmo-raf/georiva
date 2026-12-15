// STAC Browser's catalog root, resolved in the browser from the host it was
// served from.
//
// Tenancy on this instance lives in the hostname (ADR 0011): every organisation
// has its own host and its own STAC root, and the root ids stay bare, so
// `/api/stac/` means Kenya's catalog on Kenya's host and Uganda's on Uganda's.
// STAC Browser knows nothing about any of that — it is a static SPA with one
// catalog URL — so the URL has to be computed at page load rather than baked in.
//
// It has to be a *function* for that, and neither of the two simpler forms
// works:
//
//   A string is fixed at build time, so one image could only ever point at one
//   organisation. Every tenant visiting their own /stac-browser/ would be shown
//   whichever organisation was baked in.
//
//   A relative URL ("/api/stac/") is not supported, and fails in a way that
//   looks like a different bug: `isExternalUrl` resolves each link against
//   `catalogUrl` with `URI.relativeTo`, which returns the input unchanged when
//   the base is relative, so *every* link in the catalog is classified as
//   external and routed through /external/ — or refused outright, given
//   `allowExternalAccess` below.
//
// The function form is upstream's own documented answer to this (see
// docs/options.md#catalogurl in the pinned tag). It can only be set from a
// config module, which is why this file — and the build context around it —
// exists at all; SB_catalogUrl is typed as a string in config.schema.json and
// the image's entrypoint JSON-encodes it.
//
// Config precedence upstream, lowest to highest:
//   config.js -> SB_CONFIG (this file) -> SB_* env vars -> runtime-config.js
// The last two are written by the container entrypoint from SB_* variables, so
// setting SB_catalogUrl anywhere would silently win over this file. Nothing in
// docker-compose.yml sets it, and nothing should.

// Restricted files (ADR 0057, #999).
//
// A restricted asset names its schemes in `auth:refs`, an API key in either of two
// headers and the session cookie, and all are true for any STAC client. STAC
// Browser is set up for none of them
// and cannot tell that its visitor is already signed in, so it replaces the
// download button with an "Authentication required" that leads nowhere.
//
// Here the asset's href already does everything a visitor needs. It is the
// Download gate, on this same host, so the session cookie goes with the click:
// the gate hands over the file, sends the visitor to sign in and back, or names
// whom to ask. So the button becomes a plain link to it. This is done here and
// not in the STAC API, whose other clients need the schemes.

// SESSION_SCHEME in georiva/src/georiva/stac/serializers.py.
const SESSION_SCHEME = "georiva_session";
// Where download_gate_path in georiva/src/georiva/downloads/access.py points.
const DOWNLOAD_GATE = "/api/downloads/";
// "May": an open variable in a restricted collection goes through the gate too,
// which lets anyone take it.
const RESTRICTED_NOTE =
  "**Restricted download.** You may be asked to sign in, and your account may need access to this file.";

function offerRestrictedAssetsAsDownloads(stac) {
  for (const asset of Object.values(stac.assets ?? {})) {
    if (asset["auth:refs"]?.includes(SESSION_SCHEME)) {
      delete asset["auth:refs"];
      asset.description = [asset.description, RESTRICTED_NOTE].filter(Boolean).join("\n\n");
    }
  }
  return stac;
}

// STAC Browser gives its download links a `download` attribute, which saves
// whatever answers: the sign-in page would land on disk named as the GeoTIFF.
// Without it the link is followed, so a page is shown and a file still downloads.
function followGateLinks(event) {
  const link = event.target.closest?.("a[download]");
  if (link?.href.startsWith(`${window.origin}${DOWNLOAD_GATE}`)) {
    link.removeAttribute("download");
  }
}

// The build reads this module in Node too, where there is no document.
if (typeof document !== "undefined") {
  document.addEventListener("click", followGateLinks, true);
}

export default {
  catalogUrl: () => `${window.origin.toString().replace(/\/?$/, "")}/api/stac/`,

  // Only ever shown if a root catalog reports no title of its own. Ours always
  // does — the STAC landing page is titled after the organisation serving the
  // host — so this is the instance name rather than any one organisation's.
  catalogTitle: "GeoRiva",

  // Keep the browser inside the catalog it was pointed at. With catalogUrl
  // following the host, "external" means another origin — including another
  // organisation's — and there is no reason for a tenant's browser to wander
  // there. Assets are unaffected: they are rendered and downloaded, not browsed.
  allowExternalAccess: false,

  // Read-only here: data arrives through feeds and is managed in the admin.
  // Upstream's "auto" would offer editing as soon as a catalog advertised it.
  transactions: "off",

  preprocessSTAC: offerRestrictedAssetsAsDownloads,
};
