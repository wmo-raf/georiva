// Run with `just stac-browser-test`. Node's own runner: nothing to install.
import assert from "node:assert/strict";
import { test } from "node:test";

// The module listens on the document as it loads, so there has to be one first.
const listeners = [];
globalThis.document = { addEventListener: (...args) => listeners.push(args) };
globalThis.window = { origin: "https://kenya.example" };
const { default: config } = await import("./config.custom.mjs");

const GATE = "https://kenya.example/api/downloads/chirps/monthly/20060401T000000Z/precip_cog/";

function item(asset) {
  return { assets: { precip_cog: { href: GATE, ...asset } } };
}

/** Clicks a link drawn with a `download` attribute; says whether it kept it. */
function keepsDownloadAttribute(href) {
  let kept = true;
  const link = { href, removeAttribute: (name) => (kept = kept && name !== "download") };
  const [type, handler, capture] = listeners[0];
  assert.deepEqual([type, capture], ["click", true]);
  handler({ target: { closest: () => link } });
  return kept;
}

test("a restricted asset is offered as a download, and says it is restricted", () => {
  const { precip_cog: asset } = config.preprocessSTAC(item({ "auth:refs": ["georiva_api_key_header", "georiva_api_key", "georiva_session"] })).assets;

  assert.equal("auth:refs" in asset, false);
  assert.equal(asset.href, GATE);
  assert.match(asset.description, /restricted/i);
});

test("a restricted asset keeps its own description", () => {
  const stac = item({ "auth:refs": ["georiva_session"], description: "Monthly rainfall." });
  assert.match(config.preprocessSTAC(stac).assets.precip_cog.description, /^Monthly rainfall\.\n\n.*restricted/is);
});

test("an asset the browser session does not open keeps its sign-in", () => {
  const stac = item({ "auth:refs": ["upstream_oidc"] });
  assert.deepEqual(config.preprocessSTAC(stac).assets.precip_cog["auth:refs"], ["upstream_oidc"]);
});

test("an open asset, and an object with no assets, are left alone", () => {
  assert.deepEqual(config.preprocessSTAC(item({})), item({}));
  assert.deepEqual(config.preprocessSTAC({ type: "Catalog" }), { type: "Catalog" });
});

test("a link to the Download gate is followed, not saved", () => {
  assert.equal(keepsDownloadAttribute(GATE), false);
});

test("any other download link is still saved", () => {
  assert.equal(keepsDownloadAttribute("https://kenya.example/storage/georiva-assets/a.tif"), true);
  assert.equal(keepsDownloadAttribute("https://elsewhere.example/api/downloads/a.tif"), true);
});

test("a click on anything else is ignored", () => {
  listeners[0][1]({ target: { closest: () => null } });
});
