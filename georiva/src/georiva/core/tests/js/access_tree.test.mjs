// The Download access page's tree under a slow server (#1083, bugs 9 and 10): a branch asked for twice is filled
// once, and only the newest search is shown. The shared tree (core/js/tree.js) and the page's own script are loaded
// as the page loads them, over a stub of the DOM; each request waits until the test answers it.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import vm from "node:vm";

import { Element, Leaf } from "./tree_dom.mjs";

const SRC = new URL("../../../", import.meta.url);
const SCRIPTS = ["core/static/core/js/tree.js", "downloads/static/downloads/data_access_datasets.js"];

const settle = () => new Promise((resolve) => setImmediate(resolve));

const node = (name, more = {}) => ({
  ref: `catalog:${name}`,
  kind: "catalog",
  name,
  own: null,
  restricted: false,
  restricted_by: [],
  source: null,
  grants: 0,
  detail_url: `/detail/${name}`,
  children_url: null,
  ...more,
});

const MODELS = node("models", { children_url: "/children/models" });
const WIND = node("wind", { ref: "collection:1", kind: "collection" });

/** The page, open, with its tree still empty: `answer(url, nodes)` answers the oldest request waiting on `url`. */
async function open() {
  const ids = ["tree", "tree-empty", "detail", "tree-filter", "restricted-only", "confirm"];
  const elements = Object.fromEntries(ids.map((id) => [`gr-access-${id}`, new Element("div")]));
  elements["gr-access-tree"].id = "gr-access-tree";
  elements["gr-access-config"] = new Leaf(
    JSON.stringify({
      nodesUrl: "/nodes",
      kindLabels: {},
      settingLabels: {},
      text: {
        failed: "Failed",
        restricted: "Restricted",
        restrictedBy: "because of %(names)s",
        inheritedFrom: "from %(name)s",
      },
    }),
  );
  const ready = [];
  const waiting = [];
  const alerts = [];
  const page = {
    document: {
      getElementById: (id) => elements[id] ?? (id.startsWith("gr-access-icon-") ? new Leaf() : null),
      createElement: (tag) => new Element(tag),
      createTextNode: (text) => new Leaf(text),
      querySelector: () => null,
      querySelectorAll: () => [],
      addEventListener: (_, listener) => ready.push(listener),
    },
    fetch: (url) => new Promise((resolve) => waiting.push({ url, resolve })),
    alert: (message) => alerts.push(message),
    // The filter's pause for typing: none here.
    setTimeout: (callback) => callback(),
    clearTimeout() {},
    URLSearchParams,
  };
  page.window = page;
  vm.createContext(page);
  for (const file of SCRIPTS) {
    vm.runInContext(readFileSync(new URL(file, SRC), "utf8"), page, { filename: file });
  }
  ready.forEach((listener) => listener());

  const tree = elements["gr-access-tree"];
  const detail = elements["gr-access-detail"];
  return {
    tree,
    detail,
    alerts,
    asked: (url) => waiting.filter((request) => request.url === url).length,
    async answer(url, nodes, { ok = true, flat = false } = {}) {
      const at = waiting.findIndex((request) => request.url === url);
      assert.notEqual(at, -1, `nothing asked for ${url}`);
      const [request] = waiting.splice(at, 1);
      request.resolve({
        ok,
        headers: { get: () => "application/json" },
        json: async () => (ok ? { nodes, flat } : { error: `${url} failed` }),
        text: async () => `the pane of ${url}`,
      });
      await settle();
    },
    async search(text) {
      elements["gr-access-tree-filter"].value = text;
      elements["gr-access-tree-filter"].dispatch("input");
      await settle();
    },
    async restrictedOnly() {
      elements["gr-access-restricted-only"].checked = true;
      elements["gr-access-restricted-only"].dispatch("change");
      await settle();
    },
    async clickArrow() {
      tree.querySelector(".gr-tree-node__toggle").dispatch("click");
      await settle();
    },
    async clickRow(at) {
      tree.querySelectorAll(".gr-tree-node__name")[at].dispatch("click");
      await settle();
    },
    names: () => tree.querySelectorAll(".gr-tree-node__name").map((name) => name.textContent),
  };
}

test("double-clicking an arrow lists the rows under it once", async () => {
  const page = await open();
  await page.answer("/nodes", [MODELS]);

  await page.clickArrow();
  await page.clickArrow();
  assert.equal(page.asked("/children/models"), 1);
  await page.answer("/children/models", [WIND]);

  assert.deepEqual(page.names(), ["models", "wind"]);
  assert.equal(page.tree.children[0].getAttribute("aria-expanded"), "true");
});

test("a branch that could not be loaded is asked for again", async () => {
  const page = await open();
  await page.answer("/nodes", [MODELS]);

  await page.clickArrow();
  await page.answer("/children/models", [], { ok: false });
  assert.equal(page.tree.children[0].getAttribute("aria-expanded"), "false");
  await page.clickArrow();
  await page.answer("/children/models", [WIND]);

  assert.deepEqual(page.names(), ["models", "wind"]);
});

test("a branch opened again is not loaded again", async () => {
  const page = await open();
  await page.answer("/nodes", [MODELS]);
  await page.clickArrow();
  await page.answer("/children/models", [WIND]);

  await page.clickArrow();
  await page.clickArrow();

  assert.equal(page.asked("/children/models"), 0);
  assert.deepEqual(page.names(), ["models", "wind"]);
});

test("a slow answer to an earlier search is not shown", async () => {
  const page = await open();
  await page.answer("/nodes", [MODELS]);

  await page.search("r");
  await page.search("rain");
  await page.answer("/nodes?q=rain", [node("rain")], { flat: true });
  await page.answer("/nodes?q=r", [node("rain"), node("radar")], { flat: true });

  assert.deepEqual(page.names(), ["rain"]);
});

test("a search still loading does not undo Restricted only", async () => {
  const page = await open();
  await page.answer("/nodes", [MODELS]);

  await page.search("r");
  await page.restrictedOnly();
  await page.answer("/nodes?q=r&restricted=1", [node("radar")], { flat: true });
  await page.answer("/nodes?q=r", [node("rain"), node("radar")], { flat: true });

  assert.deepEqual(page.names(), ["radar"]);
});

test("the failure of an earlier search is not reported", async () => {
  const page = await open();
  await page.answer("/nodes", [MODELS]);

  await page.search("r");
  await page.search("rain");
  await page.answer("/nodes?q=r", [], { ok: false });
  await page.answer("/nodes?q=rain", [node("rain")], { flat: true });

  assert.deepEqual(page.alerts, []);
  assert.deepEqual(page.names(), ["rain"]);
});

test("a slow pane of the row clicked first is not shown under the second", async () => {
  const page = await open();
  await page.answer("/nodes", [node("rain"), node("radar")]);

  await page.clickRow(0);
  await page.clickRow(1);
  await page.answer("/detail/radar");
  await page.answer("/detail/rain");

  assert.equal(page.detail.innerHTML, "the pane of /detail/radar");
});

test("the failure of the row clicked first is not reported", async () => {
  const page = await open();
  await page.answer("/nodes", [node("rain"), node("radar")]);

  await page.clickRow(0);
  await page.clickRow(1);
  await page.answer("/detail/rain", [], { ok: false });
  await page.answer("/detail/radar");

  assert.deepEqual(page.alerts, []);
  assert.equal(page.detail.innerHTML, "the pane of /detail/radar");
});

test("a vector restricted by its u or v says which", async () => {
  const page = await open();

  await page.answer("/nodes", [node("wind-speed", { restricted: true, restricted_by: ["u10"] })]);

  assert.equal(page.tree.querySelector(".gr-badge").title, "because of u10");
});
