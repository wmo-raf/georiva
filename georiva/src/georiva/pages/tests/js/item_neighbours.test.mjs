// The item page's Previous and Next open the neighbour at the variable on the map, which changes in place (#1084).
// Run with `just admin-js-test`.
import assert from "node:assert/strict";
import { test } from "node:test";

import { loadItemPage } from "./item_page.mjs";

test("Previous and Next follow the variable chosen on the map", async () => {
  const links = [7, 9].map((pk) => ({ href: `https://kmd.example/items/${pk}/?variable=rain` }));
  const button = {
    dataset: { variableSlug: "temp" },
    classList: { add() {}, remove() {} },
    addEventListener(name, handler) { this[name] = handler; },
  };
  const found = { ".gr-map-var-btn": [button], ".gr-item-nav a": links };
  const { ItemDetailMap } = loadItemPage({
    document: { getElementById: () => null, querySelectorAll: (selector) => found[selector] ?? [], dispatchEvent() {} },
    CustomEvent: class {},
    history: { replaceState() {} },
    location: { href: "https://kmd.example/items/8/?variable=rain" },
  });
  const page = Object.assign(Object.create(ItemDetailMap.prototype), {
    config: {}, currentVarSlug: "rain", tsPoint: null, _syncBoundaryControls() {}, async _applyLayerMode() {},
  });

  page._setupVariableButtons();
  await button.click();

  assert.deepEqual(links.map((link) => link.href), [
    "https://kmd.example/items/7/?variable=temp",
    "https://kmd.example/items/9/?variable=temp",
  ]);
});
