// The item page's script loads for the tests beside this one. Run with `just admin-js-test`.
import assert from "node:assert/strict";
import { test } from "node:test";

import { loadItemPage } from "./item_page.mjs";

test("the item page's script loads without starting the page", () => {
  const { ItemDetailMap } = loadItemPage();
  assert.equal(typeof ItemDetailMap.prototype._closeTsPanel, "function");
});
