// The home page's figures stay as the server wrote them (#1084). Run with `just admin-js-test`.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import vm from "node:vm";

const SCRIPT = new URL("../../../config/static/js/georiva.js", import.meta.url);

test("the site's script leaves the Collections figure alone", async () => {
  const figure = { textContent: "13", classList: { remove() {} } };
  const page = {
    document: {
      getElementById: (id) => (id === "stat-collections" ? figure : null),
      querySelectorAll: () => [],
    },
    matchMedia: () => ({ matches: false }),
    // What STAC's collections listing answers: the catalogs, six of them.
    fetch: async () => ({ ok: true, json: async () => ({ collections: Array(6).fill({}), links: [] }) }),
  };
  page.window = page;

  vm.runInNewContext(readFileSync(SCRIPT, "utf8"), page);
  await new Promise((resolve) => setTimeout(resolve, 0));

  assert.equal(figure.textContent, "13");
});
