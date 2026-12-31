// A list of units is cut to those the values can be shown in (core/js/unit_choices.js), and no choice is ever lost
// from it. Run with `just admin-js-test`.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import vm from "node:vm";

const SCRIPT = new URL("../../static/core/js/unit_choices.js", import.meta.url);

const option = (value, kind, selected = false) => ({
  value,
  selected,
  hidden: false,
  disabled: false,
  dataset: kind ? { kind } : {},
});
const list = (dataset, options) => ({
  dataset,
  options,
  selectedIndex: options.findIndex((each) => each.selected),
  matches: () => true,
});
const offered = (select) => select.options.filter((each) => !each.hidden && !each.disabled).map((each) => each.value);

function load(elements = {}) {
  const listeners = {};
  const page = {
    document: {
      getElementById: (id) => elements[id] ?? null,
      addEventListener: (event, listener) => (listeners[event] = listener),
    },
  };
  page.window = page;
  vm.runInContext(readFileSync(SCRIPT, "utf8"), vm.createContext(page));
  return { choices: page.GeoRivaUnitChoices, open: (select) => listeners.focusin({ target: select }) };
}

const units = (chosen) => [
  option("", null, !chosen),
  option("K", "K"),
  option("degC", "K"),
  option("mm", "mm", chosen === "mm"),
];

test("only units of the incoming unit's kind stay, with the blank", () => {
  const select = list({ unitKind: "K" }, units());
  load().open(select);
  assert.deepEqual(offered(select), ["", "K", "degC"]);
});

test("what is chosen already stays, fit or not", () => {
  const select = list({ unitKind: "K" }, units("mm"));
  load().open(select);
  assert.deepEqual(offered(select), ["", "K", "degC", "mm"]);
});

test("the list follows the one its incoming unit is chosen from", () => {
  const from = list({}, [option("", null, true), option("K", "K"), option("mm", "mm")]);
  const { open } = load({ source_unit_0: from });
  const select = list({ unitFrom: "source_unit_0" }, units());

  open(select);
  assert.deepEqual(offered(select), ["", "K", "degC", "mm"], "not chosen yet: every unit");

  from.selectedIndex = 1;
  open(select);
  assert.deepEqual(offered(select), ["", "K", "degC"]);

  from.selectedIndex = 2;
  open(select);
  assert.deepEqual(offered(select), ["", "mm"]);
});
