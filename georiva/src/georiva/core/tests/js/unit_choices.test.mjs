// A list of units is cut to those the values can be shown in (core/js/unit_choices.js), and no choice is ever lost
// from it. Run with `just admin-js-test`.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import vm from "node:vm";

const SCRIPT = new URL("../../static/core/js/unit_choices.js", import.meta.url);

const option = (value, fits = "", selected = false) => ({
  value,
  selected,
  hidden: false,
  disabled: false,
  dataset: { fits },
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

// Kelvin is shown in °C and in a difference of °C, neither of which is shown in the other.
const [KELVIN, CELSIUS, DIFFERENCE, MM] = ["1", "2", "3", "14"];
const FITS_KELVIN = `${KELVIN} ${CELSIUS} ${DIFFERENCE} `;

const units = (chosen) => [
  option("", "", !chosen),
  option("__create__"),
  option(KELVIN),
  option(CELSIUS),
  option(DIFFERENCE),
  option(MM, "", chosen === MM),
];

test("only the units the incoming one is shown in stay, with the choices that are no unit", () => {
  const select = list({ unitFits: FITS_KELVIN }, units());
  load().open(select);
  assert.deepEqual(offered(select), ["", "__create__", KELVIN, CELSIUS, DIFFERENCE]);
});

test("what is chosen already stays, fit or not", () => {
  const select = list({ unitFits: FITS_KELVIN }, units(MM));
  load().open(select);
  assert.deepEqual(offered(select), ["", "__create__", KELVIN, CELSIUS, DIFFERENCE, MM]);
});

test("a caller gives the ids as numbers, and none to offer every unit", () => {
  const { choices } = load();
  const select = list({}, units());
  choices.narrow(select, [14]);
  assert.deepEqual(offered(select), ["", "__create__", MM]);
  choices.narrow(select, []);
  assert.equal(offered(select).length, 6);
});

test("the list follows the one its incoming unit is chosen from", () => {
  const from = list({}, [option("", "", true), option(KELVIN, FITS_KELVIN), option(MM, "14 ")]);
  const { open } = load({ source_unit_0: from });
  const select = list({ unitFrom: "source_unit_0" }, units());

  open(select);
  assert.equal(offered(select).length, 6, "not chosen yet: every unit");

  from.selectedIndex = 1;
  open(select);
  assert.deepEqual(offered(select), ["", "__create__", KELVIN, CELSIUS, DIFFERENCE]);

  from.selectedIndex = 2;
  open(select);
  assert.deepEqual(offered(select), ["", "__create__", MM]);
});
