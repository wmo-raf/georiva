// The Styling page's colour pickers keep a stop's transparency (#1079, bug 6): a picker has no alpha channel,
// so a colour picked over #RRGGBBAA must not come out opaque. Run with `just admin-js-test`. Node's own runner:
// nothing to install. The page's own files are loaded, over a stub of the little of the DOM they touch.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import vm from "node:vm";

const JS = new URL("../../static/core/js/", import.meta.url);

/** The page's scripts, loaded in order into a window of their own holding `elements` by id. */
function load(elements = {}) {
  const page = {
    document: { getElementById: (id) => elements[id] ?? null, addEventListener() {} },
    // The preview bar asks the server for its legend after a delay: never, here.
    setTimeout() {},
    clearTimeout() {},
  };
  page.window = page;
  vm.createContext(page);
  for (const file of ["stepped_classes.js", "style_editor.js"]) {
    vm.runInContext(readFileSync(new URL(file, JS), "utf8"), page, { filename: file });
  }
  return page;
}

/** An element: a value, attributes, and listeners that `type` calls as a person's typing or picking would. */
function element(value = "") {
  const listeners = {};
  const attributes = {};
  return {
    value,
    dataset: {},
    style: {},
    addEventListener: (event, listener) => (listeners[event] ??= []).push(listener),
    setAttribute: (name, to) => (attributes[name] = to),
    getAttribute: (name) => attributes[name] ?? null,
    removeAttribute: (name) => delete attributes[name],
    type(to) {
      this.value = to;
      listeners.input.forEach((listener) => listener({ target: this }));
    },
    click: () => listeners.click.forEach((listener) => listener({})),
    change: () => listeners.change.forEach((listener) => listener({})),
  };
}

/** A table row whose parts are found by the selectors the script uses. */
function row(selectors) {
  const parts = Object.fromEntries(selectors.map((selector) => [selector, element()]));
  return {
    parts,
    querySelector: (selector) => parts[selector] ?? null,
    querySelectorAll: () => [parts['[name="stop_value"]'], parts['[name="stop_color"]']],
  };
}

const stopRow = () => row(['[name="stop_value"]', '[name="stop_color"]', ".vs-stop-picker", ".vs-remove-stop"]);
const classRow = () =>
  row([
    ".vs-class-from",
    ".vs-class-to",
    ".vs-class-color",
    ".vs-stop-picker",
    ".vs-class-transparent",
    ".vs-class-add",
    ".vs-class-remove",
  ]);

const tableBody = (rows = []) => ({
  rows,
  querySelectorAll: () => [...rows],
  appendChild: (added) => rows.push(added),
  replaceChildren: () => rows.splice(0),
});
const rowTemplate = (make) => ({ content: { firstElementChild: { cloneNode: make } } });

/** The editor of a custom style with `stops` ([value, color] pairs), opened. */
function open(stops) {
  const body = tableBody(
    stops.map(([value, color]) => {
      const made = stopRow();
      made.parts['[name="stop_value"]'].value = String(value);
      made.parts['[name="stop_color"]'].value = color;
      return made;
    }),
  );
  const classes = tableBody();
  const page = load({
    "vs-origin-values": { textContent: '{"RAMP": "ramp", "TEMPLATE": "template", "CUSTOM": "custom"}' },
    "vs-stops-body": body,
    "vs-stops-table": element(),
    "vs-add-stop": element(),
    "vs-stop-row-template": rowTemplate(stopRow),
    "vs-classes": element(),
    "vs-classes-body": classes,
    "vs-class-row-template": rowTemplate(classRow),
    "vs-raw-note": element(),
  });
  const selects = { '[name="under"]': element(), '[name="over"]': element() };
  const form = {
    dataset: { ids: "vs", origin: "custom" },
    querySelector: (selector) => selects[selector] ?? null,
    querySelectorAll: () => [],
  };
  const editor = page.GeoRivaStyleEditor.create(form, {});
  editor.start();
  return {
    stopRows: body.rows,
    classRows: classes.rows,
    /** What Save would read. */
    colors: () => Array.from(editor.readStops(), (stop) => stop.color),
  };
}

test("a picker shows the colour of every shape a stop may be saved in, without its alpha", () => {
  const { pickerValue } = load().GeoRivaSteppedClasses;
  for (const [color, shown] of [
    ["#12ab34", "#12ab34"],
    ["#12ab3480", "#12ab34"],
    ["12ab3480", "#12ab34"],
    [" #12AB34 ", "#12AB34"],
    ["#1a3", "#11aa33"],
    ["#1a38", "#11aa33"],
  ]) {
    assert.equal(pickerValue(color), shown, color);
  }
});

test("a half-typed colour is not shown in a picker", () => {
  const { pickerValue } = load().GeoRivaSteppedClasses;
  for (const color of ["", null, undefined, "#", "#12ab3", "#12ab348", "red"]) {
    assert.equal(pickerValue(color), null, String(color));
  }
});

test("a picked colour is as transparent as the one it replaces", () => {
  const { picked } = load().GeoRivaSteppedClasses;
  assert.equal(picked("#12ab3480", "#ffffff"), "#ffffff80");
  assert.equal(picked("12ab3400", "#ffffff"), "#ffffff00");
  assert.equal(picked("#1a38", "#ffffff"), "#ffffff88");
  assert.equal(picked("#12ab34", "#ffffff"), "#ffffff");
  assert.equal(picked("", "#ffffff"), "#ffffff");
});

test("transparent keeps the colour, and makes text that is none a transparent black", () => {
  const { transparent } = load().GeoRivaSteppedClasses;
  assert.equal(transparent("#12ab34"), "#12ab3400");
  assert.equal(transparent("#12ab3480"), "#12ab3400");
  assert.equal(transparent("#1a3"), "#11aa3300");
  assert.equal(transparent("red"), "#00000000");
});

test("the stops table: picking a colour keeps the stop's transparency", () => {
  const { stopRows, classRows, colors } = open([[0, "#00000080"], [5, "#12ab34"], [10, "#ffffff"]]);
  assert.equal(classRows.length, 0);
  const pickers = stopRows.map((each) => each.parts[".vs-stop-picker"]);
  assert.deepEqual(pickers.map((picker) => picker.value), ["#000000", "#12ab34", "#ffffff"]);

  pickers[0].type("#ff0000");
  pickers[1].type("#00ff00");

  assert.deepEqual(colors(), ["#ff000080", "#00ff00", "#ffffff"]);
});

test("the stops table: a picker follows a typed colour that has an alpha", () => {
  const { stopRows, colors } = open([[0, "#000000"], [5, "#12ab34"], [10, "#ffffff"]]);

  stopRows[0].parts['[name="stop_color"]'].type("#ff000040");

  assert.equal(stopRows[0].parts[".vs-stop-picker"].value, "#ff0000");
  assert.deepEqual(colors(), ["#ff000040", "#12ab34", "#ffffff"]);
});

test("the classes table: picking a colour keeps the class's transparency, short colours included", () => {
  const { classRows, colors } = open([[0, "#00000080"], [5, "#00000080"], [5, "#1a38"], [10, "#1a38"]]);
  const pickers = classRows.map((each) => each.parts[".vs-stop-picker"]);
  assert.deepEqual(pickers.map((picker) => picker.value), ["#000000", "#11aa33"]);

  pickers[0].type("#ff0000");
  pickers[1].type("#00ff00");

  assert.deepEqual(classRows.map((each) => each.parts[".vs-class-color"].value), ["#ff000080", "#00ff0088"]);
  assert.deepEqual(colors(), ["#ff000080", "#ff000080", "#00ff0088", "#00ff0088"]);
});

test("the classes table: a class made transparent stays so when its colour is picked again", () => {
  const { classRows, colors } = open([[0, "#12ab34"], [5, "#12ab34"], [5, "#ffffff"], [10, "#ffffff"]]);

  classRows[0].parts[".vs-class-transparent"].click();
  classRows[0].parts[".vs-stop-picker"].type("#ff0000");

  assert.deepEqual(colors(), ["#ff000000", "#ff000000", "#ffffff", "#ffffff"]);
});

/** The editor of a ramp style of `steps` classes, stepped, opened: its mode's list and its classes. */
function openRamp(steps) {
  const page = load({
    "vs-origin-values": { textContent: '{"RAMP": "ramp", "TEMPLATE": "template", "CUSTOM": "custom"}' },
    "vs-ramp-input": element("1"),
    "vs-ramp-toggle-bar": element(),
    "vs-ramp-toggle-name": element(),
    "vs-steps-field": element(),
    "vs-stops-body": tableBody(),
  });
  page.fetch = () => new Promise(() => {});
  page.URLSearchParams = URLSearchParams;
  page.FormData = class {};
  const mode = element("stepped");
  const classes = element(steps);
  classes.checkValidity = () => classes.value === "" || Number(classes.value) >= 2;
  const fields = { '[name="mode"]': mode, '[name="steps"]': classes, '[name="reverse"]': element() };
  fields['[name="under"]'] = element();
  fields['[name="over"]'] = element();
  const form = {
    dataset: { ids: "vs", origin: "ramp", defaultSteps: "10" },
    querySelector: (selector) => fields[selector] ?? null,
    querySelectorAll: () => [],
  };
  page.GeoRivaStyleEditor.create(form, {}).start();
  return {
    classes,
    choose: (to) => {
      mode.value = to;
      mode.change();
    },
  };
}

test("a number of classes the browser refuses is not left behind a smooth ramp, where it would stop every save", () => {
  const { classes, choose } = openRamp("1");
  choose("continuous");
  assert.equal(classes.value, "10");
});

test("a number of classes it accepts is kept for when the ramp is stepped again", () => {
  const { classes, choose } = openRamp("7");
  choose("continuous");
  assert.equal(classes.value, "7");
});
