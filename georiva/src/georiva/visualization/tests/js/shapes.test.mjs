// Shapes' levels, switched on and off in the legend (ADR 0067): shapes.js over a map and a page that keep what they
// are given, and a tab's storage the test can share between pages, break or leave out.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import vm from "node:vm";

import { Element } from "../../../core/tests/js/tree_dom.mjs";

const SCRIPT = readFileSync(new URL("../../static/js/shapes.js", import.meta.url), "utf8");

class Page extends Element {
  style = {};
  append(...children) {
    for (const child of children) {
      this.appendChild(typeof child === "string" ? Object.assign(new Page("#text"), { text: child }) : child);
    }
  }
  replaceChildren(...children) {
    super.replaceChildren();
    this.append(...children);
  }
}

const square = (west, east) => ({ type: "Polygon", coordinates: [[[west, 0], [east, 0], [east, 1], [west, 0]]] });
const areas = (...levels) => ({
  features: levels.map((level, i) => ({
    geometry: square(i, 10 - i),
    properties: { level, direction: "above", units: "mm", polygons: 2, empty: false },
  })),
});

function tab() {
  const held = new Map();
  return { getItem: (key) => held.get(key) ?? null, setItem: (key, value) => held.set(key, value) };
}

/** A page drawing `data` under `key`: its levels' switches, and which levels the map draws. */
function open(data, { storage = tab(), key = "aifs/areas/tp", styles } = {}) {
  const layers = new Map();
  const map = {
    getLayer: (id) => layers.get(id),
    addLayer: (layer) => layers.set(layer.id, layer),
    removeLayer: (id) => layers.delete(id),
    getSource: () => null,
    addSource() {},
    setPaintProperty() {},
    setFilter: (id, filter) => (layers.get(id).filter = filter),
  };
  const page = { sessionStorage: storage, document: { createElement: (tag) => new Page(tag) } };
  page.window = page;
  vm.createContext(page);
  vm.runInContext(SCRIPT, page, { filename: "shapes.js" });
  const legend = new Page("div");
  page.GeoRivaShapes.draw(map, data, { key, levels: styles });
  page.GeoRivaShapes.renderLegend(legend, data.features, { map, key });
  const boxes = legend.querySelectorAll("input");
  const levels = data.features.map((feature) => feature.properties.level);
  const drawnBy = (id) => {
    const [, [, , [, off]]] = layers.get(id).filter;
    return levels.filter((level) => !off.includes(level));
  };
  return {
    legend,
    checked: () => boxes.map((box) => box.checked),
    flip(level) {
      const box = boxes[levels.indexOf(level)];
      box.checked = !box.checked;
      box.dispatch("change");
    },
    drawn() {
      assert.deepEqual(drawnBy("gr-shapes-fill"), drawnBy("gr-shapes-line"));
      return drawnBy("gr-shapes-fill");
    },
    bounds: () => page.GeoRivaShapes.bounds(data),
  };
}

test("every level is on at first, each with a labelled switch", () => {
  const page = open(areas(10, 25, 50));
  assert.deepEqual(page.drawn(), [10, 25, 50]);
  assert.deepEqual(page.checked(), [true, true, true]);
  assert.equal(page.legend.querySelectorAll("label")[0].textContent, "≥ 10 mm — 2 areas");
});

test("a level takes its product's colour and name, and another the shade of its place", () => {
  const data = areas(10, 25, 50);
  const styles = [{ level: 50, color: "#123456", name: "Heavy rain" }];
  const page = open(data, { styles });
  assert.deepEqual(data.features.map((feature) => feature.properties.shade), ["#fde68a", "#fbbf24", "#123456"]);
  const said = page.legend.querySelectorAll("label").map((label) => label.textContent);
  assert.deepEqual(said, ["≥ 10 mm — 2 areas", "≥ 25 mm — 2 areas", "Heavy rain (≥ 50 mm) — 2 areas"]);
});

test("a level is switched off and on by itself", () => {
  const page = open(areas(10, 25, 50));
  page.flip(10);
  assert.deepEqual(page.drawn(), [25, 50]);
  page.flip(50);
  assert.deepEqual(page.drawn(), [25]);
  page.flip(10);
  assert.deepEqual(page.drawn(), [10, 25]);
});

test("the variable's next page in the tab opens as this one was left", () => {
  const storage = tab();
  open(areas(10, 25, 50), { storage }).flip(10);
  const next = open(areas(10, 25, 50), { storage });
  assert.deepEqual(next.drawn(), [25, 50]);
  assert.deepEqual(next.checked(), [false, true, true]);
});

test("another variable's levels are its own", () => {
  const storage = tab();
  open(areas(10, 25), { storage }).flip(10);
  assert.deepEqual(open(areas(10, 25), { storage, key: "aifs/other/tp" }).drawn(), [10, 25]);
});

test("a level a page does not have keeps what was chosen for it", () => {
  const storage = tab();
  open(areas(10, 25), { storage }).flip(10);
  open(areas(25, 50), { storage }).flip(50);
  assert.deepEqual(open(areas(10, 25, 50), { storage }).drawn(), [25]);
});

test("without storage, or with something else in it, the switches still work", () => {
  const refuses = () => {
    throw new Error("denied");
  };
  for (const storage of [undefined, { getItem: refuses, setItem: refuses }, { getItem: () => '"x"', setItem() {} }]) {
    const page = open(areas(10, 25), { storage: storage ?? null });
    page.flip(25);
    assert.deepEqual(page.drawn(), [10]);
  }
});

test("the data's bounds are those of the levels that are on", () => {
  const page = open(areas(10, 25));
  assert.deepEqual(Array.from(page.bounds()), [0, 0, 10, 1]);
  page.flip(10);
  assert.deepEqual(Array.from(page.bounds()), [1, 0, 9, 1]);
  page.flip(25);
  assert.equal(page.bounds(), null);
});
