// The item page's map on a phone: what was tapped is said under the map, the map fills the screen on request, and one
// finger scrolls the page past it (#1110). Run with `just admin-js-test`.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import vm from "node:vm";

import { Element } from "../../../core/tests/js/tree_dom.mjs";
import { loadItemPage } from "./item_page.mjs";

const visualization = (name) => new URL(`../../../visualization/static/js/${name}`, import.meta.url);

/** What a phone, and a desktop with a mouse, answer to a media query. */
const PHONE = (query) => ({ matches: /max-width|hover: none/.test(query) });
const DESKTOP = () => ({ matches: false });

/** The box an area is described in, as `_area_tooltip.html` lays it out. */
function areaBox() {
  const box = new Element("div");
  box.style = {};
  box.hidden = true;
  for (const part of ["name", "label", "shown", "mean", "min", "max", "small"]) {
    const row = box.appendChild(new Element("div"));
    row.appendChild(new Element("span")).setAttribute("data-part", part);
  }
  return box;
}

/** The page on a phone or a desktop, over a map holding `areas` where it is touched, and a value read at any point. */
function openPage({ matchMedia = PHONE, value = 70.594 } = {}) {
  const elements = new Map();
  const el = (id) => {
    if (!elements.has(id)) {
      const element = id === "grTappedArea" ? areaBox() : new Element("div");
      element.id = id;
      element.style ??= {};
      elements.set(id, element);
    }
    return elements.get(id);
  };
  ["grMapTapped", "grTappedPoint", "grMapSettings"].forEach((id) => (el(id).hidden = true));

  const placed = [];
  const popups = [];
  class Placed {
    constructor(options) { this.colour = options?.color; }
    setLngLat(at) { placed.push(this); this.at = Array.from(at); return this; }
    setHTML(html) { popups.push(html); return this; }
    addTo() { this.onMap = true; return this; }
    remove() { this.onMap = false; }
  }
  const root = new Element("html");
  const keys = [];
  const window = loadItemPage({
    document: {
      getElementById: el,
      documentElement: root,
      querySelectorAll: () => [],
      addEventListener: (name, handler) => name === "keydown" && keys.push(handler),
    },
    matchMedia,
    setTimeout: (run) => run(),
    maplibregl: { Popup: Placed, Marker: Placed },
    GeoRivaBasemap: { anchorId: "anchor" },
    GeoRivaColourTable: { decodePick: (pick) => pick },
    GeoRivaLegend: { readout: (number) => String(number) },
  });
  vm.runInContext(readFileSync(visualization("area_map.js"), "utf8"), window, { filename: "area_map.js" });

  const handlers = [];
  const sources = {};
  const layers = {};
  let under = [];
  const gestures = [];
  const map = {
    on: (name, ...rest) => handlers.push({ name, layer: rest.length > 1 ? rest[0] : null, handler: rest.at(-1) }),
    off: (name, ...rest) => {
      const at = handlers.findIndex((held) => held.name === name && held.handler === rest.at(-1));
      if (at !== -1) handlers.splice(at, 1);
    },
    getCanvas: () => ({ style: {} }),
    getLayer: (id) => layers[id],
    addLayer: (layer) => (layers[layer.id] = layer),
    removeLayer: (id) => delete layers[id],
    getSource: (id) => sources[id],
    addSource: (id, source) => (sources[id] = source),
    removeSource: (id) => delete sources[id],
    setFeatureState() {},
    queryRenderedFeatures: () => under,
    cooperativeGestures: { enable: () => gestures.push("two"), disable: () => gestures.push("one") },
  };
  const charted = [];
  const page = Object.assign(Object.create(window.ItemDetailMap.prototype), {
    config: { itemTime: "2026-03-01" }, map, currentVarSlug: "rain", layerMode: "raster", shapes: null,
    parameterNames: { rain: { unit: { symbol: "mm" } } }, lastPickInfo: null, currentPopup: null,
    tsMarker: null, tapMarker: null, madeInert: [],
    deckgl: { pickObject: () => ({ raster: { value } }) },
    _fetchAndRenderTimeseries: (lat, lng) => charted.push([lat, lng]),
  });
  page._setupTapped();
  page._setupFullScreen();
  page._setupMapControls();
  page._setupMapClickAnalysis();
  page.areaLayer = page._newAreaLayer();
  return {
    page, el, popups, placed, charted, gestures, root,
    press: (key) => keys.forEach((handler) => handler({ key })),
    tap(at, areas = []) {
      under = areas;
      const event = { lngLat: at, point: { x: 1, y: 1 } };
      handlers.filter((held) => held.name === "click").forEach(({ handler }) => handler(event));
    },
    drawAreas() {
      page.layerMode = "boundaries";
      page.areaLayer.draw({ statistic: "mean", statistic_label: "Mean", unit: "mm", stops: [[0, [0, 0, 0, 255]]] }, "tiles");
    },
    said: (part) => el("grTappedArea").querySelector(`[data-part="${part}"]`).textContent,
  };
}

const NAIROBI = { lat: -1.2921, lng: 36.8219 };
const area = (name, mean) => ({ id: name, properties: { name_1: name, mean, min: 1, max: 9, count: 4 } });

test("on a phone, a tapped point's value is said under the map, not in a popup over it", () => {
  const { tap, el, popups } = openPage();

  tap(NAIROBI);

  assert.deepEqual(popups, []);
  assert.equal(el("grMapTapped").hidden, false);
  assert.equal(el("grTappedPoint").hidden, false);
  assert.equal(el("grTappedValue").textContent, "70.59 mm");
  assert.equal(el("grTappedAt").textContent, "-1.2921, 36.8219");
});

test("what was tapped is brought into view where the map ends below the screen", () => {
  const { tap, el } = openPage();
  const asked = [];
  el("grMapTapped").scrollIntoView = (how) => asked.push([how.block, el("grMapTapped").hidden]);

  tap(NAIROBI);

  assert.deepEqual(asked, [["nearest", false]]);
});

test("on a desktop, a clicked point still opens its popup", () => {
  const { tap, el, popups } = openPage({ matchMedia: DESKTOP });

  tap(NAIROBI);

  assert.equal(popups.length, 1);
  assert.equal(el("grMapTapped").hidden, true);
});

test("a tap reads the value where it lands, not where a finger was before", () => {
  const { page, tap, el } = openPage({ value: 5 });
  page.lastPickInfo = { raster: { value: 99 } };

  tap(NAIROBI);

  assert.equal(el("grTappedValue").textContent, "5.00 mm");
});

test("one marker shows the point, and goes when what was tapped is closed", () => {
  const { tap, el, placed } = openPage();

  tap(NAIROBI);
  tap({ lat: 2, lng: 40 });
  assert.deepEqual(placed.filter((marker) => marker.onMap).map((marker) => marker.at), [[40, 2]]);

  el("grTappedClose").dispatch("click");
  assert.equal(el("grMapTapped").hidden, true);
  assert.deepEqual(placed.filter((marker) => marker.onMap), []);
});

test("Analyze charts the point tapped last", () => {
  const { tap, el, charted } = openPage();

  tap(NAIROBI);
  tap({ lat: 2, lng: 40 });
  el("grTappedAnalyze").dispatch("click");

  assert.deepEqual(charted, [[2, 40]]);
  assert.equal(el("grMapTapped").hidden, true);
});

test("on a phone, a tapped area says its name and statistics until somewhere else is tapped", () => {
  const { tap, drawAreas, el, said } = openPage();
  drawAreas();

  tap(NAIROBI, [area("Nairobi", 4)]);
  assert.equal(el("grMapTapped").hidden, false);
  assert.equal(el("grTappedPoint").hidden, true);
  assert.equal(said("name"), "Nairobi");
  assert.equal(said("shown"), "4 mm");

  tap(NAIROBI, [area("Kisumu", 7)]);
  assert.equal(said("name"), "Kisumu");

  tap({ lat: 0, lng: 0 });
  assert.equal(el("grMapTapped").hidden, true);
});

test("an area tapped goes with the areas", () => {
  const { page, tap, drawAreas, el } = openPage();
  drawAreas();
  tap(NAIROBI, [area("Nairobi", 4)]);

  page.areaLayer.remove();

  assert.equal(el("grMapTapped").hidden, true);
});

test("full screen fills the window, is moved with one finger, and closes back to where it was", () => {
  const { el, root, gestures } = openPage();

  el("grFullOpen").dispatch("click");
  assert.ok(el("grMapStage").classList.contains("is-full"));
  assert.ok(root.classList.contains("gr-map-is-full"));
  assert.deepEqual(gestures, ["one"]);

  el("grFullClose").dispatch("click");
  assert.ok(!el("grMapStage").classList.contains("is-full"));
  assert.ok(!root.classList.contains("gr-map-is-full"));
  assert.deepEqual(gestures, ["one", "two"]);
});

test("a narrow window with a mouse never asks for two fingers", () => {
  const { el, gestures } = openPage({ matchMedia: (query) => ({ matches: query.startsWith("(max-width") }) });

  el("grFullOpen").dispatch("click");
  el("grFullClose").dispatch("click");

  assert.ok(!gestures.includes("two"));
});

test("Escape closes the settings first, then full screen", () => {
  const { el, press } = openPage();
  el("grFullOpen").dispatch("click");
  el("grMapSettings").hidden = false;

  press("Escape");
  assert.ok(el("grMapStage").classList.contains("is-full"));

  press("Escape");
  assert.ok(!el("grMapStage").classList.contains("is-full"));
});

test("the legend is folded in full screen, and as it was after", () => {
  const { el } = openPage();
  const folded = () => el("grLegend").classList.contains("is-collapsed");

  el("grFullOpen").dispatch("click");
  assert.ok(folded());
  el("grFullClose").dispatch("click");
  assert.ok(!folded());
});

test("Analyze in full screen goes back to the page, where the chart is", () => {
  const { el, tap, charted } = openPage();
  el("grFullOpen").dispatch("click");

  tap(NAIROBI);
  el("grTappedAnalyze").dispatch("click");

  assert.ok(!el("grMapStage").classList.contains("is-full"));
  assert.equal(charted.length, 1);
});

/** The variable picker, as the page is served: open beside the map, folded where the page is narrow. */
function openPicker(narrow) {
  const picker = new Element("div");
  picker.id = "map-filter-variables";
  picker.className = "gr-sidebar-filter is-open";
  picker.setAttribute("data-narrow", "closed");
  const header = picker.appendChild(new Element("div"));
  header.setAttribute("data-filter-toggle", picker.id);
  const current = header.appendChild(new Element("span"));
  current.textContent = "Rainfall";
  const button = picker.appendChild(new Element("button"));
  button.className = "gr-map-var-btn";
  button.setAttribute("data-variable-slug", "temp");
  button.setAttribute("data-variable-name", "Temperature");
  const byId = { "map-filter-variables": picker, grVariableCurrent: current };
  const { ItemDetailMap } = loadItemPage({
    document: {
      getElementById: (id) => byId[id],
      querySelectorAll: (selector) => (selector.includes(" ") ? [] : picker.querySelectorAll(selector)),
      dispatchEvent() {},
    },
    matchMedia: () => ({ matches: narrow }),
    CustomEvent: class {},
    history: { replaceState() {} },
    location: { href: "https://kmd.example/items/8/?variable=rain" },
  });
  const page = Object.assign(Object.create(ItemDetailMap.prototype), {
    config: {}, currentVarSlug: "rain", tsPoint: null, _syncBoundaryControls() {}, async _applyLayerMode() {},
  });
  page._initFilterToggles();
  page._setupVariableButtons();
  return { picker, header, current, button };
}

test("on a narrow page the picker unfolds, and folds again on the variable chosen, which it names", () => {
  const { picker, header, current, button } = openPicker(true);

  header.dispatch("click");
  assert.equal(picker.dataset.narrow, "open");

  button.dispatch("click");
  assert.equal(picker.dataset.narrow, "closed");
  assert.equal(current.textContent, "Temperature");
});

test("beside the map the picker stays open on a choice, and folds on its header", () => {
  const { picker, header, button } = openPicker(false);

  button.dispatch("click");
  assert.ok(picker.classList.contains("is-open"));
  header.dispatch("click");
  assert.ok(!picker.classList.contains("is-open"));
});

test("in full screen nothing behind the map can be reached, and all of it can after", () => {
  const { el } = openPage();
  const body = new Element("body");
  const [navbar, section] = [body.appendChild(new Element("nav")), body.appendChild(new Element("section"))];
  const picker = section.appendChild(new Element("aside"));
  section.appendChild(el("grMapStage"));

  el("grFullOpen").dispatch("click");
  assert.deepEqual([navbar, picker, section].map((held) => Boolean(held.inert)), [true, true, false]);

  el("grFullClose").dispatch("click");
  assert.deepEqual([navbar, picker].map((held) => held.inert), [false, false]);
});

test("a point tapped is marked apart from the point charted", () => {
  const { tap, el, placed } = openPage();
  tap(NAIROBI);
  el("grTappedAnalyze").dispatch("click");

  tap({ lat: 2, lng: 40 });

  const colours = placed.filter((marker) => marker.onMap).map((marker) => marker.colour);
  assert.equal(colours.length, 2);
  assert.notEqual(colours[0], colours[1]);
});
