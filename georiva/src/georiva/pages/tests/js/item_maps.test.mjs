// The item page's map: how see-through its areas are, and where it is placed (#1084). Run with `just admin-js-test`.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import vm from "node:vm";

import { Element } from "../../../core/tests/js/tree_dom.mjs";
import { loadItemPage } from "./item_page.mjs";

const AREA_MAP = new URL("../../../visualization/static/js/area_map.js", import.meta.url);

/** A map keeping the layers drawn on it. */
function fakeMap() {
  const layers = {};
  const sources = {};
  return {
    layers,
    on() {},
    off() {},
    getLayer: (id) => layers[id],
    addLayer: (layer) => (layers[layer.id] = layer),
    removeLayer: (id) => delete layers[id],
    getSource: (id) => sources[id],
    addSource: (id, source) => (sources[id] = source),
    removeSource: (id) => delete sources[id],
    setFilter() {},
    setPaintProperty: (id, name, value) => (layers[id].paint[name] = value),
  };
}

/** The page switched to areas, with its opacity slider at `percent`. */
function pageOfAreas(percent) {
  const byId = { grOpacitySlider: new Element("input"), grOpacityVal: new Element("span") };
  byId.grOpacitySlider.value = String(percent);
  const window = loadItemPage({ document: { getElementById: (id) => byId[id] } });
  vm.runInContext(readFileSync(AREA_MAP, "utf8"), window, { filename: "area_map.js" });
  const map = fakeMap();
  const page = Object.assign(Object.create(window.ItemDetailMap.prototype), {
    map,
    config: { martinBoundaryStatsUrl: "/martin/boundary_stats/{z}/{x}/{y}?org=kenya", itemTime: "2026-03-01" },
    areaLayer: window.GeoRivaAreaMap.layer(map, {}),
    activeLevel: 1,
    currentVarSlug: "rain",
    _showNoVisual() {},
    _drawLegend() {},
    _hideLegend() {},
    _openOnAreas() {},
  });
  page._setupOpacitySlider();
  return {
    draw: (version = "a") => page._loadBoundaryLayer({ statistic: "mean", stops: [[0, [0, 0, 0, 255]]], legend: {}, version }),
    slide(to) {
      byId.grOpacitySlider.value = String(to);
      byId.grOpacitySlider.dispatch("input");
    },
    /** How opaque an area is: `[hovered, not hovered]`. */
    opacity() {
      const [, , hovered, still] = map.layers["gr-boundary-fill"].paint["fill-opacity"];
      return [hovered, still].map((value) => Number(value.toFixed(4)));
    },
  };
}

test("the opacity slider changes the areas drawn", () => {
  const page = pageOfAreas(100);
  page.draw();
  assert.deepEqual(page.opacity(), [0.85, 0.65]);

  page.slide(50);
  assert.deepEqual(page.opacity(), [0.425, 0.325]);

  page.slide(0);
  assert.deepEqual(page.opacity(), [0, 0]);
});

test("areas are drawn as see-through as the slider says", () => {
  const page = pageOfAreas(20);
  page.draw();
  assert.deepEqual(page.opacity(), [0.17, 0.13]);

  page.slide(40);
  page.draw("b");
  assert.deepEqual(page.opacity(), [0.34, 0.26]);
});

/** The page over an extent recorded past the poles, with a map that refuses such a latitude as MapLibre does. */
function pageOf(bounds, config = {}) {
  const moves = [];
  const { ItemDetailMap } = loadItemPage();
  const page = Object.assign(Object.create(ItemDetailMap.prototype), {
    config: { itemBounds: bounds, ...config },
    currentVarSlug: "rain",
    map: {
      fitBounds(corners) {
        for (const [, latitude] of corners) {
          if (latitude > 90 || latitude < -90) throw new Error("Invalid LngLat latitude value");
        }
        moves.push(JSON.parse(JSON.stringify(corners)));
      },
    },
  });
  return { page, moves };
}

const PAST_THE_POLES = [-180.125, -90.125, 179.875, 90.125];

test("an extent past the poles is zoomed to, up to them", () => {
  const { page, moves } = pageOf(PAST_THE_POLES);
  page._zoomTo(page._collectionExtent());
  assert.deepEqual(moves, [
    [
      [-180.125, -90],
      [179.875, 90],
    ],
  ]);
});

test("a raster recorded past the poles is laid within them", () => {
  const within = [-180.125, -90, 179.875, 90];
  const rasterBounds = (bounds, config) => Array.from(pageOf(bounds, config).page._rasterBounds());
  assert.deepEqual(rasterBounds(PAST_THE_POLES), within);
  assert.deepEqual(rasterBounds(null, { textureBounds: { rain: PAST_THE_POLES } }), within);
  assert.deepEqual(rasterBounds([20, -12, 52, 23]), [20, -12, 52, 23]);
});
